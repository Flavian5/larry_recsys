"""
Multi-query retrieval with re-ranking.

Implements query variation generation, candidate retrieval,
and re-ranking using consensus, MMR, centrality, diversity, confidence.
"""

from __future__ import annotations

from typing import Protocol

import networkx as nx
import numpy as np
import pandas as pd
import torch

from ..graph.builder import compute_centrality
from ..opq.trainer import quantize_to_tokens


class QueryGenerator(Protocol):
    """Protocol for query variation generation."""

    def generate_variations(self, query: str, num_variations: int) -> list[str]: ...


class VertexQueryGenerator:
    """Generate query variations using GCP Vertex AI."""

    def __init__(
        self,
        project: str,
        location: str = "us-central1",
        model: str = "3-flash",
        temperature: float = 0.8,
        max_tokens: int = 512,
    ):
        from ..teachers.vertex_client import VertexTeacherClient

        self.client = VertexTeacherClient(
            project=project,
            location=location,
            model=model,
            temperature=temperature,
            max_tokens=max_tokens,
        )

    def generate_variations(self, query: str, num_variations: int = 3) -> list[str]:
        """Generate query variations via Vertex AI."""
        return self.client.generate_variations(query, num_variations)


class TeacherQueryGenerator:
    """Generate query variations using teacher LLM (OpenRouter)."""

    def __init__(
        self,
        api_key: str,
        model: str = "openai/gpt-4o-mini",
        temperature: float = 0.8,
        max_tokens: int = 512,
    ):
        self.api_key = api_key
        self.model = model
        self.temperature = temperature
        self.max_tokens = max_tokens

    def generate_variations(self, query: str, num_variations: int = 3) -> list[str]:
        """Generate query variations via OpenRouter."""
        import requests

        prompt = f"""Generate {num_variations} different phrasings of this search query.
Keep the meaning the same but vary the wording naturally.

Original: {query}

Variations (one per line):"""

        response = requests.post(
            "https://openrouter.ai/api/v1/chat/completions",
            headers={
                "Authorization": f"Bearer {self.api_key}",
                "Content-Type": "application/json",
            },
            json={
                "model": self.model,
                "messages": [{"role": "user", "content": prompt}],
                "temperature": self.temperature,
                "max_tokens": self.max_tokens,
            },
        )

        if response.status_code != 200:
            raise RuntimeError(f"Query generation failed: {response.text}")

        text = response.json()["choices"][0]["message"]["content"]
        variations = [line.strip() for line in text.split("\n") if line.strip()]
        return variations[:num_variations]


class SimpleQueryGenerator:
    """Simple rule-based query variations (no API needed)."""

    def __init__(self):
        self.prefixes = ["find", "show me", "locate", "get", "search for"]
        self.suffixes = ["near me", "close by", "in the area", "around here"]

    def generate_variations(self, query: str, num_variations: int = 3) -> list[str]:
        """Generate simple query variations."""
        variations = [query]

        # Add prefixes
        for prefix in self.prefixes[: num_variations - 1]:
            variations.append(f"{prefix} {query}")

        # Trim to requested count
        return variations[:num_variations]


class Reranker:
    """Re-rank candidates using multiple criteria."""

    def __init__(
        self,
        weights: dict[str, float] | None = None,
        graph: nx.Graph | None = None,
        candidates_df: pd.DataFrame | None = None,
    ):
        self.weights = weights or {
            "consensus": 0.4,
            "mmr": 0.2,
            "centrality": 0.1,
            "diversity": 0.15,
            "confidence": 0.15,
        }
        self.graph = graph
        self.candidates_df = candidates_df

    def rerank(
        self,
        candidates: list[tuple[str, float]],
        query_embeddings: list[np.ndarray],
        target_embedding: np.ndarray | None = None,
    ) -> list[tuple[str, float]]:
        """
        Re-rank candidates using weighted criteria.

        Args:
            candidates: List of (gers_id, score) tuples
            query_embeddings: Query embeddings for each variation
            target_embedding: Original query embedding (for MMR)

        Returns:
            Re-ranked list of (gers_id, score) tuples
        """
        if not candidates:
            return []

        gers_ids = [c[0] for c in candidates]
        n = len(gers_ids)

        # Compute individual scores
        consensus_scores = self._consensus_score(gers_ids, query_embeddings)
        mmr_scores = self._mmr_score(gers_ids, query_embeddings, target_embedding)
        centrality_scores = self._centrality_score(gers_ids)
        diversity_scores = self._diversity_score(gers_ids)
        confidence_scores = self._confidence_score(gers_ids)

        # Normalize each score to [0, 1]
        scores = {
            "consensus": self._normalize(consensus_scores),
            "mmr": self._normalize(mmr_scores),
            "centrality": self._normalize(centrality_scores),
            "diversity": self._normalize(diversity_scores),
            "confidence": self._normalize(confidence_scores),
        }

        # Compute weighted final score
        final_scores = np.zeros(n)
        for criterion, weight in self.weights.items():
            final_scores += weight * scores[criterion]

        # Re-rank by final score
        ranked_indices = np.argsort(final_scores)[::-1]
        reranked = [(gers_ids[i], final_scores[i]) for i in ranked_indices]

        return reranked

    def _consensus_score(
        self,
        gers_ids: list[str],
        query_embeddings: list[np.ndarray],
    ) -> np.ndarray:
        """Score by how often each candidate appears across query variations."""
        n = len(gers_ids)
        id_to_idx = {id_: i for i, id_ in enumerate(gers_ids)}
        counts = np.zeros(n)

        # For each query embedding, find nearest neighbors
        for q_emb in query_embeddings:
            sims = self._compute_similarities(q_emb)
            top_k = min(10, n)
            top_indices = np.argsort(sims)[::-1][:top_k]

            for idx in top_indices:
                if idx in id_to_idx:
                    counts[id_to_idx[idx]] += 1

        return counts

    def _mmr_score(
        self,
        gers_ids: list[str],
        query_embeddings: list[np.ndarray],
        target_embedding: np.ndarray | None,
    ) -> np.ndarray:
        """Maximal Marginal Relevance - balance relevance vs diversity."""
        if target_embedding is None:
            # Use average of query embeddings
            target_embedding = np.mean(query_embeddings, axis=0)

        n = len(gers_ids)
        scores = np.zeros(n)

        # Get candidate embeddings if available
        if self.candidates_df is not None:
            id_to_emb = dict(
                zip(self.candidates_df["gers_id"], self.candidates_df["embedding"])
            )

            for i, gers_id in enumerate(gers_ids):
                if gers_id in id_to_emb:
                    cand_emb = id_to_emb[gers_id]
                    # Relevance to query
                    relevance = float(np.dot(target_embedding, cand_emb))
                    # Diversity penalty (similarity to other candidates)
                    diversity = 0.0
                    for j, other_id in enumerate(gers_ids):
                        if i != j and other_id in id_to_emb:
                            diversity += float(np.dot(cand_emb, id_to_emb[other_id]))
                    if n > 1:
                        diversity /= n - 1
                    # MMR formula: relevance - lambda * diversity
                    scores[i] = relevance - 0.5 * diversity

        return scores

    def _centrality_score(self, gers_ids: list[str]) -> np.ndarray:
        """Score by graph centrality."""
        n = len(gers_ids)
        if self.graph is None:
            return np.ones(n) * 0.5

        centrality = compute_centrality(self.graph)
        scores = np.array([centrality.get(id_, 0.0) for id_ in gers_ids])
        return scores

    def _diversity_score(self, gers_ids: list[str]) -> np.ndarray:
        """Score by token diversity (Jaccard with others)."""
        n = len(gers_ids)
        if self.candidates_df is None or "tokens" not in self.candidates_df.columns:
            return np.ones(n) * 0.5

        id_to_tokens = dict(
            zip(self.candidates_df["gers_id"], self.candidates_df["tokens"])
        )
        scores = np.zeros(n)

        for i, gers_id in enumerate(gers_ids):
            tokens_i = id_to_tokens.get(gers_id)
            if tokens_i is None:
                continue

            diversity = 0.0
            for j, other_id in enumerate(gers_ids):
                if i == j:
                    continue
                tokens_j = id_to_tokens.get(other_id)
                if tokens_j is not None:
                    # Jaccard diversity
                    set_i = set(tokens_i) if hasattr(tokens_i, "__iter__") else set()
                    set_j = set(tokens_j) if hasattr(tokens_j, "__iter__") else set()
                    jaccard = len(set_i & set_j) / max(len(set_i | set_j), 1)
                    diversity += 1 - jaccard

            if n > 1:
                scores[i] = diversity / (n - 1)

        return scores

    def _confidence_score(self, gers_ids: list[str]) -> np.ndarray:
        """Score by confidence (e.g., source quality, completeness)."""
        n = len(gers_ids)
        if self.candidates_df is None:
            return np.ones(n) * 0.5

        # Use 'confidence' column if exists, else use 'source_rank'
        if "confidence" in self.candidates_df.columns:
            id_to_conf = dict(
                zip(self.candidates_df["gers_id"], self.candidates_df["confidence"])
            )
            scores = np.array([id_to_conf.get(id_, 0.5) for id_ in gers_ids])
        elif "source_rank" in self.candidates_df.columns:
            # Lower rank = higher confidence
            id_to_rank = dict(
                zip(self.candidates_df["gers_id"], self.candidates_df["source_rank"])
            )
            ranks = np.array([id_to_rank.get(id_, n) for id_ in gers_ids])
            scores = 1.0 - (ranks / n)
        else:
            scores = np.ones(n) * 0.5

        return scores

    def _compute_similarities(self, query_embedding: np.ndarray) -> np.ndarray:
        """Compute cosine similarities to all candidates."""
        if self.candidates_df is None:
            return np.zeros(1)
        if "embedding" not in self.candidates_df.columns:
            return np.zeros(len(self.candidates_df))

        embeddings = np.stack(self.candidates_df["embedding"].values)
        # Normalize
        embeddings = embeddings / (
            np.linalg.norm(embeddings, axis=1, keepdims=True) + 1e-8
        )
        query_emb = query_embedding / (np.linalg.norm(query_embedding) + 1e-8)
        return embeddings @ query_emb

    def _normalize(self, scores: np.ndarray) -> np.ndarray:
        """Min-max normalize to [0, 1]."""
        min_s, max_s = scores.min(), scores.max()
        if max_s - min_s < 1e-8:
            return np.ones_like(scores) * 0.5
        return (scores - min_s) / (max_s - min_s)


class RetrievalEngine:
    """Main retrieval engine combining query gen, search, and reranking."""

    def __init__(
        self,
        opq_model: tuple[torch.Tensor, list[torch.Tensor]],
        graph: nx.Graph,
        candidates_df: pd.DataFrame,
        query_generator: QueryGenerator | None = None,
        rerank_weights: dict[str, float] | None = None,
    ):
        self.R, self.codebooks = opq_model
        self.graph = graph
        self.candidates_df = candidates_df
        self.query_generator = query_generator or SimpleQueryGenerator()
        self.reranker = Reranker(
            weights=rerank_weights, graph=graph, candidates_df=candidates_df
        )

        # Pre-compute tokens for candidates
        if "tokens" not in candidates_df.columns:
            embeddings = torch.from_numpy(
                np.stack(candidates_df["embedding"].values)
            ).float()
            tokens = quantize_to_tokens(embeddings, self.R, self.codebooks)
            self.candidates_df = candidates_df.copy()
            self.candidates_df["tokens"] = [
                tokens[i].numpy() for i in range(len(tokens))
            ]

    def retrieve(
        self,
        query_embedding: np.ndarray,
        num_variations: int = 3,
        top_k: int = 10,
        use_reranking: bool = True,
    ) -> list[tuple[str, float]]:
        """
        Retrieve and optionally re-rank candidates.

        Args:
            query_embedding: Query embedding vector
            num_variations: Number of query variations to generate
            top_k: Number of results to return
            use_reranking: Whether to apply re-ranking

        Returns:
            List of (gers_id, score) tuples
        """
        # Generate query variations
        query_variations = self.query_generator.generate_variations(
            "query", num_variations
        )

        # Encode each variation
        query_embeddings = []
        for _ in query_variations:
            # In real impl, embed each variation
            # For now, use the provided embedding
            query_embeddings.append(query_embedding)

        # Retrieve candidates for each variation
        all_candidates: dict[str, list[float]] = {}
        for q_emb in query_embeddings:
            # Convert to tokens for graph search
            q_tokens = quantize_to_tokens(
                torch.from_numpy(q_emb).unsqueeze(0),
                self.R,
                self.codebooks,
            ).squeeze(0)

            # Find neighbors via graph
            # We need to find nodes with similar tokens
            # For now, use simple similarity
            candidates = self._token_based_search(q_tokens, top_k=top_k * 2)

            for gers_id, score in candidates:
                if gers_id not in all_candidates:
                    all_candidates[gers_id] = []
                all_candidates[gers_id].append(score)

        # Aggregate scores (average across variations)
        aggregated = [
            (gers_id, np.mean(scores)) for gers_id, scores in all_candidates.items()
        ]
        aggregated.sort(key=lambda x: x[1], reverse=True)

        # Limit to top candidates for reranking
        max_candidates = 100
        candidates_for_rerank = aggregated[:max_candidates]

        if use_reranking and len(candidates_for_rerank) > 1:
            # Re-rank
            reranked = self.reranker.rerank(
                candidates_for_rerank,
                query_embeddings,
                query_embedding,
            )
            return reranked[:top_k]

        return candidates_for_rerank[:top_k]

    def _token_based_search(
        self,
        query_tokens: torch.Tensor,
        top_k: int = 20,
    ) -> list[tuple[str, float]]:
        """Search by token similarity (Jaccard)."""
        n = len(self.candidates_df)
        tokens_col = self.candidates_df["tokens"].values

        similarities = []
        for i in range(n):
            cand_tokens = torch.tensor(tokens_col[i])
            sim = self._jaccard_sim(query_tokens, cand_tokens)
            similarities.append((self.candidates_df.iloc[i]["gers_id"], sim))

        similarities.sort(key=lambda x: x[1], reverse=True)
        return similarities[:top_k]

    def _jaccard_sim(self, a: torch.Tensor, b: torch.Tensor) -> float:
        """Compute Jaccard similarity between token vectors."""
        set_a = set(a.cpu().numpy())
        set_b = set(b.cpu().numpy())
        intersection = len(set_a & set_b)
        union = len(set_a | set_b)
        return intersection / union if union > 0 else 0.0
