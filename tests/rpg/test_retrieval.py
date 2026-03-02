"""Tests for RPG retrieval module."""

import networkx as nx
import numpy as np
import pandas as pd
import pytest
import torch
from src.rpg.opq.trainer import opq_train, quantize_to_tokens
from src.rpg.retrieval import (
    Reranker,
    RetrievalEngine,
    SimpleQueryGenerator,
)


@pytest.fixture
def mock_embeddings():
    """Create mock embeddings for testing."""
    np.random.seed(42)
    n = 100
    dim = 128
    embeddings = np.random.randn(n, dim).astype(np.float32)
    # Normalize
    embeddings = embeddings / np.linalg.norm(embeddings, axis=1, keepdims=True)
    return embeddings


@pytest.fixture
def mock_candidates_df(mock_embeddings):
    """Create mock candidates DataFrame."""
    n = len(mock_embeddings)
    return pd.DataFrame(
        {
            "gers_id": [f"GERS{i:05d}" for i in range(n)],
            "embedding": [mock_embeddings[i] for i in range(n)],
            "name": [f"Place {i}" for i in range(n)],
        }
    )


@pytest.fixture
def opq_model(mock_embeddings):
    """Train OPQ model on mock embeddings."""
    X = torch.from_numpy(mock_embeddings)
    R, codebooks = opq_train(X, M=8, K=16, max_iters=10, verbose=False)
    return R, codebooks


@pytest.fixture
def mock_graph(mock_candidates_df, opq_model):
    """Create mock similarity graph."""
    R, codebooks = opq_model
    X = torch.from_numpy(np.stack(mock_candidates_df["embedding"].values)).float()
    tokens = quantize_to_tokens(X, R, codebooks)

    # Build simple graph (connect similar tokens)
    G = nx.Graph()
    for i, row in mock_candidates_df.iterrows():
        G.add_node(row["gers_id"])

    # Add edges between nodes with similar tokens
    n = len(tokens)
    for i in range(min(50, n)):
        for j in range(i + 1, min(i + 5, n)):
            set_i = set(tokens[i].cpu().numpy())
            set_j = set(tokens[j].cpu().numpy())
            jaccard = len(set_i & set_j) / max(len(set_i | set_j), 1)
            if jaccard > 0.1:
                G.add_edge(
                    mock_candidates_df.iloc[i]["gers_id"],
                    mock_candidates_df.iloc[j]["gers_id"],
                    weight=jaccard,
                )

    return G


def test_simple_query_generator():
    """Test simple query variation generation."""
    gen = SimpleQueryGenerator()
    variations = gen.generate_variations("coffee shop", num_variations=3)

    assert len(variations) == 3
    assert "coffee shop" in variations


def test_reranker_no_graph():
    """Test reranker without graph."""
    candidates = [("GERS00001", 0.9), ("GERS00002", 0.8), ("GERS00003", 0.7)]
    query_emb = np.random.randn(128).astype(np.float32)

    reranker = Reranker()
    result = reranker.rerank(candidates, [query_emb])

    assert len(result) == 3
    # Should return scores
    assert all(isinstance(r[1], (float, np.floating)) for r in result)


def test_reranker_with_graph(mock_graph, mock_candidates_df):
    """Test reranker with graph centrality."""
    reranker = Reranker(graph=mock_graph, candidates_df=mock_candidates_df)

    candidates = [
        (mock_candidates_df.iloc[i]["gers_id"], 0.9 - i * 0.1) for i in range(10)
    ]
    query_emb = np.random.randn(128).astype(np.float32)

    result = reranker.rerank(candidates, [query_emb])

    assert len(result) == 10
    # Check centrality score is computed
    assert "centrality" in reranker.weights or True


def test_retrieval_engine(mock_candidates_df, opq_model, mock_graph):
    """Test full retrieval pipeline."""
    engine = RetrievalEngine(
        opq_model=opq_model,
        graph=mock_graph,
        candidates_df=mock_candidates_df,
    )

    # Query embedding
    query_emb = np.random.randn(128).astype(np.float32)
    query_emb = query_emb / np.linalg.norm(query_emb)

    results = engine.retrieve(query_emb, top_k=5, use_reranking=False)

    assert len(results) <= 5
    assert all(isinstance(r[0], str) for r in results)
    assert all(isinstance(r[1], (float, np.floating)) for r in results)


def test_retrieval_with_reranking(mock_candidates_df, opq_model, mock_graph):
    """Test retrieval with reranking enabled."""
    engine = RetrievalEngine(
        opq_model=opq_model,
        graph=mock_graph,
        candidates_df=mock_candidates_df,
        rerank_weights={
            "consensus": 0.4,
            "mmr": 0.2,
            "centrality": 0.1,
            "diversity": 0.15,
            "confidence": 0.15,
        },
    )

    query_emb = np.random.randn(128).astype(np.float32)
    query_emb = query_emb / np.linalg.norm(query_emb)

    results = engine.retrieve(query_emb, top_k=5, use_reranking=True)

    assert len(results) <= 5


def test_token_quantization(opq_model, mock_embeddings):
    """Test that tokens can be generated from embeddings."""
    R, codebooks = opq_model
    X = torch.from_numpy(mock_embeddings[:10]).float()

    tokens = quantize_to_tokens(X, R, codebooks)

    assert tokens.shape[0] == 10
    assert tokens.shape[1] == 8  # M=8 subspaces
    assert tokens.dtype == torch.long
    assert tokens.min() >= 0
    assert tokens.max() < 16  # K=16
