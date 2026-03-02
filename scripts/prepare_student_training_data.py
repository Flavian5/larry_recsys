#!/usr/bin/env python
"""
Prepare training data for student model fine-tuning.

Generates (natural language query → top-k semantic token sequences) pairs using:
1. Teacher model to synthesize diverse NL queries for venues
2. OPQ model to quantize venue embeddings to semantic tokens
3. Similarity lookup to find top-k candidates per query

Output format: JSONL with messages structure for training.

Usage:
    # Full pipeline: Teacher query synthesis + OPQ tokenization + top-k retrieval
    PYTHONPATH=src python scripts/prepare_student_training_data.py \
        --gold-path data/gold/venues.parquet \
        --embeddings-path data/embeddings/venues.parquet \
        --opq-model-path models/opq/optiona_default \
        --output-path data/training/student/ \
        --query-generation-method teacher \
        --teacher-model google/gemini-2.0-pro \
        --num-queries-per-venue 5 \
        --top-k 10 \
        --num-samples 10000

    # Template-based (cheaper, faster)
    PYTHONPATH=src python scripts/prepare_student_training_data.py \
        --gold-path data/gold/venues.parquet \
        --embeddings-path data/embeddings/venues.parquet \
        --opq-model-path models/opq/optiona_default \
        --output-path data/training/student/ \
        --query-generation-method template \
        --top-k 10 \
        --num-samples 5000
"""

from __future__ import annotations

import json
import os
import random
import sys
from pathlib import Path
from typing import Optional

import numpy as np
import pandas as pd
import torch

# --- GCS helpers ---


def download_from_gcs(gcs_path: str, local_path: Path) -> None:
    """Download file from GCS to local path."""
    from google.cloud import storage

    path = gcs_path.replace("gs://", "")
    bucket_name, blob_path = path.split("/", 1)

    client = storage.Client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_path)

    local_path.parent.mkdir(parents=True, exist_ok=True)
    blob.download_to_filename(str(local_path))


def upload_to_gcs(local_path: Path, gcs_path: str) -> None:
    """Upload local file to GCS."""
    from google.cloud import storage

    path = gcs_path.replace("gs://", "")
    bucket_name, blob_path = path.split("/", 1)

    client = storage.Client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_path)

    blob.upload_from_filename(str(local_path))


def load_parquet(path: str) -> pd.DataFrame:
    """Load Parquet from local path or GCS."""
    if path.startswith("gs://"):
        import tempfile

        with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as f:
            download_from_gcs(path, Path(f.name))
            return pd.read_parquet(f.name)
    else:
        return pd.read_parquet(path)


def save_parquet(df: pd.DataFrame, path: str) -> None:
    """Save DataFrame to Parquet at local path or GCS."""
    if path.startswith("gs://"):
        import tempfile

        with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as f:
            df.to_parquet(f.name, index=False)
            upload_to_gcs(Path(f.name), path)
    else:
        output = Path(path)
        output.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(output, index=False)


# --- Template-based query generation ---

TEMPLATE_QUERIES = {
    "simple": [
        "{venue_type} near me",
        "{venue_type} in {city}",
        "{venue_type}",
        "a good {venue_type}",
        "best {venue_type}",
    ],
    "dietary": [
        "vegan {venue_type}",
        "vegetarian {venue_type}",
        "gluten-free {venue_type}",
        "{venue_type} for gluten-free diet",
        "dairy-free {venue_type}",
    ],
    "temporal": [
        "{venue_type} for lunch",
        "{venue_type} for dinner",
        "{venue_type} for breakfast",
        "open now {venue_type}",
        "{venue_type} open late",
    ],
    "social": [
        "{venue_type} for date night",
        "family-friendly {venue_type}",
        "{venue_type} for a group",
        "romantic {venue_type}",
        "kid-friendly {venue_type}",
    ],
    "complex": [
        "{venue_type} with outdoor seating",
        "{venue_type} near {neighborhood}",
        "cozy {venue_type} in {city}",
        "{venue_type} with good reviews",
        "trendy {venue_type} in {city}",
    ],
}


def generate_template_queries(
    venue_name: str,
    venue_type: str,
    city: str,
    neighborhood: str,
    num_queries: int = 3,
) -> list[tuple[str, str]]:
    """Generate queries using templates."""
    queries = []
    query_types = list(TEMPLATE_QUERIES.keys())

    for _ in range(num_queries):
        query_type = random.choice(query_types)
        template = random.choice(TEMPLATE_QUERIES[query_type])

        query = template.format(
            venue_type=venue_type or "place",
            city=city or "downtown",
            neighborhood=neighborhood or "area",
        )
        queries.append((query, query_type))

    return queries


# --- Vertex AI teacher-based query generation ---


def generate_vertex_queries(
    venue_name: str,
    venue_type: str,
    description: str,
    city: str,
    neighborhood: str,
    num_queries: int,
    gcp_project: str,
    gcp_location: str = "us-central1",
    model: str = "3-flash",
) -> list[tuple[str, str]]:
    """Generate queries using GCP Vertex AI."""
    from src.rpg.teachers.vertex_client import VertexTeacherQueryGenerator

    client = VertexTeacherQueryGenerator(
        project=gcp_project,
        location=gcp_location,
        model=model,
    )

    return client.generate_venue_queries(
        venue_name=venue_name,
        venue_type=venue_type,
        description=description,
        city=city,
        neighborhood=neighborhood,
        num_queries=num_queries,
    )


# --- OpenRouter teacher-based query generation ---

TEACHER_QUERY_PROMPT = """Given this venue:
- Name: {venue_name}
- Type: {venue_type}
- Description: {description}
- Location: {city}, {neighborhood}

Generate {num_queries} diverse natural language queries that would retrieve this venue.

Include variety:
1. Simple/naive query
2. Query with dietary restriction or specific need
3. Query with temporal context (time of day, day of week)
4. Query with social context (date, group, occasion)
5. Complex/multi-part query

Each query should be realistic and steerable. Output as a JSON array of strings."""


def generate_teacher_queries(
    venue_name: str,
    venue_type: str,
    description: str,
    city: str,
    neighborhood: str,
    num_queries: int,
    api_key: str,
    model: str = "google/gemini-2.0-pro",
) -> list[tuple[str, str]]:
    """Generate queries using Teacher model via OpenRouter."""
    import requests

    prompt = TEACHER_QUERY_PROMPT.format(
        venue_name=venue_name or "unknown",
        venue_type=venue_type or "venue",
        description=description or "",
        city=city or "the city",
        neighborhood=neighborhood or "the area",
        num_queries=num_queries,
    )

    url = "https://openrouter.ai/api/v1/chat/completions"
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
        "HTTP-Referer": "https://larry_recsys",
        "X-Title": "RPG Query Generation",
    }

    model_map = {
        "google/gemini-2.0-pro": "google/gemini-2.0-pro",
        "google/gemini-2.0-flash": "google/gemini-2.0-flash",
        "anthropic/claude-3.5-sonnet": "anthropic/claude-3.5-sonnet",
        "anthropic/claude-3.5-haiku": "anthropic/claude-3.5-haiku",
    }
    openrouter_model = model_map.get(model, model)

    payload = {
        "model": openrouter_model,
        "messages": [{"role": "user", "content": prompt}],
        "temperature": 0.8,
        "max_tokens": 1024,
    }

    response = requests.post(url, headers=headers, json=payload, timeout=30)
    response.raise_for_status()

    content = response.json()["choices"][0]["message"]["content"]

    try:
        queries = json.loads(content)
    except json.JSONDecodeError:
        import re

        match = re.search(r"\[.*\]", content, re.DOTALL)
        if match:
            queries = json.loads(match.group())
        else:
            queries = [
                line.strip()
                for line in content.split("\n")
                if line.strip() and not line.startswith("[")
            ]

    if not isinstance(queries, list):
        queries = [str(queries)]

    query_types = ["simple", "dietary", "temporal", "social", "complex"]
    typed_queries = []
    for i, q in enumerate(queries[:num_queries]):
        query_type = query_types[i % len(query_types)]
        typed_queries.append((q, query_type))

    return typed_queries


# --- OPQ model loading ---


def load_opq_model(model_path: str) -> tuple[torch.Tensor, list[torch.Tensor]]:
    """Load OPQ model from local path or GCS."""
    from src.rpg.opq.trainer_gpu import load_opq_model as _load

    if model_path.startswith("gs://"):
        try:
            from google.cloud import storage
        except ImportError:
            raise ImportError("google-cloud-storage required for GCS access")

        import tempfile

        model_path = model_path.replace("gs://", "")
        bucket_name, blob_prefix = model_path.split("/", 1)

        client = storage.Client()
        bucket = client.bucket(bucket_name)

        with tempfile.TemporaryDirectory() as tmpdir:
            for filename in ["rotation_matrix.pt", "codebooks.pt"]:
                blob_name = f"{blob_prefix}/{filename}"
                blob = bucket.blob(blob_name)
                local_path = Path(tmpdir) / filename
                blob.download_to_filename(str(local_path))

            R, codebooks = _load(tmpdir)

        return R, codebooks
    else:
        return _load(model_path)


def quantize_to_tokens(
    X: torch.Tensor,
    R: torch.Tensor,
    codebooks: list[torch.Tensor],
) -> torch.Tensor:
    """Convert embeddings to 64-token semantic IDs."""
    Y = X @ R
    n, d = Y.shape
    M = len(codebooks)
    subspace_dim = d // M
    device = Y.device

    tokens = torch.zeros(n, M, dtype=torch.long, device=device)

    for m in range(M):
        start = m * subspace_dim
        end = start + subspace_dim
        Y_m = Y[:, start:end]
        centroids = codebooks[m].to(device)

        dists = torch.cdist(Y_m, centroids)
        tokens[:, m] = dists.argmin(dim=1)

    return tokens


def jaccard_similarity(tokens_a: torch.Tensor, tokens_b: torch.Tensor) -> float:
    """Compute Jaccard similarity between two token sequences."""
    set_a = set(tokens_a.tolist())
    set_b = set(tokens_b.tolist())
    intersection = len(set_a & set_b)
    union = len(set_a | set_b)
    return intersection / union if union > 0 else 0.0


def find_top_k_similar(
    query_tokens: torch.Tensor,
    all_tokens: torch.Tensor,
    k: int,
    exclude_idx: Optional[int] = None,
) -> list[tuple[int, float]]:
    """Find top-k most similar token sequences using Jaccard similarity."""
    similarities = []

    for i in range(len(all_tokens)):
        if i == exclude_idx:
            continue
        sim = jaccard_similarity(query_tokens, all_tokens[i])
        similarities.append((i, sim))

    # Sort by similarity (descending)
    similarities.sort(key=lambda x: x[1], reverse=True)

    return similarities[:k]


def tokens_to_string(tokens: torch.Tensor) -> str:
    """Convert token tensor to comma-separated string."""
    return ",".join(map(str, tokens.numpy().tolist()))


def save_jsonl(data: list[dict], path: str) -> None:
    """Save list of dicts as JSONL to local path or GCS."""
    if path.startswith("gs://"):
        import tempfile

        with tempfile.NamedTemporaryFile(suffix=".jsonl", delete=False) as f:
            for item in data:
                f.write(json.dumps(item) + "\n")
            temp_path = f.name
        upload_to_gcs(Path(temp_path), path)
    else:
        output = Path(path)
        output.parent.mkdir(parents=True, exist_ok=True)
        with open(output, "w") as f:
            for item in data:
                f.write(json.dumps(item) + "\n")


# --- Main training data generation ---


def generate_training_data(
    df: pd.DataFrame,
    opq_model_path: str,
    output_path: str,
    query_method: str = "template",
    teacher_model: Optional[str] = None,
    teacher_api_key: Optional[str] = None,
    gcp_project: Optional[str] = None,
    gcp_location: str = "us-central1",
    num_queries_per_venue: int = 3,
    top_k: int = 10,
    sample_size: Optional[int] = None,
    train_val_split: float = 0.8,
    verbose: bool = True,
) -> None:
    """Generate training data: NL query → top-k token sequences."""

    # Sample if needed
    if sample_size and sample_size < len(df):
        df = df.sample(n=sample_size, random_state=42).reset_index(drop=True)
        if verbose:
            print(f"[Data] Sampled {sample_size} venues")

    # Load OPQ model
    if verbose:
        print(f"[OPQ] Loading model from {opq_model_path}")
    R, codebooks = load_opq_model(opq_model_path)
    R = R.cpu()
    codebooks = [c.cpu() for c in codebooks]

    # Get embeddings and quantize to tokens
    if "embedding" not in df.columns:
        raise ValueError("DataFrame must have 'embedding' column")

    embeddings = np.stack(df["embedding"].values)
    X = torch.from_numpy(embeddings).float()

    if verbose:
        print("[OPQ] Quantizing venue embeddings to semantic tokens")
    all_tokens = quantize_to_tokens(X, R, codebooks)

    if verbose:
        print(f"[Data] Building token index ({len(all_tokens)} venues)")

    # Generate training pairs
    if verbose:
        print(
            f"[Data] Generating training pairs (method={query_method}, top_k={top_k})"
        )

    all_pairs = []

    # Get API key
    if not teacher_api_key:
        teacher_api_key = os.environ.get("OPENROUTER_API_KEY")

    # Get GCP project
    if not gcp_project:
        gcp_project = os.environ.get("RPG_GCP_PROJECT")

    for idx, row in df.iterrows():
        venue_name = row.get("venue_name", row.get("name", ""))
        venue_type = row.get("venue_type", row.get("category", "venue"))
        description = row.get("description", row.get("gold_text", ""))
        city = row.get("city", row.get("location_city", ""))
        neighborhood = row.get("neighborhood", row.get("location_neighborhood", ""))

        # Determine query generation method based on model/provider
        # Gemini models default to Vertex AI
        is_gemini_model = teacher_model and "gemini" in teacher_model.lower()

        # Use Vertex for Gemini models unless explicitly using OpenRouter
        use_vertex = (query_method == "vertex") or (
            query_method == "teacher" and is_gemini_model and gcp_project
        )

        if use_vertex:
            # GCP Vertex AI (for Gemini models)
            if not gcp_project:
                raise ValueError(
                    "GCP project required for Vertex AI. Set RPG_GCP_PROJECT env var."
                )
            try:
                # Map model name to Vertex model
                vertex_model = "3-flash"
                if "3.1" in str(teacher_model) or "pro" in str(teacher_model).lower():
                    vertex_model = "3.1-pro"

                queries = generate_vertex_queries(
                    venue_name=venue_name,
                    venue_type=venue_type,
                    description=description,
                    city=city,
                    neighborhood=neighborhood,
                    num_queries=num_queries_per_venue,
                    gcp_project=gcp_project,
                    gcp_location=gcp_location,
                    model=vertex_model,
                )
            except Exception as e:
                if verbose:
                    print(
                        f"[Warning] Vertex query generation failed for venue {idx}: {e}"
                    )
                queries = generate_template_queries(
                    venue_name=venue_name,
                    venue_type=venue_type,
                    city=city,
                    neighborhood=neighborhood,
                    num_queries=num_queries_per_venue,
                )
        elif query_method == "teacher":
            # OpenRouter (non-Gemini models like GPT-4, Claude)
            try:
                queries = generate_teacher_queries(
                    venue_name=venue_name,
                    venue_type=venue_type,
                    description=description,
                    city=city,
                    neighborhood=neighborhood,
                    num_queries=num_queries_per_venue,
                    api_key=teacher_api_key,
                    model=teacher_model or "openai/gpt-4o-mini",
                )
            except Exception as e:
                if verbose:
                    print(
                        f"[Warning] Teacher query generation failed for venue {idx}: {e}"
                    )
                queries = generate_template_queries(
                    venue_name=venue_name,
                    venue_type=venue_type,
                    city=city,
                    neighborhood=neighborhood,
                    num_queries=num_queries_per_venue,
                )
        else:
            queries = generate_template_queries(
                venue_name=venue_name,
                venue_type=venue_type,
                city=city,
                neighborhood=neighborhood,
                num_queries=num_queries_per_venue,
            )

        # Get tokens for this venue
        query_tokens = all_tokens[idx]

        # Find top-k similar venues
        top_k_results = find_top_k_similar(
            query_tokens, all_tokens, k=top_k, exclude_idx=idx
        )

        # Build output: top-k token sequences separated by |
        # Format: "tokens_1|tokens_2|tokens_3|..."
        token_sequences = []
        for similar_idx, similarity in top_k_results:
            token_str = tokens_to_string(all_tokens[similar_idx])
            token_sequences.append(token_str)

        output_tokens = "|".join(token_sequences)

        # Create training pair
        for query, query_type in queries:
            messages = [
                {
                    "role": "system",
                    "content": "You are a semantic tokenizer for venue retrieval. Given a user query, output top-k comma-separated token sequences (each 64 integers, 0-255 range) separated by | to retrieve matching venues.",
                },
                {
                    "role": "user",
                    "content": query,
                },
                {
                    "role": "assistant",
                    "content": output_tokens,
                },
            ]

            all_pairs.append(
                {
                    "messages": messages,
                    "metadata": {
                        "venue_id": row.get(
                            "venue_id", row.get("gers_id", f"idx_{idx}")
                        ),
                        "venue_type": venue_type,
                        "city": city,
                        "neighborhood": neighborhood,
                        "query_type": query_type,
                        "top_k": top_k,
                    },
                }
            )

        if verbose and (idx + 1) % 100 == 0:
            print(
                f"[Data] Processed {idx + 1}/{len(df)} venues -> {len(all_pairs)} training pairs"
            )

    if verbose:
        print(f"[Data] Total training pairs: {len(all_pairs)}")

    # Shuffle and split
    random.seed(42)
    random.shuffle(all_pairs)

    split_idx = int(len(all_pairs) * train_val_split)
    train_pairs = all_pairs[:split_idx]
    val_pairs = all_pairs[split_idx:]

    # Determine output paths
    output_path = Path(output_path)
    if output_path.suffix == ".jsonl":
        train_path = str(output_path.parent / "train.jsonl")
        val_path = str(output_path.parent / "validation.jsonl")
    else:
        train_path = str(output_path / "train.jsonl")
        val_path = str(output_path / "validation.jsonl")

    if verbose:
        print(f"[Data] Saving {len(train_pairs)} train samples to {train_path}")
        print(f"[Data] Saving {len(val_pairs)} validation samples to {val_path}")

    save_jsonl(train_pairs, train_path)
    save_jsonl(val_pairs, val_path)

    if verbose:
        print("[Data] Done!")
        print(f"  Train: {len(train_pairs)} samples")
        print(f"  Val: {len(val_pairs)} samples")
        print(f"  Output format: {top_k} token sequences separated by |")


def main() -> int:
    import argparse

    p = argparse.ArgumentParser(
        description="Prepare student model training data (NL query → top-k tokens)"
    )

    # Data sources
    p.add_argument("--gold-path", required=True, help="Path to gold venues parquet")
    p.add_argument(
        "--embeddings-path", default=None, help="Path to existing embeddings (optional)"
    )
    p.add_argument("--opq-model-path", default=None, help="Path to OPQ model directory")
    p.add_argument("--output-path", required=True, help="Output path for JSONL files")

    # Query generation options
    p.add_argument(
        "--query-generation-method",
        default="template",
        choices=["template", "teacher", "vertex"],
        help="Method for generating NL queries (template/teacher/vertex)",
    )
    p.add_argument(
        "--teacher-model",
        default="google/gemini-2.0-pro",
        help="Teacher model for query generation",
    )
    p.add_argument(
        "--teacher-api-key",
        default=None,
        help="OpenRouter API key (or set OPENROUTER_API_KEY env var)",
    )
    p.add_argument(
        "--gcp-project",
        default=None,
        help="GCP project for Vertex AI (or set RPG_GCP_PROJECT env var)",
    )
    p.add_argument(
        "--gcp-location", default="us-central1", help="GCP location for Vertex AI"
    )
    p.add_argument(
        "--num-queries-per-venue",
        type=int,
        default=3,
        help="Number of queries to generate per venue",
    )

    # Retrieval options
    p.add_argument(
        "--top-k",
        type=int,
        default=10,
        help="Number of token sequences to output per query",
    )

    # Data options
    p.add_argument(
        "--num-samples",
        type=int,
        default=None,
        help="Number of venues to process (default: all)",
    )
    p.add_argument(
        "--train-val-split",
        type=float,
        default=0.8,
        help="Train/validation split ratio",
    )
    p.add_argument("-v", "--verbose", action="store_true", help="Verbose output")

    args = p.parse_args()

    # Load data
    df = load_parquet(args.gold_path)

    # Check for embeddings
    if args.embeddings_path:
        emb_df = load_parquet(args.embeddings_path)
        if "venue_id" in df.columns and "venue_id" in emb_df.columns:
            df = df.merge(emb_df[["venue_id", "embedding"]], on="venue_id", how="left")
        else:
            df["embedding"] = emb_df["embedding"].values[: len(df)]
    else:
        raise ValueError("--embeddings-path is required for training data generation")

    # Determine OPQ model path
    opq_model_path = args.opq_model_path
    if not opq_model_path:
        if args.embeddings_path:
            emb_path = args.embeddings_path
            if emb_path.startswith("gs://"):
                path = emb_path.replace("gs://", "")
                bucket_name, _ = path.split("/", 1)
                opq_model_path = f"gs://{bucket_name}/models/optiona_default"
            else:
                emb_path = Path(emb_path)
                opq_model_path = str(
                    emb_path.parent.parent / "models" / "opq" / "optiona_default"
                )
        else:
            opq_model_path = "models/opq/optiona_default"

    print(f"[OPQ] Using model: {opq_model_path}")

    # Generate training data
    generate_training_data(
        df=df,
        opq_model_path=opq_model_path,
        output_path=args.output_path,
        query_method=args.query_generation_method,
        teacher_model=args.teacher_model,
        teacher_api_key=args.teacher_api_key,
        gcp_project=args.gcp_project,
        gcp_location=args.gcp_location,
        num_queries_per_venue=args.num_queries_per_venue,
        top_k=args.top_k,
        sample_size=args.num_samples,
        train_val_split=args.train_val_split,
        verbose=args.verbose,
    )

    return 0


if __name__ == "__main__":
    sys.exit(main())
