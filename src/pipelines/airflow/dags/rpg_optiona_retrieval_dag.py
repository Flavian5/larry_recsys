"""
RPG OptionA Retrieval DAG - Proof of Concept

This DAG implements the full OptionA retrieval pipeline:
1. Sample gold data (configurable size, default 1000)
2. Generate embeddings via OpenRouter
3. Train OPQ rotation matrix
4. Generate semantic IDs (tokens)
5. Build Jaccard similarity graph
6. Run sample queries and save results for review

Usage:
    # Trigger via Airflow
    airflow dags trigger rpg_optiona_retrieval

    # Or run locally
    PYTHONPATH=src python -m pipelines.run_optiona_local
"""

from datetime import datetime
from os import getenv
from pathlib import Path
from typing import TYPE_CHECKING

import numpy as np
import pandas as pd
import torch
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

from config.rpg_config import RPGConfig
from src.rpg.embeddings.client import OpenRouterEmbeddingClient
from src.rpg.graph.builder import build_jaccard_graph, save_graph
from src.rpg.opq.trainer import opq_train, quantize_to_tokens, save_opq_model
from src.rpg.retrieval.search import RetrievalEngine, SimpleQueryGenerator

if TYPE_CHECKING:
    pass


# Default config values
# Use None/0 to process ALL gold data (no sampling)
DEFAULT_SAMPLE_SIZE = 0
DEFAULT_QUERY_COUNT = 10
DEFAULT_TOP_K = 10


def get_rpg_config() -> RPGConfig:
    """Get RPG config from environment."""
    return RPGConfig.from_env()


def _default_data_dir() -> Path:
    return Path(".") / "data"


def _optiona_output_dir(cfg: RPGConfig) -> Path:
    """OptionA output directory: data/optiona_review."""
    return cfg.local.embeddings.parent / "optiona_review"


def task_sample_gold(
    *,
    config: RPGConfig | None = None,
    sample_size: int | None = None,
    **_context: object,
) -> str:
    """
    Load all gold data for retrieval pipeline (no sampling).
    If sample_size is provided and positive, samples that many; otherwise uses all data.

    Returns path to gold parquet file.
    """
    cfg = config or get_rpg_config()
    data_dir = _default_data_dir()

    # Find gold file
    gold_dir = data_dir / "gold"
    gold_files = list(gold_dir.glob("venues*.parquet"))

    if not gold_files:
        raise FileNotFoundError(
            f"No gold venues found in {gold_dir}. "
            "Run data foundation pipeline first."
        )

    gold_path = gold_files[0]
    print(f"[optiona] Loading gold from {gold_path}", flush=True)

    df = pd.read_parquet(gold_path)
    print(f"[optiona] Gold has {len(df)} rows", flush=True)

    # Use all data unless sample_size is explicitly specified and positive
    if sample_size and sample_size > 0 and len(df) > sample_size:
        df = df.sample(n=sample_size, random_state=42)
        print(f"[optiona] Sampled to {len(df)} rows", flush=True)
    else:
        print(f"[optiona] Using all {len(df)} rows (no sampling)", flush=True)

    # Ensure gold_text exists
    if "gold_text" not in df.columns:
        raise ValueError("Gold data must have 'gold_text' column")

    # Ensure gers_id exists
    if "gers_id" not in df.columns:
        raise ValueError("Gold data must have 'gers_id' column")

    # Save gold (sampled or full)
    output_dir = _optiona_output_dir(cfg)
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "sampled_gold.parquet"
    df.to_parquet(output_path, index=False)

    print(f"[optiona] Saved {len(df)} rows to {output_path}", flush=True)
    return str(output_path)


def task_generate_embeddings(
    *,
    config: RPGConfig | None = None,
    gold_path: str | None = None,
    **_context: object,
) -> str:
    """
    Generate embeddings for sampled gold data via OpenRouter.

    Returns path to embeddings parquet file.
    """
    cfg = config or get_rpg_config()

    if not gold_path:
        output_dir = _optiona_output_dir(cfg)
        gold_path = str(output_dir / "sampled_gold.parquet")

    df = pd.read_parquet(gold_path)

    api_key = getenv("OPENROUTER_API_KEY")
    if not api_key:
        raise ValueError("OPENROUTER_API_KEY environment variable not set")

    client = OpenRouterEmbeddingClient(
        api_key=api_key,
        model=cfg.embedding.model,
        dimension=cfg.embedding.dimension,
        batch_size=cfg.embedding.batch_size,
        max_retries=cfg.embedding.max_retries,
    )

    print(f"[optiona] Generating embeddings for {len(df)} rows...", flush=True)
    result = client.embed_dataframe(df, text_column="gold_text")

    # Save
    output_dir = _optiona_output_dir(cfg)
    output_path = output_dir / "embeddings.parquet"
    result.to_parquet(output_path, index=False)

    print(f"[optiona] Saved embeddings to {output_path}", flush=True)
    return str(output_path)


def task_train_opq(
    *,
    config: RPGConfig | None = None,
    embeddings_path: str | None = None,
    **_context: object,
) -> str:
    """
    Train OPQ rotation matrix and codebooks.

    Returns path to saved model directory.
    """
    cfg = config or get_rpg_config()

    if not embeddings_path:
        output_dir = _optiona_output_dir(cfg)
        embeddings_path = str(output_dir / "embeddings.parquet")

    df = pd.read_parquet(embeddings_path)

    # Convert embeddings to tensor
    embeddings = np.stack(df["embedding"].values)
    X = torch.from_numpy(embeddings).float()

    print(
        f"[optiona] Training OPQ on {len(X)} embeddings, dim={X.shape[1]}", flush=True
    )

    # Train OPQ
    R, codebooks = opq_train(
        X,
        M=cfg.opq.subspaces,
        K=cfg.opq.centroids,
        max_iters=cfg.opq.max_iterations,
        device="cpu",
        verbose=True,
    )

    # Save model
    model_dir = cfg.opq_model_path("optiona_default")
    save_opq_model(R, codebooks, model_dir)

    print(f"[optiona] Saved OPQ model to {model_dir}", flush=True)
    return str(model_dir)


def task_generate_tokens(
    *,
    config: RPGConfig | None = None,
    embeddings_path: str | None = None,
    opq_model_path: str | None = None,
    **_context: object,
) -> str:
    """
    Generate semantic ID tokens for all embeddings.

    Returns path to tokens parquet file.
    """
    cfg = config or get_rpg_config()

    if not embeddings_path:
        output_dir = _optiona_output_dir(cfg)
        embeddings_path = str(output_dir / "embeddings.parquet")

    if not opq_model_path:
        opq_model_path = str(cfg.opq_model_path("optiona_default"))

    df = pd.read_parquet(embeddings_path)

    # Load OPQ model
    R = torch.load(f"{opq_model_path}/rotation_matrix.pt")
    codebooks = torch.load(f"{opq_model_path}/codebooks.pt")

    # Convert embeddings to tensor
    embeddings = np.stack(df["embedding"].values)
    X = torch.from_numpy(embeddings).float()

    print(f"[optiona] Generating tokens for {len(X)} rows...", flush=True)

    # Quantize to tokens
    tokens = quantize_to_tokens(X, R, codebooks)

    # Add tokens to dataframe
    df = df.copy()
    df["tokens"] = [tokens[i].numpy() for i in range(len(tokens))]

    # Save
    output_dir = _optiona_output_dir(cfg)
    output_path = output_dir / "tokens.parquet"
    df.to_parquet(output_path, index=False)

    print(f"[optiona] Saved tokens to {output_path}", flush=True)
    return str(output_path)


def task_build_graph(
    *,
    config: RPGConfig | None = None,
    tokens_path: str | None = None,
    **_context: object,
) -> str:
    """
    Build Jaccard similarity graph from semantic IDs.

    Returns path to saved graph file.
    """
    cfg = config or get_rpg_config()

    if not tokens_path:
        output_dir = _optiona_output_dir(cfg)
        tokens_path = str(output_dir / "tokens.parquet")

    df = pd.read_parquet(tokens_path)

    # Convert tokens to tensor
    tokens_list = df["tokens"].values
    tokens = torch.tensor(np.stack(tokens_list))
    gers_ids = df["gers_id"].tolist()

    print(f"[optiona] Building Jaccard graph for {len(gers_ids)} nodes...", flush=True)

    # Build graph
    G = build_jaccard_graph(
        tokens=tokens,
        gers_ids=gers_ids,
        threshold=cfg.graph.jaccard_threshold,
        max_neighbors=cfg.graph.max_neighbors,
        use_weights=cfg.graph.use_edge_weights,
    )

    # Save
    output_dir = _optiona_output_dir(cfg)
    output_path = output_dir / "graph.graphml"
    save_graph(G, output_path)

    print(f"[optiona] Saved graph to {output_path}", flush=True)
    print(
        f"[optiona] Graph stats: {G.number_of_nodes()} nodes, {G.number_of_edges()} edges",
        flush=True,
    )
    return str(output_path)


def task_run_sample_queries(
    *,
    config: RPGConfig | None = None,
    tokens_path: str | None = None,
    graph_path: str | None = None,
    opq_model_path: str | None = None,
    query_count: int = DEFAULT_QUERY_COUNT,
    top_k: int = DEFAULT_TOP_K,
    **_context: object,
) -> str:
    """
    Run sample queries and save results for human review.

    Returns path to results parquet file.
    """
    from src.rpg.graph.builder import load_graph

    cfg = config or get_rpg_config()

    if not tokens_path:
        output_dir = _optiona_output_dir(cfg)
        tokens_path = str(output_dir / "tokens.parquet")

    if not graph_path:
        output_dir = _optiona_output_dir(cfg)
        graph_path = str(output_dir / "graph.graphml")

    if not opq_model_path:
        opq_model_path = str(cfg.opq_model_path("optiona_default"))

    # Load data
    df = pd.read_parquet(tokens_path)
    G = load_graph(graph_path)

    # Load OPQ model
    R = torch.load(f"{opq_model_path}/rotation_matrix.pt")
    codebooks = torch.load(f"{opq_model_path}/codebooks.pt")

    # Create retrieval engine
    engine = RetrievalEngine(
        opq_model=(R, codebooks),
        graph=G,
        candidates_df=df,
        query_generator=SimpleQueryGenerator(),
        rerank_weights=cfg.retrieval.rerank_weights,
    )

    # Sample queries for testing (derived from gold data)
    sample_venues = df.sample(n=min(query_count, len(df)), random_state=42)
    queries = sample_venues["gold_text"].tolist()

    print(f"[optiona] Running {len(queries)} sample queries...", flush=True)

    results = []
    for i, query_text in enumerate(queries):
        # Use the venue's own embedding as the query embedding
        idx = sample_venues.index.get_loc(i) if i in sample_venues.index else i
        query_emb = df.iloc[idx]["embedding"]

        # Retrieve
        retrieval_results = engine.retrieve(
            query_embedding=query_emb,
            num_variations=cfg.retrieval.num_query_variations,
            top_k=top_k,
            use_reranking=True,
        )

        results.append(
            {
                "query": query_text,
                "query_gers_id": sample_venues.iloc[i]["gers_id"],
                "retrieved_ids": [r[0] for r in retrieval_results],
                "scores": [r[1] for r in retrieval_results],
            }
        )

        if (i + 1) % 5 == 0:
            print(f"[optiona] Processed {i + 1}/{len(queries)} queries", flush=True)

    # Save results
    results_df = pd.DataFrame(results)
    output_dir = _optiona_output_dir(cfg)
    output_path = (
        output_dir / f"retrieval_results_{datetime.now().strftime('%Y%m%d')}.parquet"
    )
    results_df.to_parquet(output_path, index=False)

    print(f"[optiona] Saved {len(results)} query results to {output_path}", flush=True)
    return str(output_path)


# Default sample size from env or use 0 (means all data)
def _get_sample_size() -> int:
    val = getenv("RPG_OPTIONA_SAMPLE_SIZE", "0")
    return int(val) if val else 0


def _get_query_count() -> int:
    return int(getenv("RPG_OPTIONA_QUERY_COUNT", "10"))


with DAG(
    dag_id="rpg_optiona_retrieval",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["rpg", "retrieval", "optiona"],
) as dag:
    sample_size = _get_sample_size()
    query_count = _get_query_count()

    sample_gold = PythonOperator(
        task_id="sample_gold",
        python_callable=task_sample_gold,
        op_kwargs={"sample_size": sample_size},
    )

    generate_embeddings = PythonOperator(
        task_id="generate_embeddings",
        python_callable=task_generate_embeddings,
    )

    train_opq = PythonOperator(
        task_id="train_opq",
        python_callable=task_train_opq,
    )

    generate_tokens = PythonOperator(
        task_id="generate_tokens",
        python_callable=task_generate_tokens,
    )

    build_graph = PythonOperator(
        task_id="build_graph",
        python_callable=task_build_graph,
    )

    run_sample_queries = PythonOperator(
        task_id="run_sample_queries",
        python_callable=task_run_sample_queries,
        op_kwargs={"query_count": query_count},
    )

    # Task dependencies
    (
        sample_gold
        >> generate_embeddings
        >> train_opq
        >> generate_tokens
        >> build_graph
        >> run_sample_queries
    )
