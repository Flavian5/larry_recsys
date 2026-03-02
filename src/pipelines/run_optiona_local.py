"""
Local runner for OptionA Retrieval Pipeline.

Usage:
    PYTHONPATH=src python -m pipelines.run_optiona_local
    # Or with options:
    PYTHONPATH=src python -m pipelines.run_optiona_local --sample-size 1000 --query-count 10

This runs the full OptionA retrieval pipeline locally without Airflow:
1. Sample gold data (always fresh, no cache)
2. Generate embeddings (cache by default)
3. Train OPQ (fresh by default)
4. Generate tokens (fresh by default)
5. Build graph (fresh by default)
6. Run sample queries

Cache options:
    --no-embedding-cache    Disable embeddings cache (force regenerate)
    --use-opq-cache         Enable OPQ model cache
    --use-token-cache       Enable tokens cache
    --use-graph-cache       Enable graph cache
    --use-cache             Enable all caches
    --no-cache              Disable all caches (same as --no-embedding-cache)
"""

from __future__ import annotations

import argparse
import sys
import time

from config.rpg_config import RPGConfig
from pipelines.airflow.dags.rpg_optiona_retrieval_dag import (
    task_build_graph,
    task_generate_embeddings,
    task_generate_tokens,
    task_run_sample_queries,
    task_sample_gold,
    task_train_opq,
)


def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Run OptionA retrieval pipeline locally.")
    p.add_argument(
        "--sample-size",
        type=int,
        default=0,
        help="Number of gold venues to sample (0 = use all, default: 0)",
    )
    p.add_argument(
        "--query-count",
        type=int,
        default=10,
        help="Number of sample queries to run (default: 10)",
    )
    p.add_argument(
        "--top-k",
        type=int,
        default=10,
        help="Number of results per query (default: 10)",
    )
    p.add_argument(
        "--gold-path",
        type=str,
        default="",
        help="Override path to gold venues parquet",
    )
    # Cache control options
    p.add_argument(
        "--no-embedding-cache",
        action="store_true",
        help="Disable embeddings cache (force regenerate embeddings)",
    )
    p.add_argument(
        "--no-cache",
        action="store_true",
        help="Disable all caches (force regenerate everything)",
    )
    p.add_argument(
        "--use-cache",
        action="store_true",
        help="Enable caching for all steps (use cache if available)",
    )
    p.add_argument(
        "--use-opq-cache",
        action="store_true",
        help="Enable OPQ model cache",
    )
    p.add_argument(
        "--use-token-cache",
        action="store_true",
        help="Enable tokens cache",
    )
    p.add_argument(
        "--use-graph-cache",
        action="store_true",
        help="Enable graph cache",
    )
    return p.parse_args()


def main() -> int:
    args = _parse_args()

    cfg = RPGConfig.from_env()

    # Determine cache settings based on CLI args and env defaults
    # CLI args override env defaults
    use_embedding_cache = (
        not args.no_embedding_cache
        and not args.no_cache
        and cfg.cache.use_embedding_cache
    )
    use_opq_cache = (
        (args.use_opq_cache or args.use_cache)
        and cfg.cache.use_opq_cache
        or args.use_cache
    )
    use_token_cache = (
        (args.use_token_cache or args.use_cache)
        and cfg.cache.use_token_cache
        or args.use_cache
    )
    use_graph_cache = (
        (args.use_graph_cache or args.use_cache)
        and cfg.cache.use_graph_cache
        or args.use_cache
    )

    print(
        f"\n[cache] Settings: embeddings={use_embedding_cache}, opq={use_opq_cache}, tokens={use_token_cache}, graph={use_graph_cache}"
    )

    # Track upstream regeneration (will be updated as tasks run)
    regenerated = {"embeddings": False, "opq": False, "tokens": False, "graph": False}

    # Sample gold (always fresh)
    print(f"\n{'='*50}")
    print("--- sample_gold ---", flush=True)
    print(f"{'='*50}", flush=True)
    t0 = time.perf_counter()
    gold_path = task_sample_gold(config=cfg, sample_size=args.sample_size)
    print(f"\nsample_gold finished in {time.perf_counter() - t0:.1f}s")
    print(f"Output: {gold_path}")

    # Generate embeddings
    print(f"\n{'='*50}")
    print("--- generate_embeddings ---", flush=True)
    print(f"[cache] use_cache={use_embedding_cache}", flush=True)
    print(f"{'='*50}", flush=True)
    t0 = time.perf_counter()
    emb_result = task_generate_embeddings(
        config=cfg, gold_path=None, use_cache=use_embedding_cache
    )
    regenerated["embeddings"] = (
        emb_result.get("regenerated", False) if isinstance(emb_result, dict) else True
    )
    print(f"\ngenerate_embeddings finished in {time.perf_counter() - t0:.1f}s")
    print(
        f"Output: {emb_result.get('path') if isinstance(emb_result, dict) else emb_result}"
    )

    # Force downstream invalidation if embeddings regenerated
    if regenerated["embeddings"]:
        use_opq_cache = False
        use_token_cache = False
        use_graph_cache = False
        print("[cache] Embeddings regenerated, invalidating downstream caches")

    # Train OPQ
    print(f"\n{'='*50}")
    print("--- train_opq ---", flush=True)
    print(f"[cache] use_cache={use_opq_cache}", flush=True)
    print(f"{'='*50}", flush=True)
    t0 = time.perf_counter()
    opq_result = task_train_opq(
        config=cfg, embeddings_path=None, use_cache=use_opq_cache
    )
    regenerated["opq"] = (
        opq_result.get("regenerated", False) if isinstance(opq_result, dict) else True
    )
    print(f"\ntrain_opq finished in {time.perf_counter() - t0:.1f}s")
    print(
        f"Output: {opq_result.get('path') if isinstance(opq_result, dict) else opq_result}"
    )

    # Force downstream invalidation if OPQ regenerated
    if regenerated["opq"]:
        use_token_cache = False
        use_graph_cache = False
        print("[cache] OPQ regenerated, invalidating downstream caches")

    # Generate tokens
    print(f"\n{'='*50}")
    print("--- generate_tokens ---", flush=True)
    print(f"[cache] use_cache={use_token_cache}", flush=True)
    print(f"{'='*50}", flush=True)
    t0 = time.perf_counter()
    token_result = task_generate_tokens(
        config=cfg, embeddings_path=None, opq_model_path=None, use_cache=use_token_cache
    )
    regenerated["tokens"] = (
        token_result.get("regenerated", False)
        if isinstance(token_result, dict)
        else True
    )
    print(f"\ngenerate_tokens finished in {time.perf_counter() - t0:.1f}s")
    print(
        f"Output: {token_result.get('path') if isinstance(token_result, dict) else token_result}"
    )

    # Force downstream invalidation if tokens regenerated
    if regenerated["tokens"]:
        use_graph_cache = False
        print("[cache] Tokens regenerated, invalidating graph cache")

    # Build graph
    print(f"\n{'='*50}")
    print("--- build_graph ---", flush=True)
    print(f"[cache] use_cache={use_graph_cache}", flush=True)
    print(f"{'='*50}", flush=True)
    t0 = time.perf_counter()
    graph_result = task_build_graph(
        config=cfg, tokens_path=None, use_cache=use_graph_cache
    )
    print(f"\nbuild_graph finished in {time.perf_counter() - t0:.1f}s")
    print(f"Output: {graph_result}")

    # Run sample queries
    print(f"\n{'='*50}")
    print("--- run_sample_queries ---", flush=True)
    print(f"{'='*50}", flush=True)
    t0 = time.perf_counter()
    query_result = task_run_sample_queries(
        config=cfg,
        tokens_path=None,
        graph_path=None,
        opq_model_path=None,
        query_count=args.query_count,
        top_k=args.top_k,
    )
    print("\n" + "=" * 50)
    print("OptionA retrieval pipeline complete!", flush=True)
    print("=" * 50)

    output_dir = cfg.local.embeddings.parent / "optiona_review"
    print(f"\nOutput directory: {output_dir}")
    print("Files:")
    for f in output_dir.glob("*"):
        print(f"  - {f.name}")

    return 0


if __name__ == "__main__":
    sys.exit(main())
