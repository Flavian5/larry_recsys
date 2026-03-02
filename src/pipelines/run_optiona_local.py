"""
Local runner for OptionA Retrieval Pipeline.

Usage:
    PYTHONPATH=src python -m pipelines.run_optiona_local
    # Or with options:
    PYTHONPATH=src python -m pipelines.run_optiona_local --sample-size 1000 --query-count 10

This runs the full OptionA retrieval pipeline locally without Airflow:
1. Sample gold data
2. Generate embeddings
3. Train OPQ
4. Generate tokens
5. Build graph
6. Run sample queries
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
    return p.parse_args()


def main() -> int:
    args = _parse_args()

    cfg = RPGConfig.from_env()

    # Build task list
    tasks = [
        (
            "sample_gold",
            lambda: task_sample_gold(config=cfg, sample_size=args.sample_size),
        ),
        ("generate_embeddings", lambda: task_generate_embeddings(config=cfg)),
        ("train_opq", lambda: task_train_opq(config=cfg)),
        ("generate_tokens", lambda: task_generate_tokens(config=cfg)),
        ("build_graph", lambda: task_build_graph(config=cfg)),
        (
            "run_sample_queries",
            lambda: task_run_sample_queries(
                config=cfg,
                query_count=args.query_count,
                top_k=args.top_k,
            ),
        ),
    ]

    for name, task_fn in tasks:
        print(f"\n{'='*50}")
        print(f"--- {name} ---", flush=True)
        print(f"{'='*50}", flush=True)
        t0 = time.perf_counter()
        try:
            result = task_fn()
            elapsed = time.perf_counter() - t0
            print(f"\n{name} finished in {elapsed:.1f}s", flush=True)
            if result:
                print(f"Output: {result}", flush=True)
        except Exception as e:
            print(
                f"Task {name} failed after {time.perf_counter() - t0:.1f}s: {e}",
                file=sys.stderr,
            )
            import traceback

            traceback.print_exc()
            return 1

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
