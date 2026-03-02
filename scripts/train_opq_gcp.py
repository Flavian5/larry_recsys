#!/usr/bin/env python
"""
GCP GPU-accelerated OPQ training script.

Usage:
    # Local GPU (if available)
    PYTHONPATH=src python scripts/train_opq_gcp.py --device cuda

    # GCS data (if embeddings already in GCS)
    PYTHONPATH=src python scripts/train_opq_gcp.py \
        --embeddings-gcs-path gs://bucket/optiona/embeddings.parquet \
        --output-gcs-path gs://bucket/optiona/opq_models/optiona_default \
        --project my-project

    # With custom hyperparameters
    PYTHONPATH=src python scripts/train_opq_gcp.py \
        --device cuda \
        --subspaces 64 \
        --centroids 256 \
        --max-iterations 30
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import torch
from src.rpg.opq.trainer_gpu import (
    get_device,
)

# Import GPU trainer
from src.rpg.opq.trainer_gpu import (
    opq_train as opq_train_gpu,
)


def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Train OPQ model with GPU acceleration on GCP."
    )

    # Data paths
    p.add_argument(
        "--embeddings-path",
        type=str,
        default="",
        help="Path to embeddings parquet (local or GCS)",
    )
    p.add_argument(
        "--output-dir",
        type=str,
        default="models/opq/optiona_default",
        help="Output directory for OPQ model",
    )

    # Device
    p.add_argument(
        "--device",
        type=str,
        default="auto",
        choices=["auto", "cuda", "cpu"],
        help="Device to use (auto = GPU if available)",
    )

    # Hyperparameters
    p.add_argument(
        "--subspaces",
        "-M",
        type=int,
        default=64,
        help="Number of subspaces (default: 64)",
    )
    p.add_argument(
        "--centroids",
        "-K",
        type=int,
        default=256,
        help="Number of centroids per subspace (default: 256)",
    )
    p.add_argument(
        "--max-iterations",
        type=int,
        default=30,
        help="Max OPQ iterations (default: 30)",
    )
    p.add_argument(
        "--kmeans-iterations",
        type=int,
        default=20,
        help="Max K-means iterations per subspace (default: 20)",
    )

    # AMP (automatic mixed precision)
    p.add_argument(
        "--no-amp",
        action="store_true",
        help="Disable automatic mixed precision (FP16)",
    )

    # Verbose
    p.add_argument(
        "--verbose",
        "-v",
        action="store_true",
        help="Enable verbose output",
    )

    # Test mode (small sample)
    p.add_argument(
        "--test",
        action="store_true",
        help="Run in test mode with small sample",
    )

    return p.parse_args()


def load_embeddings(path: str) -> pd.DataFrame:
    """Load embeddings from local path or GCS."""
    if path.startswith("gs://"):
        # GCS path
        try:
            from google.cloud import storage
        except ImportError:
            raise ImportError(
                "google-cloud-storage required for GCS access. "
                "Install: pip install google-cloud-storage"
            )

        # Parse GCS path
        path = path.replace("gs://", "")
        bucket_name, blob_path = path.split("/", 1)

        client = storage.Client()
        bucket = client.bucket(bucket_name)
        blob = bucket.blob(blob_path)

        # Download to temp
        import tempfile

        with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as f:
            blob.download_to_file(f)
            temp_path = f.name

        df = pd.read_parquet(temp_path)
        Path(temp_path).unlink()
        return df
    else:
        # Local path
        return pd.read_parquet(path)


def save_model_to_gcs(model_dir: Path, gcs_path: str) -> None:
    """Save model to GCS."""
    try:
        from google.cloud import storage
    except ImportError:
        raise ImportError("google-cloud-storage required for GCS access")

    # Parse GCS path
    gcs_path = gcs_path.replace("gs://", "")
    bucket_name, blob_prefix = gcs_path.split("/", 1)

    client = storage.Client()
    bucket = client.bucket(bucket_name)

    # Upload files
    for file_path in model_dir.glob("*"):
        blob_name = f"{blob_prefix}/{file_path.name}"
        blob = bucket.blob(blob_name)
        blob.upload_from_filename(str(file_path))
        print(f"[GCS] Uploaded {blob_name}")


def main() -> int:
    args = _parse_args()

    # Determine device
    device = get_device() if args.device == "auto" else args.device

    print("[OPQ] Starting GPU-accelerated OPQ training")
    print(f"[OPQ] Device: {device}")
    print(f"[OPQ] Subspaces: {args.subspaces}, Centroids: {args.centroids}")
    print(f"[OPQ] Max iterations: {args.max_iterations}")

    if device == "cuda" and torch.cuda.is_available():
        print(f"[OPQ] GPU: {torch.cuda.get_device_name(0)}")
        mem = torch.cuda.get_device_properties(0).total_memory / 1e9
        print(f"[OPQ] GPU Memory: {mem:.1f} GB")
    else:
        print("[OPQ] WARNING: Running on CPU (GPU not available)")

    # Load embeddings
    if args.embeddings_path:
        embeddings_path = args.embeddings_path
    else:
        # Default local path
        embeddings_path = "data/optiona_review/embeddings.parquet"

    print(f"[OPQ] Loading embeddings from {embeddings_path}")
    df = load_embeddings(embeddings_path)

    if args.test:
        # Use small sample for testing
        df = df.head(1000)
        print(f"[OPQ] Test mode: using {len(df)} samples")

    print(f"[OPQ] Loaded {len(df)} embeddings, dim={len(df['embedding'].iloc[0])}")

    # Check memory requirements
    n = len(df)
    d = len(df["embedding"].iloc[0])
    mem_needed = (n * d * 4) / 1e9  # float32 = 4 bytes
    print(f"[OPQ] Estimated memory: {mem_needed:.2f} GB")

    if device == "cuda" and torch.cuda.is_available():
        avail_mem = torch.cuda.get_device_properties(0).total_memory / 1e9
        if mem_needed > avail_mem * 0.8:
            print(f"[OPQ] WARNING: May exceed GPU memory ({avail_mem:.1f} GB)")

    # Convert to tensor
    embeddings = np.stack(df["embedding"].values)
    X = torch.from_numpy(embeddings).float()

    # Train OPQ
    t0 = time.perf_counter()

    R, codebooks = opq_train_gpu(
        X,
        M=args.subspaces,
        K=args.centroids,
        max_iters=args.max_iterations,
        device=device,
        use_amp=not args.no_amp,
        verbose=args.verbose,
    )

    elapsed = time.perf_counter() - t0
    print(f"[OPQ] Training completed in {elapsed:.1f}s")

    # Save model
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    from src.rpg.opq.trainer_gpu import save_opq_model

    save_opq_model(R, codebooks, output_dir)

    print(f"[OPQ] Saved model to {output_dir}")

    # Upload to GCS if specified
    if args.output_dir.startswith("gs://"):
        save_model_to_gcs(output_dir, args.output_dir)

    print("[OPQ] Done!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
