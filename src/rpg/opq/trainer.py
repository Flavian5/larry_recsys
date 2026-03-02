"""
OPQ (Optimized Product Quantization) trainer in PyTorch.

Implements rotation matrix training via Orthogonal Procrustes with
K-means codebook learning.
"""

from __future__ import annotations

from pathlib import Path
from typing import Protocol

import numpy as np
import pandas as pd
import torch


class KMeansProto(Protocol):
    """Protocol for K-means implementation."""

    def fit(self, X: torch.Tensor) -> None: ...

    @property
    def centroids(self) -> torch.Tensor: ...


def train_codebooks(
    Y: torch.Tensor, M: int, K: int, device: str = "cpu"
) -> list[torch.Tensor]:
    """
    Train K-means codebooks for each of M subspaces.

    Args:
        Y: Rotated embeddings, shape (n, d)
        M: Number of subspaces (typically 64)
        K: Number of centroids per subspace (typically 256)
        device: Device to run on

    Returns:
        List of M tensors, each of shape (K, subspace_dim)
    """
    n, d = Y.shape
    subspace_dim = d // M
    Y = Y.to(device)
    codebooks = []

    for m in range(M):
        start = m * subspace_dim
        end = start + subspace_dim
        Y_m = Y[:, start:end]  # (n, subspace_dim)

        # Simple K-means using torch
        centroids = _kmeans_torch(Y_m, K, device=device)
        codebooks.append(centroids)

    return codebooks


def _kmeans_torch(
    X: torch.Tensor, K: int, max_iters: int = 100, device: str = "cpu"
) -> torch.Tensor:
    """
    Simple K-means implementation using PyTorch.

    Args:
        X: Input data, shape (n, d)
        K: Number of clusters
        max_iters: Max iterations
        device: Device to run on

    Returns:
        Centroids, shape (K, d)
    """
    n, d = X.shape
    X = X.to(device)

    # Initialize centroids with k-means++
    indices = torch.randint(0, n, (K,), device=device)
    centroids = X[indices].clone()

    for _ in range(max_iters):
        # Assign points to nearest centroid
        dists = torch.cdist(X, centroids)  # (n, K)
        assignments = dists.argmin(dim=1)  # (n,)

        # Update centroids
        new_centroids = torch.zeros_like(centroids)
        for k in range(K):
            mask = assignments == k
            if mask.sum() > 0:
                new_centroids[k] = X[mask].mean(dim=0)
            else:
                # Keep old centroid if no points assigned
                new_centroids[k] = centroids[k]

        # Check convergence
        if torch.allclose(new_centroids, centroids):
            break
        centroids = new_centroids

    return centroids


def reconstruct(Y: torch.Tensor, codebooks: list[torch.Tensor]) -> torch.Tensor:
    """
    Reconstruct embeddings from codebooks via nearest centroid lookup.

    Args:
        Y: Rotated embeddings, shape (n, d)
        codebooks: List of M tensors, each (K, subspace_dim)

    Returns:
        Reconstructed embeddings, shape (n, d)
    """
    n, d = Y.shape
    M = len(codebooks)
    subspace_dim = d // M
    device = Y.device

    Y_hat = torch.zeros_like(Y)

    for m in range(M):
        start = m * subspace_dim
        end = start + subspace_dim
        Y_m = Y[:, start:end]  # (n, subspace_dim)
        centroids = codebooks[m].to(device)  # (K, subspace_dim)

        # Find nearest centroid for each sample
        dists = torch.cdist(Y_m, centroids)  # (n, K)
        assignments = dists.argmin(dim=1)  # (n,)

        # Reconstruct
        Y_hat[:, start:end] = centroids[assignments]

    return Y_hat


def opq_train(
    X: torch.Tensor,
    M: int = 64,
    K: int = 256,
    max_iters: int = 50,
    tol: float = 1e-4,
    device: str = "cpu",
    verbose: bool = True,
) -> tuple[torch.Tensor, list[torch.Tensor]]:
    """
    Train OPQ rotation matrix and codebooks.

    Args:
        X: Embedding matrix, shape (n, d)
        M: Number of subspaces (typically 64)
        K: Number of centroids per subspace (typically 256)
        max_iters: Maximum iterations
        tol: Convergence tolerance
        device: Device to run on
        verbose: Print progress

    Returns:
        Tuple of:
            - R: Rotation matrix (d, d)
            - codebooks: List of M tensors, each (K, subspace_dim)
    """
    X = X.to(device)
    n, d = X.shape

    if d % M != 0:
        raise ValueError(f"Dimension {d} must be divisible by M={M}")

    subspace_dim = d // M

    if verbose:
        print(f"[OPQ] Training: {n} samples, {d} dims, {M} subspaces, {K} centroids")

    # Initialize R as identity
    R = torch.eye(d, device=device)

    for iteration in range(max_iters):
        # Rotate
        Y = X @ R

        # Train codebooks (detach to avoid backprop through k-means)
        codebooks = train_codebooks(Y.detach(), M, K, device=device)

        # Reconstruct
        Y_hat = reconstruct(Y, codebooks)

        # Compute cross-covariance: M = X^T @ Y_hat
        M_cross = X.T @ Y_hat

        # SVD for optimal rotation
        U, S, Vh = torch.svd(M_cross)
        R_new = Vh.T @ U.T

        # Check convergence (Frobenius norm of R change)
        diff = torch.norm(R_new - R, "fro")
        R = R_new

        if verbose and iteration % 10 == 0:
            # Compute reconstruction error
            error = torch.norm(Y - Y_hat, "fro") / n
            print(f"[OPQ] Iter {iteration}: diff={diff:.6f}, error={error:.4f}")

        if diff < tol:
            if verbose:
                print(f"[OPQ] Converged at iteration {iteration}")
            break
    else:
        if verbose:
            print(f"[OPQ] Reached max_iterations={max_iters}")

    return R, codebooks


def quantize_to_tokens(
    X: torch.Tensor,
    R: torch.Tensor,
    codebooks: list[torch.Tensor],
) -> torch.Tensor:
    """
    Convert embeddings to 64-token semantic IDs.

    Args:
        X: Embedding matrix, shape (n, d)
        R: Rotation matrix, shape (d, d)
        codebooks: List of M tensors, each (K, subspace_dim)

    Returns:
        tokens: (n, M) tensor of integer token IDs in [0, K-1]
    """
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


def save_opq_model(
    R: torch.Tensor,
    codebooks: list[torch.Tensor],
    output_dir: Path | str,
) -> None:
    """
    Save OPQ model (rotation matrix + codebooks).

    Args:
        R: Rotation matrix
        codebooks: List of codebook tensors
        output_dir: Directory to save to
    """
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    torch.save(R, output_dir / "rotation_matrix.pt")
    torch.save(codebooks, output_dir / "codebooks.pt")


def load_opq_model(
    model_dir: Path | str,
) -> tuple[torch.Tensor, list[torch.Tensor]]:
    """
    Load OPQ model.

    Args:
        model_dir: Directory containing model files

    Returns:
        Tuple of (R, codebooks)
    """
    model_dir = Path(model_dir)
    R = torch.load(model_dir / "rotation_matrix.pt")
    codebooks = torch.load(model_dir / "codebooks.pt")
    return R, codebooks


def embed_and_train(
    embeddings_df: pd.DataFrame,
    output_dir: Path | str,
    M: int = 64,
    K: int = 256,
    max_iters: int = 50,
    device: str = "cpu",
    verbose: bool = True,
) -> tuple[torch.Tensor, list[torch.Tensor]]:
    """
    Train OPQ model from embeddings DataFrame.

    Args:
        embeddings_df: DataFrame with 'embedding' column (numpy arrays)
        output_dir: Directory to save model
        M: Number of subspaces
        K: Number of centroids
        max_iters: Max iterations
        device: Device to run on
        verbose: Print progress

    Returns:
        Tuple of (R, codebooks)
    """
    # Convert embeddings to tensor
    embeddings = np.stack(embeddings_df["embedding"].values)
    X = torch.from_numpy(embeddings).float()

    if verbose:
        print(f"[OPQ] Loaded {len(X)} embeddings, shape: {X.shape}")

    # Train OPQ
    R, codebooks = opq_train(
        X,
        M=M,
        K=K,
        max_iters=max_iters,
        device=device,
        verbose=verbose,
    )

    # Save model
    save_opq_model(R, codebooks, output_dir)

    return R, codebooks
