# OPQ Implementation Guide for RPG

## Overview

This guide covers the local implementation of Optimized Product Quantization (OPQ) for the Retrieval-Augmented Place Generation (RPG) system. OPQ finds an optimal rotation matrix `R` that aligns embedding subspaces for efficient product quantization into 64 semantic tokens.

## Mathematical Foundation

### The Core Problem

Standard Product Quantization splits vectors into `M` subspaces along fixed axes. However, real-world embeddings have correlated dimensions. OPQ solves:

$$\min_R \sum_{i} \|x_i - \hat{x}_i\|^2$$

Subject to:
- `R` is orthogonal: `R^T R = I`
- After rotation `y = x @ R`, subspaces have minimal variance imbalance

### Step-by-Step Algorithm

**Input:** Embedding matrix `X ∈ R^(n×d)` where `n` = samples, `d` = dimensions (e.g., 768)

**Parameters:**
- `M = 64` subspaces (matches RPG token count)
- `K = 256` centroids per subspace (1-byte per token)
- `max_iters = 50` (iteration cap for local development)
- `tol = 1e-4` (convergence threshold)

**Algorithm:**

```python
# Initialize
R = Identity(d, d)           # Start with identity
subspace_dim = d // M        # e.g., 768 // 64 = 12 dimensions per token

for iteration in range(max_iters):
    # 1. Rotate embeddings
    Y = X @ R                # Y has shape (n, d)
    Y_rotated = Y.detach()   # For k-means clustering
    
    # 2. Split into M subspaces, train K-means on each
    codebooks = []
    for m in range(M):
        start = m * subspace_dim
        end = start + subspace_dim
        Y_m = Y_rotated[:, start:end]  # (n, subspace_dim)
        
        # K-means to get K centroids
        centroids_m = kmeans(Y_m, K)   # (K, subspace_dim)
        codebooks.append(centroids_m)
    
    # 3. Reconstruct embeddings from codebooks
    X_hat = reconstruct(Y, codebooks)  # (n, d)
    
    # 4. Compute cross-covariance matrix
    # X^T @ X_hat but we want: minimize ||X @ R - X_hat||^2
    # This is equivalent to: M = X^T @ X_hat
    M = X.T @ X_hat
    
    # 5. SVD to find optimal R
    U, S, Vh = torch.svd(M)
    R_new = Vh.T @ U.T
    
    # 6. Check convergence
    diff = torch.norm(R_new - R, 'fro')
    R = R_new
    
    if diff < tol:
        break
```

### Why SVD Works (Orthogonal Procrustes)

Given:
- Original embeddings: `X`
- Current reconstruction: `X_hat`

We want rotation `R` that minimizes `||X @ R - X_hat||^2`

This is the Orthogonal Procrustes problem. The solution:
1. Form cross-covariance: `M = X^T @ X_hat`
2. SVD: `U, S, V = svd(M)`
3. Optimal rotation: `R = V @ U^T`

## Memory Analysis for 8GB RAM

| Configuration | Embeddings | Cross-Covariance | Codebooks | Total |
|---------------|------------|------------------|-----------|-------|
| 768-dim, 500 samples | 500×768×4 = 1.5MB | 768×768×4 = 2.4MB | 64×256×12×4 = 0.8MB | ~5MB |
| 768-dim, 2000 samples | 2000×768×4 = 6MB | 768×768×4 = 2.4MB | 64×256×12×4 = 0.8MB | ~10MB |
| 1536-dim, 2000 samples | 2000×1536×4 = 12MB | 1536×1536×4 = 9MB | 64×256×24×4 = 1.6MB | ~23MB |

**Recommendation:** Start with 768-dim, max 2000 samples for safety margin.

## Local Implementation Strategy

### 1. K-Means with PyTorch

For fast local execution, use faiss-cpu or torch-kmeans:

```python
import torch
from torch_kmeans import KMeans

def train_codebooks(Y: torch.Tensor, M: int, K: int) -> list[torch.Tensor]:
    """Train K-means on each of M subspaces."""
    n, d = Y.shape
    subspace_dim = d // M
    codebooks = []
    
    for m in range(M):
        start = m * subspace_dim
        end = start + subspace_dim
        Y_m = Y[:, start:end]
        
        kmeans = KMeans(n_clusters=K, init="k-means++", n_init=3)
        kmeans.fit(Y_m)
        codebooks.append(kmeans.centroids)
    
    return codebooks  # List of (K, subspace_dim) tensors
```

### 2. Reconstruction from Codebooks

```python
def reconstruct(Y: torch.Tensor, codebooks: list[torch.Tensor]) -> torch.Tensor:
    """Reconstruct embeddings from codebooks via nearest centroid lookup."""
    n, d = Y.shape
    M = len(codebooks)
    subspace_dim = d // M
    K = codebooks[0].shape[0]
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
```

### 3. Full Training Loop

```python
def opq_train(
    X: torch.Tensor,
    M: int = 64,
    K: int = 256,
    max_iters: int = 50,
    tol: float = 1e-4,
    device: str = "cpu"
) -> tuple[torch.Tensor, list[torch.Tensor]]:
    """
    Train OPQ rotation matrix and codebooks.
    
    Returns:
        R: Rotation matrix (d, d)
        codebooks: List of M tensors, each (K, subspace_dim)
    """
    X = X.to(device)
    n, d = X.shape
    subspace_dim = d // M
    
    # Initialize R as identity
    R = torch.eye(d, device=device)
    
    for iteration in range(max_iters):
        # Rotate
        Y = X @ R
        
        # Train codebooks (detach to avoid backprop through k-means)
        codebooks = train_codebooks(Y.detach(), M, K)
        
        # Reconstruct
        Y_hat = reconstruct(Y, codebooks)
        
        # Compute cross-covariance: M = X^T @ Y_hat
        M_cross = X.T @ Y_hat
        
        # SVD for optimal rotation
        U, S, Vh = torch.svd(M_cross)
        R_new = Vh.T @ U.T
        
        # Check convergence (Frobenius norm of R change)
        diff = torch.norm(R_new - R, 'fro')
        R = R_new
        
        if iteration % 10 == 0:
            # Compute reconstruction error
            error = torch.norm(Y - Y_hat, 'fro') / n
            print(f"Iter {iteration}: diff={diff:.6f}, error={error:.4f}")
        
        if diff < tol:
            print(f"Converged at iteration {iteration}")
            break
    
    return R, codebooks
```

## Generating 64-Token Semantic IDs

### Quantization

```python
def quantize_to_tokens(
    X: torch.Tensor,
    R: torch.Tensor,
    codebooks: list[torch.Tensor]
) -> torch.Tensor:
    """
    Convert embeddings to 64-token semantic IDs.
    
    Returns:
        tokens: (n, M) tensor of integer token IDs in [0, K-1]
    """
    Y = X @ R
    n, d = Y.shape
    M = len(codebooks)
    subspace_dim = d // M
    
    tokens = torch.zeros(n, M, dtype=torch.long)
    
    for m in range(M):
        start = m * subspace_dim
        end = start + subspace_dim
        Y_m = Y[:, start:end]
        centroids = codebooks[m]
        
        dists = torch.cdist(Y_m, centroids)
        tokens[:, m] = dists.argmin(dim=1)
    
    return tokens
```

### Token ID to GERS ID Mapping

Each of the 64 tokens maps to a specific range of GERS IDs. For validation:

```python
def validate_token_overlap(
    tokens_a: torch.Tensor,
    tokens_b: torch.Tensor,
    threshold: float = 0.5
) -> bool:
    """
    Check if two semantic IDs have sufficient overlap.
    
    Args:
        tokens_a: (M,) tensor of token IDs
        tokens_b: (M,) tensor of token IDs
        threshold: Minimum Jaccard similarity for "valid" overlap
    
    Returns:
        True if tokens have meaningful overlap
    """
    overlap = (tokens_a == tokens_b).sum().item()
    similarity = overlap / M
    return similarity >= threshold
```

## Smoke Tests for Local Validation

### 1. Token Distribution Check

```python
def analyze_token_distribution(tokens: torch.Tensor):
    """Check that tokens aren't all in one cluster."""
    M = tokens.shape[1]
    unique_counts = [len(torch.unique(tokens[:, m])) for m in range(M)]
    print(f"Unique tokens per subspace: min={min(unique_counts)}, max={max(unique_counts)}")
    assert min(unique_counts) > 10, "Tokens are collapsed"
```

### 2. Similarity vs Distance Test

```python
def test_semantic_similarity():
    """Same venue types should have similar tokens."""
    # Load embeddings and generate tokens
    # Compare venues of same category vs different categories
    pass  # Implementation in scripts/test_semantic_ids.py
```

### 3. Reconstruction Error Sanity Check

```python
def check_reconstruction_error(X, R, codebooks):
    Y = X @ R
    Y_hat = reconstruct(Y, codebooks)
    error = torch.norm(Y - Y_hat, 'fro') / len(X)
    print(f"Reconstruction error: {error:.4f}")
    assert error < 10.0, "Reconstruction error too high"
```

## Cloud Scale Considerations

For Vertex AI deployment:
- Use A100 40GB GPU for X^T @ X_hat matrix
- Batch processing for embeddings larger than RAM
- Store R, codebooks in GCS for serving

## References

- Original OPQ paper: "Optimized Product Quantization for Approximate Nearest Neighbor Search"
- TDD Appendix A: Orthogonal Procrustes derivation
- PyTorch `torch.svd` for matrix decomposition
- FAISS/faiss-cpu for accelerated K-means