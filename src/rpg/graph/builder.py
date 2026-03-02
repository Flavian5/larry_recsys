"""
Jaccard similarity graph builder for semantic IDs.
"""

from __future__ import annotations

from pathlib import Path

import networkx as nx
import numpy as np
import pandas as pd
import torch


def jaccard_similarity(tokens_a: torch.Tensor, tokens_b: torch.Tensor) -> float:
    """
    Compute Jaccard similarity between two token vectors.

    Args:
        tokens_a: Token vector, shape (M,)
        tokens_b: Token vector, shape (M,)

    Returns:
        Jaccard similarity in [0, 1]
    """
    set_a = set(tokens_a.cpu().numpy())
    set_b = set(tokens_b.cpu().numpy())

    intersection = len(set_a & set_b)
    union = len(set_a | set_b)

    if union == 0:
        return 0.0
    return intersection / union


def compute_jaccard_matrix(tokens: torch.Tensor) -> torch.Tensor:
    """
    Compute pairwise Jaccard similarity matrix for all tokens.

    Args:
        tokens: Token matrix, shape (n, M)

    Returns:
        Similarity matrix, shape (n, n)
    """
    n, M = tokens.shape

    # Convert to sets for efficient Jaccard
    token_sets = [set(tokens[i].cpu().numpy()) for i in range(n)]

    similarities = torch.zeros(n, n)

    for i in range(n):
        for j in range(i, n):
            intersection = len(token_sets[i] & token_sets[j])
            union = len(token_sets[i] | token_sets[j])
            sim = intersection / union if union > 0 else 0.0

            similarities[i, j] = sim
            similarities[j, i] = sim

    return similarities


def build_jaccard_graph(
    tokens: torch.Tensor,
    gers_ids: list[str],
    threshold: float = 0.1,
    max_neighbors: int = 50,
    use_weights: bool = True,
) -> nx.Graph:
    """
    Build Jaccard similarity graph from semantic IDs.

    Args:
        tokens: Token matrix, shape (n, M)
        gers_ids: List of GERS IDs corresponding to tokens
        threshold: Minimum similarity to create edge
        max_neighbors: Maximum neighbors per node
        use_weights: Whether to use similarity as edge weight

    Returns:
        NetworkX graph with nodes as GERS IDs
    """
    n = len(gers_ids)

    if n != tokens.shape[0]:
        raise ValueError(f"Length mismatch: {n} IDs vs {tokens.shape[0]} token rows")

    # Compute similarity matrix
    print(f"[graph] Computing Jaccard similarities for {n} nodes...")
    similarities = compute_jaccard_matrix(tokens)

    # Build graph
    G = nx.Graph()

    # Add all nodes
    for gers_id in gers_ids:
        G.add_node(gers_id)

    # Add edges for pairs above threshold
    edge_count = 0
    for i in range(n):
        # Get indices of top-k neighbors (excluding self)
        sims = similarities[i].clone()
        sims[i] = 0  # Exclude self

        # Get top neighbors above threshold
        top_k = min(max_neighbors, n - 1)
        _, top_indices = torch.topk(sims, top_k)

        for j in top_indices:
            sim = similarities[i, j].item()
            if sim >= threshold and i < j:  # Avoid duplicate edges
                if use_weights:
                    G.add_edge(gers_ids[i], gers_ids[j], weight=sim)
                else:
                    G.add_edge(gers_ids[i], gers_ids[j])
                edge_count += 1

        if i % 1000 == 0 and i > 0:
            print(f"[graph] Processed {i}/{n} nodes, edges so far: {edge_count}")

    print(
        f"[graph] Built graph: {G.number_of_nodes()} nodes, {G.number_of_edges()} edges"
    )

    return G


def save_graph(G: nx.Graph, path: Path | str) -> None:
    """Save graph to file using GraphML format."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    # Use GraphML format (gpickle deprecated in newer networkx)
    nx.write_graphml(G, path)


def load_graph(path: Path | str) -> nx.Graph:
    """Load graph from file."""
    return nx.read_graphml(Path(path))


def graph_statistics(G: nx.Graph) -> dict:
    """
    Compute graph statistics.

    Returns:
        Dictionary with graph metrics
    """
    stats = {
        "num_nodes": G.number_of_nodes(),
        "num_edges": G.number_of_edges(),
        "density": nx.density(G),
    }

    # Connected components
    if G.number_of_nodes() > 0:
        components = list(nx.connected_components(G))
        stats["num_components"] = len(components)
        stats["largest_component_size"] = (
            max(len(c) for c in components) if components else 0
        )

    # Degree statistics
    degrees = [d for n, d in G.degree()]
    if degrees:
        stats["avg_degree"] = np.mean(degrees)
        stats["max_degree"] = max(degrees)
        stats["min_degree"] = min(degrees)

    return stats


def find_neighbors(
    G: nx.Graph,
    gers_id: str,
    k: int = 10,
    use_weights: bool = True,
) -> list[tuple[str, float]]:
    """
    Find k nearest neighbors of a GERS ID in the graph.

    Args:
        G: Similarity graph
        gers_id: Target GERS ID
        k: Number of neighbors
        use_weights: Whether to sort by weight

    Returns:
        List of (gers_id, similarity) tuples
    """
    if gers_id not in G:
        return []

    neighbors = list(G.neighbors(gers_id))

    if not neighbors:
        return []

    if use_weights:
        # Get weights
        weighted_neighbors = []
        for n in neighbors:
            weight = G[gers_id][n].get("weight", 1.0)
            weighted_neighbors.append((n, weight))
        # Sort by weight descending
        weighted_neighbors.sort(key=lambda x: x[1], reverse=True)
        return weighted_neighbors[:k]
    else:
        return [(n, 1.0) for n in neighbors[:k]]


def compute_centrality(G: nx.Graph) -> dict[str, float]:
    """
    Compute PageRank centrality for all nodes.

    Returns:
        Dictionary mapping GERS ID to centrality score
    """
    if G.number_of_nodes() == 0:
        return {}

    pagerank = nx.pagerank(G, weight="weight")
    return pagerank


def add_centrality_to_dataframe(
    df: pd.DataFrame,
    G: nx.Graph,
) -> pd.DataFrame:
    """
    Add centrality scores to DataFrame.

    Args:
        df: DataFrame with 'gers_id' column
        G: Similarity graph

    Returns:
        DataFrame with added 'centrality' column
    """
    centrality = compute_centrality(G)

    result = df.copy()
    result["centrality"] = result["gers_id"].map(centrality).fillna(0.0)

    return result
