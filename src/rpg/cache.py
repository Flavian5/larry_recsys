"""
Artifact caching utilities for RPG OptionA pipeline.

Provides metadata tagging and cache validation for embeddings, OPQ models,
tokens, and graphs.
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from ..config.rpg_config import RPGConfig


def hash_file(path: Path, algorithm: str = "sha256") -> str:
    """Compute hash of a file."""
    h = hashlib.new(algorithm)
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            h.update(chunk)
    return f"{algorithm}:{h.hexdigest()}"


def hash_string(s: str, algorithm: str = "sha256") -> str:
    """Compute hash of a string."""
    h = hashlib.new(algorithm)
    h.update(s.encode("utf-8"))
    return f"{algorithm}:{h.hexdigest()}"


def hash_config_for_artifact(config: RPGConfig, artifact_type: str) -> str:
    """Compute config fingerprint for a specific artifact type."""
    if artifact_type == "embeddings":
        parts = [
            config.embedding.model,
            str(config.embedding.dimension),
            str(config.embedding.batch_size),
        ]
    elif artifact_type == "opq_model":
        parts = [
            str(config.opq.subspaces),
            str(config.opq.centroids),
            str(config.opq.max_iterations),
            str(config.opq.convergence_tolerance),
        ]
    elif artifact_type == "tokens":
        # Tokens depend on both embedding and OPQ config
        parts = [
            str(config.embedding.dimension),
            str(config.opq.subspaces),
            str(config.opq.centroids),
        ]
    elif artifact_type == "graph":
        parts = [
            str(config.graph.jaccard_threshold),
            str(config.graph.max_neighbors),
            str(config.graph.use_edge_weights),
        ]
    else:
        parts = []

    combined = "|".join(parts)
    return hash_string(combined)


def get_source_fingerprint(source_path: Path) -> str:
    """Get fingerprint of source data file."""
    if not source_path.exists():
        return "missing"
    return hash_file(source_path)


class ArtifactCache:
    """Manages caching and metadata for pipeline artifacts."""

    def __init__(self, base_dir: Path):
        self.base_dir = Path(base_dir)

    def get_artifact_path(self, artifact_name: str) -> Path:
        """Get path for artifact file."""
        return self.base_dir / artifact_name

    def get_meta_path(self, artifact_name: str) -> Path:
        """Get path for metadata sidecar file."""
        return self.base_dir / f"{artifact_name}.meta.json"

    def is_valid(
        self,
        artifact_name: str,
        source_paths: list[Path],
        config: RPGConfig,
        artifact_type: str,
    ) -> bool:
        """
        Check if cached artifact is valid.

        Args:
            artifact_name: Name of artifact file (e.g., "embeddings.parquet")
            source_paths: List of source files this artifact depends on
            config: Current RPGConfig
            artifact_type: Type of artifact (embeddings, opq_model, tokens, graph)

        Returns:
            True if cache is valid, False otherwise
        """
        artifact_path = self.get_artifact_path(artifact_name)
        meta_path = self.get_meta_path(artifact_name)

        # Check artifact exists
        if not artifact_path.exists():
            return False

        # Check metadata exists
        if not meta_path.exists():
            return False

        try:
            with open(meta_path) as f:
                meta = json.load(f)
        except (OSError, json.JSONDecodeError):
            return False

        # Validate source hashes haven't changed
        for src_path in source_paths:
            src_name = src_path.name
            src_hash = get_source_fingerprint(src_path)
            stored_hash = meta.get("source_deps", {}).get(src_name, {}).get("hash")

            if stored_hash is None or stored_hash != src_hash:
                return False

        # Validate config hasn't changed
        current_config_hash = hash_config_for_artifact(config, artifact_type)
        if meta.get("config_hash") != current_config_hash:
            return False

        return True

    def save_metadata(
        self,
        artifact_name: str,
        artifact_type: str,
        source_paths: list[Path],
        config: RPGConfig,
        extra: dict[str, Any] | None = None,
    ) -> Path:
        """
        Save metadata sidecar file for an artifact.

        Args:
            artifact_name: Name of artifact file
            artifact_type: Type of artifact
            source_paths: List of source files this artifact depends on
            config: Current RPGConfig
            extra: Additional metadata to store

        Returns:
            Path to the metadata file
        """
        meta_path = self.get_meta_path(artifact_name)

        # Build source dependencies
        source_deps = {}
        for src_path in source_paths:
            if src_path.exists():
                source_deps[src_path.name] = {
                    "path": str(src_path),
                    "hash": get_source_fingerprint(src_path),
                }

        # Build metadata
        meta = {
            "artifact_type": artifact_type,
            "version": "1.0.0",
            "created_at": datetime.now(UTC).isoformat(),
            "source_deps": source_deps,
            "config_hash": hash_config_for_artifact(config, artifact_type),
        }

        # Add extra fields
        if extra:
            meta.update(extra)

        # Write metadata
        meta_path.parent.mkdir(parents=True, exist_ok=True)
        with open(meta_path, "w") as f:
            json.dump(meta, f, indent=2)

        return meta_path

    def load_metadata(self, artifact_name: str) -> dict[str, Any] | None:
        """Load metadata for an artifact, or None if not found."""
        meta_path = self.get_meta_path(artifact_name)
        if not meta_path.exists():
            return None

        try:
            with open(meta_path) as f:
                return json.load(f)
        except (OSError, json.JSONDecodeError):
            return None

    def invalidate(self, artifact_name: str) -> bool:
        """
        Delete artifact and its metadata.

        Args:
            artifact_name: Name of artifact to invalidate

        Returns:
            True if something was deleted, False if nothing existed
        """
        artifact_path = self.get_artifact_path(artifact_name)
        meta_path = self.get_meta_path(artifact_name)

        deleted = False
        if artifact_path.exists():
            artifact_path.unlink()
            deleted = True
        if meta_path.exists():
            meta_path.unlink()
            deleted = True

        return deleted


def get_optiona_cache() -> ArtifactCache:
    """Get ArtifactCache for OptionA output directory."""
    from ..config.rpg_config import RPGConfig

    cfg = RPGConfig.from_env()
    output_dir = cfg.local.embeddings.parent / "optiona_review"
    return ArtifactCache(output_dir)
