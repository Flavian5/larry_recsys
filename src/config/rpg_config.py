"""
RPG (Retrieval-Augmented Place Generation) config.

Use RPGConfig.from_env() in production; use RPGConfig.for_test() in tests.
Loads .env via python-dotenv when present.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Literal

from dotenv import load_dotenv
from pydantic import BaseModel, Field

EnvKind = Literal["local", "composer-dev", "composer-prod"]
EmbeddingModel = Literal[
    "openai/text-embedding-3-small",
    "openai/text-embedding-3-large",
    "cohere/embed-english-v3",
    "cohere/embed-multilingual-v3",
]
TeacherModel = Literal[
    "openai/gpt-4o",
    "openai/gpt-4o-mini",
    "anthropic/claude-3-5-sonnet",
    "anthropic/claude-3-5-haiku",
    "google/gemini-2.0-flash",
    "google/gemini-2.0-pro",
]


class EmbeddingConfig(BaseModel, frozen=True):
    """Embedding model configuration."""

    provider: str = "openrouter"
    model: EmbeddingModel = "openai/text-embedding-3-small"
    dimension: int = 1536
    batch_size: int = 100
    max_retries: int = 3
    timeout_seconds: int = 60


class OPQConfig(BaseModel, frozen=True):
    """Optimized Product Quantization configuration."""

    subspaces: int = 64
    centroids: int = 256
    max_iterations: int = 50
    convergence_tolerance: float = 1e-4


class GraphConfig(BaseModel, frozen=True):
    """Similarity graph configuration."""

    jaccard_threshold: float = 0.1
    max_neighbors: int = 50
    use_edge_weights: bool = True


class RetrievalConfig(BaseModel, frozen=True):
    """Retrieval and re-ranking configuration."""

    num_query_variations: int = 3
    top_k_per_query: int = 10
    max_candidates: int = 100
    rerank_weights: dict[str, float] = Field(
        default_factory=lambda: {
            "consensus": 0.4,
            "mmr": 0.2,
            "centrality": 0.1,
            "diversity": 0.15,
            "confidence": 0.15,
        }
    )


class CacheConfig(BaseModel, frozen=True):
    """Cache configuration for OptionA pipeline artifacts."""

    use_embedding_cache: bool = True  # Default: use embeddings cache
    use_opq_cache: bool = False  # Default: regenerate OPQ
    use_token_cache: bool = False  # Default: regenerate tokens
    use_graph_cache: bool = False  # Default: regenerate graph


class LocalPaths(BaseModel, frozen=True):
    """Local storage paths for RPG artifacts."""

    embeddings: Path
    opq_models: Path
    graphs: Path
    synthetic: Path


class GCSPaths(BaseModel, frozen=True):
    """GCS storage paths for RPG artifacts."""

    embeddings: str = ""
    opq_models: str = ""
    graphs: str = ""
    synthetic: str = ""


class TeacherConfig(BaseModel, frozen=True):
    """Teacher model for query generation."""

    provider: str = "openrouter"  # "openrouter" or "vertex"
    model: TeacherModel = "google/gemini-2.0-pro"
    temperature: float = 0.8
    max_tokens: int = 512
    # GCP Vertex AI specific settings
    gcp_project: str | None = None
    gcp_location: str = "us-central1"


class RPGConfig(BaseModel, frozen=True):
    """Main RPG configuration."""

    env: EnvKind
    gcp_project: str | None = None
    local: LocalPaths
    gcs: GCSPaths
    embedding: EmbeddingConfig
    opq: OPQConfig
    graph: GraphConfig
    retrieval: RetrievalConfig
    teacher: TeacherConfig
    cache: CacheConfig = CacheConfig()

    # --- Factory: from environment (production) ---

    @classmethod
    def from_env(cls, base_dir: str | Path = ".") -> RPGConfig:
        """Build config from environment. Loads .env if present."""
        load_dotenv(Path(base_dir) / ".env")
        env = _detect_env()
        project = _get_env_var("RPG_GCP_PROJECT")
        base = Path(base_dir)

        return cls(
            env=env,
            gcp_project=project,
            local=LocalPaths(
                embeddings=base / "data" / "embeddings",
                opq_models=base / "models" / "opq",
                graphs=base / "data" / "graphs",
                synthetic=base / "data" / "synthetic",
            ),
            gcs=GCSPaths(
                embeddings=_get_env_var("RPG_GCS_EMBEDDINGS", ""),
                opq_models=_get_env_var("RPG_GCS_OPQ_MODELS", ""),
                graphs=_get_env_var("RPG_GCS_GRAPHS", ""),
                synthetic=_get_env_var("RPG_GCS_SYNTHETIC", ""),
            ),
            embedding=EmbeddingConfig(
                provider=_get_env_var("RPG_EMBEDDING_PROVIDER", "openrouter"),
                model=_get_env_var(
                    "RPG_EMBEDDING_MODEL", "openai/text-embedding-3-small"
                ),
                dimension=int(_get_env_var("RPG_EMBEDDING_DIMENSION", "1536")),
                batch_size=int(_get_env_var("RPG_EMBEDDING_BATCH_SIZE", "100")),
                max_retries=int(_get_env_var("RPG_EMBEDDING_MAX_RETRIES", "3")),
                timeout_seconds=int(_get_env_var("RPG_EMBEDDING_TIMEOUT", "60")),
            ),
            opq=OPQConfig(
                subspaces=int(_get_env_var("RPG_OPQ_SUBSPACES", "64")),
                centroids=int(_get_env_var("RPG_OPQ_CENTROIDS", "256")),
                max_iterations=int(_get_env_var("RPG_OPQ_MAX_ITERS", "50")),
                convergence_tolerance=float(
                    _get_env_var("RPG_OPQ_CONVERGENCE_TOL", "1e-4")
                ),
            ),
            graph=GraphConfig(
                jaccard_threshold=float(
                    _get_env_var("RPG_GRAPH_JACCARD_THRESHOLD", "0.1")
                ),
                max_neighbors=int(_get_env_var("RPG_GRAPH_MAX_NEIGHBORS", "50")),
                use_edge_weights=_get_env_var("RPG_GRAPH_USE_WEIGHTS", "true").lower()
                not in ("0", "false", "no", "n"),
            ),
            retrieval=RetrievalConfig(
                num_query_variations=int(
                    _get_env_var("RPG_RETRIEVAL_NUM_VARIATIONS", "3")
                ),
                top_k_per_query=int(_get_env_var("RPG_RETRIEVAL_TOP_K", "10")),
                max_candidates=int(_get_env_var("RPG_RETRIEVAL_MAX_CANDIDATES", "100")),
            ),
            teacher=TeacherConfig(
                provider=_get_env_var("RPG_TEACHER_PROVIDER", "openrouter"),
                model=_get_env_var("RPG_TEACHER_MODEL", "google/gemini-2.0-pro"),
                temperature=float(_get_env_var("RPG_TEACHER_TEMPERATURE", "0.8")),
                max_tokens=int(_get_env_var("RPG_TEACHER_MAX_TOKENS", "512")),
                gcp_project=_get_env_var("RPG_GCP_PROJECT"),
                gcp_location=_get_env_var("RPG_GCP_LOCATION", "us-central1"),
            ),
            cache=CacheConfig(
                use_embedding_cache=_get_env_var(
                    "RPG_USE_EMBEDDING_CACHE", "true"
                ).lower()
                not in ("0", "false", "no", "n"),
                use_opq_cache=_get_env_var("RPG_USE_OPQ_CACHE", "false").lower()
                not in ("0", "false", "no", "n"),
                use_token_cache=_get_env_var("RPG_USE_TOKEN_CACHE", "false").lower()
                not in ("0", "false", "no", "n"),
                use_graph_cache=_get_env_var("RPG_USE_GRAPH_CACHE", "false").lower()
                not in ("0", "false", "no", "n"),
            ),
        )

    # --- Factory: for tests ---

    @classmethod
    def for_test(cls, base_dir: str | Path = ".") -> RPGConfig:
        """Build a test config with overrides."""
        base = Path(base_dir)
        return cls(
            env="local",
            gcp_project=None,
            local=LocalPaths(
                embeddings=base / "data" / "embeddings",
                opq_models=base / "models" / "opq",
                graphs=base / "data" / "graphs",
                synthetic=base / "data" / "synthetic",
            ),
            gcs=GCSPaths(),
            embedding=EmbeddingConfig(),
            opq=OPQConfig(),
            graph=GraphConfig(),
            retrieval=RetrievalConfig(),
            teacher=TeacherConfig(),
        )

    # --- Helpers ---

    def embedding_path(self, filename: str) -> Path:
        """Get path for embedding file."""
        p = self.local.embeddings / filename
        p.parent.mkdir(parents=True, exist_ok=True)
        return p

    def opq_model_path(self, name: str) -> Path:
        """Get path for OPQ model file."""
        p = self.local.opq_models / name
        p.parent.mkdir(parents=True, exist_ok=True)
        return p

    def graph_path(self, name: str) -> Path:
        """Get path for graph file."""
        p = self.local.graphs / name
        p.parent.mkdir(parents=True, exist_ok=True)
        return p


# --- Module-level helpers ---


def _get_env_var(name: str, default: str | None = None) -> str | None:
    return os.getenv(name, default)


def _detect_env() -> EnvKind:
    raw = (_get_env_var("RPG_ENV", "local") or "local").lower()
    if raw in {"local", "composer-dev", "composer-prod"}:
        return raw  # type: ignore[return-value]
    return "local"
