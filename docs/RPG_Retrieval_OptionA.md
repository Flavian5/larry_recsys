# RPG Retrieval - Option A (Local Retrieval)

This document describes the local retrieval approach for RPG (Retrieval-Augmented Place Generation), using OpenRouter embeddings, OPQ for semantic IDs, and a Jaccard similarity graph for retrieval.

## Architecture Overview

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│  Gold Venues    │────▶│  OpenRouter     │────▶│   Embeddings    │
│  (Parquet)      │     │  Embeddings     │     │   (1536-dim)    │
└─────────────────┘     └─────────────────┘     └────────┬────────┘
                                                          │
                                                          ▼
┌─────────────────┐     ┌─────────────────┐     ┌────────┴────────┐
│  Retrieval      │◀────│  Reranker       │◀────│  Candidates     │
│  Results        │     │  (5 criteria)   │     │  (Token Search) │
└─────────────────┘     └─────────────────┘     └─────────────────┘
                                                          ▲
                                                          │
                        ┌─────────────────────────────────┘
                        │
                        ▼
              ┌─────────────────┐     ┌─────────────────┐
              │  Jaccard Graph  │◀────│  Semantic IDs   │
              │  (NetworkX)     │     │  (64 tokens)    │
              └─────────────────┘     └─────────────────┘
                        ▲
                        │
                        ▼
              ┌─────────────────┐
              │  OPQ Model      │
              │  (R + Codebooks)│
              └─────────────────┘
```

## Components

### 1. Embeddings (OpenRouter)

- **Model**: `openai/text-embedding-3-small` (1536-dim)
- **Config**: `src/config/rpg_config.py` → `EmbeddingConfig`
- **Client**: `src/rpg/embeddings/client.py` → `OpenRouterEmbeddingClient`
- **Env Vars**:
  - `OPENROUTER_API_KEY`
  - `RPG_EMBEDDING_MODEL`
  - `RPG_EMBEDDING_BATCH_SIZE`

```python
from src.rpg.embeddings import OpenRouterEmbeddingClient

client = OpenRouterEmbeddingClient(api_key=os.getenv("OPENROUTER_API_KEY"))
df = client.embed_dataframe(venues_df, text_column="gold_text")
```

### 2. OPQ (Optimized Product Quantization)

- **Purpose**: Compress embeddings → 64-token semantic IDs
- **Config**: `src/config/rpg_config.py` → `OPQConfig`
- **Trainer**: `src/rpg/opq/trainer.py`

#### OPQ Training Algorithm

```
1. Initialize rotation matrix R = I (identity)
2. Repeat until convergence:
   a. Y = X @ R           # Rotate embeddings
   b. Codebooks = kmeans(Y, M subspaces, K centroids)
   c. Y_hat = reconstruct(Y, Codebooks)
   d. M = X^T @ Y_hat     # Cross-covariance
   e. U, S, V = SVD(M)
   f. R = V @ U^T         # Orthogonal Procrustes
3. Return R, Codebooks
```

#### Semantic ID Generation

```python
from src.rpg.opq import quantize_to_tokens

tokens = quantize_to_tokens(X, R, codebooks)  # (n, 64) int64
```

### 3. Jaccard Similarity Graph

- **Purpose**: Enable fast nearest-neighbor lookup via token overlap
- **Builder**: `src/rpg/graph/builder.py`
- **Similarity**: Jaccard(Tok_i, Tok_j) = |Tok_i ∩ Tok_j| / |Tok_i ∪ Tok_j|

```python
from src.rpg.graph import build_jaccard_graph

G = build_jaccard_graph(
    tokens=tokens,
    gers_ids=gers_ids,
    threshold=0.1,
    max_neighbors=50,
)
```

### 4. Multi-Query Retrieval + Reranking

- **Generator**: `SimpleQueryGenerator` (local) or `TeacherQueryGenerator` (LLM)
- **Reranker**: `src/rpg/retrieval/search.py` → `Reranker`
- **5 Criteria with Weights**:
  - **Consensus (0.4)**: Candidate appears in top-k across multiple query variations
  - **MMR (0.2)**: Maximal Marginal Relevance - balance relevance vs diversity
  - **Centrality (0.1)**: PageRank in similarity graph
  - **Diversity (0.15)**: Jaccard distance from other candidates
  - **Confidence (0.15)**: Source quality (confidence column or source_rank)

```python
from src.rpg.retrieval import RetrievalEngine

engine = RetrievalEngine(
    opq_model=(R, codebooks),
    graph=G,
    candidates_df=df,
)

results = engine.retrieve(
    query_embedding=q_emb,
    num_variations=3,
    top_k=10,
    use_reranking=True,
)
```

## Pipeline Execution

### Local

```bash
# 1. Generate embeddings
python -m src.rpg.embeddings.client \
    --gold-path data/gold/venues.parquet \
    --output-path data/embeddings/venues.parquet

# 2. Train OPQ
python -m src.rpg.opq.trainer \
    --embeddings data/embeddings/venues.parquet \
    --output models/opq/default/

# 3. Build graph
python -m src.rpg.graph.builder \
    --tokens data/tokens/venues.parquet \
    --output data/graphs/venues.graph

# 4. Run retrieval
python -m src.rpg.retrieval.search \
    --query "coffee shop near me" \
    --top-k 10
```

### Airflow

See `src/pipelines/airflow/dags/rpg_retrieval_dag.py` (future).

## Configuration Reference

| Env Var | Default | Description |
|---------|---------|-------------|
| `RPG_EMBEDDING_MODEL` | `openai/text-embedding-3-small` | Embedding model |
| `RPG_EMBEDDING_DIMENSION` | `1536` | Embedding dimension |
| `RPG_OPQ_SUBSPACES` | `64` | Number of subspaces (tokens) |
| `RPG_OPQ_CENTROIDS` | `256` | Centroids per subspace |
| `RPG_GRAPH_JACCARD_THRESHOLD` | `0.1` | Min similarity for edge |
| `RPG_GRAPH_MAX_NEIGHBORS` | `50` | Max neighbors per node |
| `RPG_RETRIEVAL_NUM_VARIATIONS` | `3` | Query variations |
| `RPG_RETRIEVAL_TOP_K` | `10` | Results to return |

## Trade-offs

| Aspect | Option A (Local) | Option B (GCP Fine-tune) |
|--------|------------------|-------------------------|
| Cost | Low (API calls) | High (GPU training) |
| Latency | Fast (graph lookup) | Fast (model forward) |
| Quality | Good | Better |
| Complexity | Medium | High |
| Customization | Limited | Full |

## Future: Option B (GCP Fine-tuning)

See `docs/RPG_Generative_OptionB.md` for the generative approach using Gemini fine-tuned on semantic IDs.