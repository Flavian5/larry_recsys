# RPG Retrieval - Option B (GCP Fine-tuning)

This document describes the generative approach for RPG using GCP Vertex AI to fine-tune Gemini on semantic IDs. This produces a model that can directly generate semantic IDs for new queries.

## Architecture Overview

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│  Gold Venues    │────▶│  OpenRouter     │────▶│   Embeddings    │
│  (Parquet)      │     │  Embeddings     │     │   (1536-dim)    │
└─────────────────┘     └─────────────────┘     └────────┬────────┘
                                                          │
                                                          ▼
┌─────────────────┐     ┌─────────────────┐     ┌────────┴────────┐
│  Generated      │◀────│  Gemini 2.0     │◀────│  Fine-tuned     │
│  Semantic IDs   │     │  Flash          │     │  Model          │
└─────────────────┘     └─────────────────┘     └────────┬────────┘
                                                          │
                                                          ▼
                                                ┌─────────────────┐
                                                │  Training Data  │
                                                │  (Embed → ID)   │
                                                └─────────────────┘
```

## Key Differences from Option A

| Aspect | Option A (Local) | Option B (GCP Fine-tune) |
|--------|------------------|-------------------------|
| Retrieval | Graph + Jaccard | Model forward pass |
| Latency | ~10ms (graph) | ~100ms (API) |
| Quality | Good | Better (learns patterns) |
| Cost | $0.50/1M tokens | ~$3.00/hour GPU |
| Cold start | None | Model loading |

## Training Pipeline

### 1. Generate Training Data

```python
from src.rpg.opq import quantize_to_tokens
import pandas as pd

# Load embeddings
df = pd.read_parquet("data/embeddings/venues.parquet")
embeddings = np.stack(df["embedding"].values)
X = torch.from_numpy(embeddings).float()

# Generate semantic IDs
R, codebooks = load_opq_model("models/opq/default/")
tokens = quantize_to_tokens(X, R, codebooks)

# Format as training pairs
training_data = []
for i, row in df.iterrows():
    embedding_str = ",".join(map(str, X[i].numpy()[:10]))  # First 10 dims as preview
    token_str = ",".join(map(str, tokens[i].numpy()))
    training_data.append({
        "input": f"embed: {embedding_str}...",
        "output": f"tokens: {token_str}",
    })
```

### 2. Upload to GCS

```bash
gsutil cp training_data.jsonl gs://your-bucket/rpg/training/
```

### 3. Fine-tune Gemini 2.0 Flash

```bash
gcloud ai tuning jobs create \
    --model=google/gemini-2.0-flash-001 \
    --training_dataset=gs://your-bucket/rpg/training/ \
    --tuning_method=sft \
    --display_name=rpg-semantic-ids \
    --location=us-central1
```

### 4. Deploy Fine-tuned Model

```bash
gcloud ai endpoints create \
    --display-name=rpg-endpoint \
    --location=us-central1

gcloud ai versions create \
    --model=$MODEL_ID \
    --endpoint=$ENDPOINT_ID \
    --machine-type=n1-standard-4 \
    --accelerator type=nvidia-tesla-t4,count=1
```

## Inference

### Generate Semantic ID for Query

```python
import vertexai
from vertexai.generative_models import GenerativeModel

vertexai.init(project="your-project", location="us-central1")
model = GenerativeModel("gemini-2.0-flash-001-tuned")

def generate_semantic_id(query_text: str, embedding_client) -> list[int]:
    # 1. Embed query
    query_emb = embedding_client.embed_texts([query_text])[0]
    
    # 2. Truncate for prompt
    emb_preview = ",".join(map(str, query_emb[:16]))
    
    # 3. Generate tokens
    prompt = f"""Given this embedding preview: {emb_preview}...
Generate 64 semantic tokens (0-255) that represent this place.
Output format: comma-separated integers."""
    
    response = model.generate_content(prompt)
    tokens = [int(x.strip()) for x in response.text.split(",")]
    return tokens[:64]
```

### Retrieve via Graph

Once you have generated semantic IDs:

```python
from src.rpg.graph import find_neighbors

# Generate ID for query
query_tokens = generate_semantic_id("coffee shop", client)

# Find similar places via graph (pre-built from Option A)
G = load_graph("data/graphs/venues.graph")
neighbors = find_neighbors(G, query_tokens, k=10)
```

## Configuration

| Env Var | Description |
|---------|-------------|
| `GCP_PROJECT` | GCP project ID |
| `GCP_LOCATION` | Region (e.g., us-central1) |
| `RPG_TUNED_MODEL_ID` | Fine-tuned model resource name |
| `RPG_ENDPOINT_ID` | Vertex AI endpoint ID |

## Cost Estimate

| Operation | Cost |
|-----------|------|
| Fine-tuning (1 hour T4) | ~$3.00 |
| Inference (per 1K requests) | ~$0.10 |
| Storage (GCS) | ~$0.02/GB/month |

## When to Use Option B

- **High volume queries**: If serving >10K queries/day, fine-tuned model amortizes cost
- **Quality critical**: When recall matters more than latency
- **Complex queries**: Model can learn semantic patterns beyond simple Jaccard

## Hybrid Approach

Combine both:
1. Use Option B model for semantic ID generation
2. Use Option A graph for final nearest-neighbor lookup
3. Benefits: Fast generation + accurate retrieval