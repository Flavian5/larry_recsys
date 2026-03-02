# Student Model Training Guide for RPG

## Overview

This guide covers training a lightweight student model that maps **natural language user queries** directly to **64 semantic tokens**, enabling fast generative retrieval without calling the Teacher model at inference time.

---

## What We're Training For

### Core Objective

Train a model that maps:
- **Input**: Natural language user query (e.g., "low FODMAP lunch in Toronto, then a park for a walk after")
- **Output**: Top-k semantic token sequences (each 64 integers, separated by |)

```
Input:  "Find a low FODMAP lunch spot in Toronto with patio seating, then suggest a nearby park for a walk after"
Output: "127,43,198,12,255,0,89,34,201,76,145,233,8,190,56,112,44,201,78,0,167,34,89,245,12,56,189,223,145,0,78,199,34,167,89,12,245,201,56,0,223,145,78,34,189,12,0,167,89,201,245,56,223,145,34,78,0,189,167,12,89,56,201,245|89,201,45,12,78,156,234,0,91,167,43,89,201,56,112,78,34,189,0,145,78,201,43,12,167,89,34,201,78,56,0,189,145,78,12,201,89,43,167,0,78,201,56,189,34,12,78,167,201,89,145,0,56,189,78,201,43,12,167,34,89|..."
```

### Architecture

```
User Query → [Student Model] → 64 Semantic Tokens → [Jaccard Graph Lookup] → Venue Recommendations
```

### Why This Matters

| Metric | OPQ + Teacher | Student Model |
|--------|---------------|---------------|
| Latency | ~500ms (Teacher + graph) | ~20-150ms (model forward) |
| Cost | $0.002/query (API) | ~$0.0001/query (GPU) |
| Throughput | Rate-limited | Batched, unlimited |
| Cold start | Load matrix + codebooks | Model weights only |

### Success Criteria

1. **Token accuracy**: ≥80% exact match on validation set
2. **Jaccard similarity**: ≥0.85 between predicted and true tokens
3. **Retrieval recall@10**: Within 10% of Teacher-driven retrieval

---

## Model Recommendations

### Unsloth (Self-Hosted)

| Model | Parameters | VRAM | Latency | Best For |
|-------|-----------|------|---------|----------|
| `unsloth/Qwen2.5-7B-Instruct-bnb-4bit` | 7B | 6GB | ~80ms | **Baseline** - Fastest iteration |
| `unsloth/Qwen2.5-14B-Instruct-bnb-4bit` | 14B | 10GB | ~120ms | **Recommended** - Best quality/latency |
| `unsloth/Qwen2.5-32B-Instruct-bnb-4bit` | 32B | 20GB | ~200ms | **Max quality** - When latency allows |
| `unsloth/Llama-3.1-8B-Instruct-bnb-4bit` | 8B | 6GB | ~75ms | **Ecosystem** - GGUF/Ollama ease |

**Why Qwen 2.5**: Strong instruction following, excellent Chinese multilingual pretraining helps with structured output discipline, cost-effective knowledge coverage for geographic/dietary queries.

### Gemini API (Managed)

| Model | Context | Training Cost | Latency | Notes |
|-------|---------|---------------|---------|-------|
| `gemini-2.0-flash-001` | 1M tokens | ~$3/hr | ~150ms | **Primary choice** - Fast, cheap |
| `gemini-2.0-pro-001` | 2M tokens | ~$5/hr | ~250ms | Skip - overkill |

**Recommendation**: Use Gemini Flash for rapid prototyping, then migrate to Unsloth for production.

---

## Training Data Generation

### The New Approach

The key change: **natural language queries → tokens** (not embedding preview → tokens)

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│  Gold Venues    │────▶│  Teacher Model  │────▶│  NL Queries     │
│  + Embeddings   │     │  (Gemini/Claude)│     │  (synthetic)    │
└─────────────────┘     └─────────────────┘     └────────┬────────┘
                                                         │
                              ┌─────────────────────────┘
                              ▼
                    ┌─────────────────┐
                    │  OPQ Quantize   │
                    │  (venue emb→    │
                    │   tokens)       │
                    └────────┬────────┘
                             │
                             ▼
                    ┌─────────────────┐
                    │  Training JSONL │
                    │  (query→tokens) │
                    └─────────────────┘
```

### Query Generation Prompt (Teacher)

```python
QUERY_TEMPLATE = """Given this venue:
- Name: {venue_name}
- Type: {venue_type}
- Description: {description}
- Location: {city}, {neighborhood}

Generate 5 diverse natural language queries that would retrieve this venue:

1. Simple/naive query (e.g., "coffee near me")
2. Query with dietary restriction or specific need (e.g., "vegan options")
3. Query with temporal context (e.g., "lunch", "weekend", "open now")
4. Query with social context (e.g., "date night", "family friendly")
5. Complex/multi-part query (e.g., "lunch then activity")

Each query should be realistic, varied in phrasing, and steerable.
Output as a JSON array of strings."""
```

### JSONL Format Standard

```json
{
  "messages": [
    {
      "role": "system",
      "content": "You are a semantic tokenizer for venue retrieval. Given a user query, output top-k comma-separated token sequences (each 64 integers, 0-255 range) separated by | to retrieve matching venues."
    },
    {
      "role": "user",
      "content": "Find a low FODMAP lunch spot in Toronto with patio seating, then suggest a nearby park for a walk after"
    },
    {
      "role": "assistant",
      "content": "127,43,198,12,255,0,89,34,201,76,145,233,8,190,56,112,44,201,78,0,167,34,89,245,12,56,189,223,145,0,78,199,34,167,89,12,245,201,56,0,223,145,78,34,189,12,0,167,89,201,245,56,223,145,34,78,0,189,167,12,89,56,201,245|89,201,45,12,78,156,234,0,91,167,43,89,201,56,112,78,34,189,0,145,78,201,43,12,167,89,34,201,78,56,0,189,145,78,12,201,89,43,167,0,78,201,56,189,34,12,78,167,201,89,145,0,56,189,78,201,43,12,167,34,89|..."
    }
  ],
  "metadata": {
    "venue_id": "gers:123abc",
    "venue_type": "restaurant",
    "query_type": "complex_multi_part",
    "top_k": 10
  }
}
```

---

## Training Pipeline Stages

### Stage 1: Generate Training Data (with Teacher query synthesis + top-k retrieval)
```bash
# Generate natural language queries via Teacher, then OPQ quantize, then find top-k similar venues
PYTHONPATH=src python scripts/prepare_student_training_data.py \
  --gold-path gs://$BUCKET/gold/venues.parquet \
  --embeddings-path gs://$BUCKET/embeddings/venues.parquet \
  --opq-model-path gs://$BUCKET/models/optiona_default \
  --output-path gs://$BUCKET/training/student/ \
  --query-generation-method teacher \
  --teacher-model google/gemini-2.0-pro \
  --num-queries-per-venue 5 \
  --top-k 10 \
  --num-samples 10000

# Or with template-based query generation (cheaper)
PYTHONPATH=src python scripts/prepare_student_training_data.py \
  --gold-path gs://$BUCKET/gold/venues.parquet \
  --embeddings-path gs://$BUCKET/embeddings/venues.parquet \
  --opq-model-path gs://$BUCKET/models/optiona_default \
  --output-path gs://$BUCKET/training/student/ \
  --query-generation-method template \
  --top-k 10 \
  --num-samples 10000
```

### Stage 2: OPQ Training (if not already done)
```bash
PYTHONPATH=src python scripts/train_opq_gcp.py \
  --embeddings-path gs://$BUCKET/embeddings/venues.parquet \
  --output-dir gs://$BUCKET/models/optiona_default \
  --device cuda --subspaces 64 --centroids 256
```

### Stage 3: Validate Data
```bash
python scripts/validate_training_data.py /tmp/train.jsonl -v
```

### Stage 4: Unsloth Fine-tuning
```bash
PYTHONPATH=src python scripts/train_student_unsloth.py \
    --training-data data/training/student/train.jsonl \
    --validation-data data/training/student/validation.jsonl \
    --output-dir /tmp/rpg_student \
    --model unsloth/Qwen2.5-14B-Instruct-bnb-4bit \
    --max-steps 120
```

---

## Synthetic Data Quality Checks

### Red Flags to Watch For

| Issue | Detection | Fix |
|-------|-----------|-----|
| **Token collapse** | All tokens in a position are same value | Check OPQ k-means convergence |
| **Query-template similarity** | All queries identical per venue | Increase query diversity, use Teacher |
| **Out-of-range tokens** | Tokens >255 or <0 | Verify codebook bounds |
| **Length mismatch** | Not exactly 64 tokens | Assert in data generation |
| **Query drift** | Queries don't match venue semantics | Use better Teacher prompts |

### Validation Script

```python
#!/usr/bin/env python
"""Validate training data quality."""

import json
import sys
from pathlib import Path
from collections import defaultdict


def validate_training_data(jsonl_path: str, verbose: bool = True) -> bool:
    """Check data quality before training."""
    issues = []
    token_counts = [set() for _ in range(64)]
    query_lengths = []
    
    with open(jsonl_path) as f:
        for line_num, line in enumerate(f, 1):
            try:
                data = json.loads(line)
            except json.JSONDecodeError as e:
                issues.append(f"Line {line_num}: Invalid JSON - {e}")
                continue
            
            messages = data.get("messages", [])
            if len(messages) < 2:
                issues.append(f"Line {line_num}: Missing user/assistant messages")
                continue
            
            user_content = next((m["content"] for m in messages if m["role"] == "user"), "")
            assistant_content = next((m["content"] for m in messages if m["role"] == "assistant"), "")
            
            query_lengths.append(len(user_content.split()))
            
            # Parse tokens
            try:
                tokens = [int(t.strip()) for t in assistant_content.split(",")]
            except ValueError as e:
                issues.append(f"Line {line_num}: Non-integer token - {assistant_content[:50]}...")
                continue
            
            # Check length
            if len(tokens) != 64:
                issues.append(f"Line {line_num}: Wrong length {len(tokens)} (expected 64)")
                continue
            
            # Check range
            if any(t < 0 or t > 255 for t in tokens):
                issues.append(f"Line {line_num}: Out of range tokens (min={min(tokens)}, max={max(tokens)})")
                continue
            
            # Track token distribution per position
            for i, t in enumerate(tokens):
                token_counts[i].add(t)
    
    # Check for token collapse
    collapsed_positions = [i for i, s in enumerate(token_counts) if len(s) < 5]
    if collapsed_positions:
        issues.append(f"Token collapse at positions: {collapsed_positions[:5]}... (less than 5 unique values)")
    
    if verbose:
        print(f"=== Validation Results ===")
        print(f"Total samples: {len(query_lengths)}")
        print(f"Issues found: {len(issues)}")
        
        if issues:
            print("\nIssues:")
            for issue in issues[:10]:
                print(f"  - {issue}")
            if len(issues) > 10:
                print(f"  ... and {len(issues) - 10} more")
        
        # Query length distribution
        print(f"\nQuery length (words):")
        print(f"  Min: {min(query_lengths)}, Max: {max(query_lengths)}, Avg: {sum(query_lengths)/len(query_lengths):.1f}")
        
        # Token distribution summary
        unique_counts = [len(s) for s in token_counts]
        print(f"\nToken diversity per position:")
        print(f"  Min unique: {min(unique_counts)}, Max unique: {max(unique_counts)}, Avg: {sum(unique_counts)/64:.1f}")
    
    return len(issues) == 0


if __name__ == "__main__":
    import argparse
    p = argparse.ArgumentParser(description="Validate training data")
    p.add_argument("jsonl_path", help="Path to training data JSONL")
    p.add_argument("-v", "--verbose", action="store_true", help="Verbose output")
    args = p.parse_args()
    
    is_valid = validate_training_data(args.jsonl_path, args.verbose)
    sys.exit(0 if is_valid else 1)
```

---

## Recommended Directory Layout

```
gs://larry-recsys-opq/
├── embeddings/
│   └── venues.parquet              # Input: raw embeddings
├── models/
│   ├── optiona_default/            # OPQ output
│   │   ├── rotation_matrix.pt
│   │   └── codebooks.pt
│   └── student_unsloth/            # Local student model
│       ├── adapter_config.json
│       ├── adapter_model.safetensors
│       └── model-00001-of-00002.gguf
├── tokens/
│   └── semantic_ids.parquet        # Generated tokens
├── graph/
│   └── jaccard.graphml             # Similarity graph
└── training/
    ├── student/
    │   ├── train.jsonl             # 80% for training (query→tokens)
    │   └── validation.jsonl        # 20% for validation
    └── inspect/                    # Quality reports
        └── token_distribution.html
```

---

## GCP Training Checklist

### Before Starting VM
- [ ] Gold venues uploaded to `gs://$BUCKET/gold/`
- [ ] OPQ model trained and uploaded
- [ ] Training data validated with `validate_training_data()`
- [ ] Local test with `--test` flag passes

### During Training
- [ ] `nvidia-smi` shows GPU >80% utilization
- [ ] Loss decreasing (should drop from ~4.0 to <1.0 in 80 steps)
- [ ] No OOM errors (reduce batch size if needed)

### After Training
- [ ] Export GGUF and test with Ollama locally
- [ ] Run retrieval benchmark vs Teacher-driven approach
- [ ] Upload all artifacts to versioned GCS path

---

## Troubleshooting

| Issue | Solution |
|-------|----------|
| Loss not decreasing | Increase learning rate, check data format |
| Token collapse | Re-run OPQ with more iterations |
| Poor retrieval recall | Add more diverse training queries |
| OOM on T4/A10G | Reduce batch_size to 1, use gradient_checkpointing |
| Query format mismatch | Review query generation prompts |