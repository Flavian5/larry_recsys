## Larry Recsys – Semantic ID Prototype

This repo contains the original semantic-ID research prototype plus a self-contained **hybrid retrieval demo** in [`demo/`](demo/). The demo asks DeepSeek V4.1 Flash for item IDs directly, runs BM25 and dense-vector arms alongside it, and reranks the union with Voyage AI's small reranker through OpenRouter.

![The hybrid RecSys demo showing a user request, three candidate arms, and a reranked result list](docs/screenshots/hybrid-recsys-demo.png)

*The demo after asking for a quiet Kensington cafe. The top list is the Voyage-reranked union; the three cards below show what each source actually contributed.*

## Hybrid RecSys demo

```bash
cd demo
python3 server.py
# http://127.0.0.1:8000
```

The demo loads `DEEPSEEK_API_KEY` and `OPENROUTER_API_KEY` from the local sibling-repo dotenv files; it falls back to committed cached examples when they are absent.

### What you're looking at

- The **left rail** is a synthetic user profile and their saved-place history.
- The **query box** is the only input. Hard constraints such as “quiet”, “near Kensington”, or “stroller-friendly” are shown as chips under it.
- **Top recommendations** are ordered by the Voyage reranker. The small source badges show whether BM25, dense retrieval, the LLM, or several of them surfaced that place.
- The **three cards** below show each candidate path independently: DeepSeek returning IDs directly, BM25, and dense embeddings.

The point is not that the demo knows everything about Toronto. It is that you can see the different retrieval paths and the final ordering in one place.

### What happens when you press Recommend

1. The server parses hard constraints from the query and narrows the retrieval pool.
2. **DeepSeek** reads the full catalog plus the user profile and returns item IDs directly. There is no candidate list in that prompt.
3. **BM25** scores the pool lexically; the **dense arm** scores hashed text embeddings with cosine similarity.
4. The candidate sets are fused, then the **Voyage reranker** orders the union.
5. The UI renders the final list and keeps the three source arms visible, so a result can be traced back to the path that found it.

The demo uses a fully synthetic Toronto places dataset (6 users, 47 items, 25 interactions, 18 example queries). It includes:

- **Direct LLM IDs** — DeepSeek V4.1 Flash sees the catalog and returns item IDs without a candidate list.
- **BM25** — a basic lexical arm.
- **Dense vectors** — a deterministic hashed embedding arm (exact cosine at demo scale).
- **Voyage rerank** — `mongodb/rerank-3-lite` over the union of all three candidate sets.

No collaborative-filtering or popularity baselines are included; this demo is specifically about the direct-ID LLM path and the two retrieval arms around it. See [`demo/README.md`](demo/README.md) for the dataset schema, API, cached-example mode, and limits.

---

## Using the repo (Makefile)

From the repo root, run `make` or `make help` to see targets and defaults.

### Quick start

```bash
make test                    # run all tests
make pull-osm                # fetch OSM (Overpass) + extract → data/raw/osm/temp/osm_pois (bbox from .env RPG_BBOX)
make pull-overture           # sample Overture only (S3 → data/raw/overture/temp)
make build-silver            # conflate raw → silver only (requires overture_sample + osm_pois)
make build-gold              # silver → gold only (requires silver to exist)
make pull-data               # full pipeline (runs pull-osm if needed, then Overture + OSM → silver → gold)
```

### Make commands

| Command | Description |
|--------|--------------|
| `make` / `make help` | Show targets and default params |
| **Tests** | |
| `make test` | Run all test groups |
| `make test-config` | Config tests only |
| `make test-data` | Data tests (conflation, overture, osm ingest) |
| `make test-pipelines` | Pipeline/DAG and local-runner tests |
| `make test-io` | I/O (GCS) tests |
| `make test-scripts` | Script / placeholder tests |
| **Data (separate steps)** | |
| `make pull-overture` | Sample Overture Places only → `data/raw/overture/temp/overture_sample.parquet` |
| `make pull-osm` | Fetch OSM (Overpass) + extract → `data/raw/osm/temp/osm_pois.parquet` (bbox from `RPG_BBOX` in `.env`) |
| `make build-silver` | Conflate raw (overture_sample + osm_pois) → `data/silver/venues.*` only |
| `make build-gold` | Build gold from silver → `data/gold/venues.*` only |
| **Data (full pipeline)** | |
| `make pull-data` | Run pull-osm (if `OSM_SOURCE` unset), then Overture + OSM extract → silver → gold |
| `make pull-data DATE=2024-03-01 SAMPLE_SIZE=5000` | Override Overture release date and row limit |
| `make pull-data DATA_DIR=./my_data OSM_SOURCE=/path/to/osm.parquet` | Custom data dir and OSM source |
| **Airflow** | |
| `make airflow-trigger` | Trigger DAG `rpg_data_foundation` (uses same DATE / SAMPLE_SIZE) |
| `make airflow-unpause` | Unpause the DAG |
| `make airflow-list-dags` | List DAGs |
| `make pull-and-trigger` | Run `pull-data` then `airflow-trigger` |

**Defaults:** `DATE=2026-01-21`, `SAMPLE_SIZE=10000`, `DATA_DIR=.`. Set `RPG_BBOX` in `.env` (south,west,north,east) for both Overture sample and OSM fetch; see `.env.example`. Override with `make pull-overture DATE=2024-03-01`, etc. For `pull-data`, if `OSM_SOURCE` is not set, the Makefile runs `pull-osm` first (fetch + extract), then the full pipeline. To use your own OSM file, set `OSM_SOURCE=/path/to/file.parquet`.

**Conflation and sample size:** Silver has **one row per Overture place** (OSM POIs are attached only when they fall within the match radius of an Overture centroid). If `SAMPLE_SIZE` is too small, you get fewer silver rows and many OSM POIs never get merged. Use a large enough `SAMPLE_SIZE` for your bbox so that Overture coverage is sufficient to merge the OSM data you care about.

For Airflow/Composer, set `RPG_OVERTURE_RELEASE_DATE` and `RPG_OVERTURE_SAMPLE_LIMIT` in the worker environment so the DAG uses the same date and sample size. Use `make pull-and-trigger DATE=... SAMPLE_SIZE=...` to pull and trigger with the same params.

---

## Configuration

Configuration is driven by environment variables. Copy `.env.example` to `.env`, set values, and load it before running the DAG or tests.

| Purpose | Env vars |
|--------|----------|
| **Environment** | `RPG_ENV` = `local` \| `composer-dev` \| `composer-prod` |
| **GCP / GCS** | `RPG_GCP_PROJECT`, `RPG_GCS_BUCKET_RAW`, `RPG_GCS_BUCKET_SILVER`, `RPG_GCS_BUCKET_GOLD` |
| **Dataset sources** | `RPG_OVERTURE_PLACES_BASE_URL`, `RPG_OVERTURE_PLACES_URI`, `RPG_OVERTURE_RELEASE_DATE`, `RPG_OSM_EXTRACT_URI` (empty = use default local paths), `RPG_OVERPASS_URL` (Overpass API; optional) |
| **Shared bbox** | `RPG_BBOX` = south,west,north,east — used for both Overture sample and OSM fetch (e.g. `37.2,-122.52,37.82,-122.35`) |
| **Local output** | `RPG_LOCAL_OUTPUT_FORMAT` = `parquet` \| `text` (use `text` for silver as JSONL and gold as `.txt`) |
| **Raw temp cleanup** | `RPG_CLEANUP_RAW_TEMP` = `true` (default) deletes raw temp dirs after the pipeline; set to `false` to keep them. |
| **NA tiled DAG** | `RPG_OVERTURE_RELEASE_DATE`, `RPG_OSM_EXTRACT_URI` (GCS URI for North America OSM extract), optional `RPG_NA_TILE_LIMIT` to run only N tiles. |

See `.env.example` for all variables and comments.

---

## Layout

- `src/config/data_foundation.py`: Environment-aware configuration (local vs GCP, dataset URIs, output format).
- `src/data/overture_ingest.py`: Overture sampling (DuckDB); URL from base + release date.
- `src/data/osm_ingest.py`: OSM POI extraction.
- `src/data/conflation.py`: Standardization, H3-based spatial conflation, and Gold formatting.
- `src/data/na_tiles.py`: North America H3 tile list (res 3) and tile-to-bbox helper for the tiled DAG.
- `src/data/tiled_conflation.py`: Per-tile conflation (Overture bbox + OSM bbox filter then conflate).
- `src/pipelines/airflow/dags/rpg_data_foundation_dag.py`: Local/single-bbox DAG (no upload to GCS; cleanup runs).
- `src/pipelines/airflow/dags/rpg_data_foundation_na_dag.py`: Composer-only tiled DAG for North America (one task per H3 tile, then merge and gold).
- `src/pipelines/run_local.py`: Local pipeline runner (invoked by Makefile with `--only` for single-task runs).
- `src/io/gcs.py`: GCS I/O wrapper (upload, download) used by the pipeline and tiled DAG.
- `tests/`: Pytest suite.

---

## OSM (pull-osm)

The pipeline expects OSM POIs at `data/raw/osm/temp/osm_pois.parquet` unless you set `OSM_SOURCE` or `RPG_OSM_EXTRACT_URI`. Use **`make pull-osm`** to fetch from Overpass (bbox from `RPG_BBOX` in `.env`) and extract in one step:

```bash
make pull-osm                                    # bbox from RPG_BBOX in .env
RPG_BBOX=37.2,-122.52,37.82,-122.35 make pull-osm  # override bbox for this run
make pull-osm DATA_DIR=./my_data                 # write under my_data/data/raw/osm/
```

To run only the OSM steps via the pipeline (same config as `make pull-osm`):  
`PYTHONPATH=src python -m pipelines.run_local --date 2026-01-21 --data-dir . --only fetch_osm,osm_extract`

Fetch uses [Overpass API](https://wiki.openstreetmap.org/wiki/Overpass_API) and writes Parquet with `osm_id`, `lat`, `lon`, `amenity`, `cuisine`, `dog_friendly`. For larger regions or full Geofabrik extracts, use a `.osm.pbf` and convert to Parquet (e.g. with [osmium](https://osmcode.org/osmium-tool/) or pyosmium), then point the pipeline at that file via `OSM_SOURCE`.

---

## North America tiled pipeline (Composer)

The **`rpg_data_foundation_na`** DAG runs conflation for North America by splitting the continent into H3 tiles (res 3), running one conflation task per tile, then merging tile silvers and building gold. Use this DAG on Composer for continental-scale runs; for local or single-bbox runs use **`rpg_data_foundation`** instead.

**OSM source:** The tiled DAG expects a North America OSM extract available at a **GCS URI** (e.g. `gs://your-bucket/osm/na_extract.parquet`). Each task downloads and bbox-filters that extract for its tile. Set `RPG_OSM_EXTRACT_URI` in the Composer environment. For very large NA extracts, consider pre-partitioning OSM by H3 tile and storing one Parquet per tile on GCS so each task reads only its tile.

**Required env (Composer):** `RPG_OVERTURE_RELEASE_DATE`, `RPG_OSM_EXTRACT_URI`, and GCS bucket vars (`RPG_GCS_BUCKET_SILVER`, `RPG_GCS_BUCKET_GOLD`). Optional `RPG_NA_TILE_LIMIT=N` limits the run to the first N tiles (for testing).

**Triggering from local CLI:** See the plan or use:

```bash
gcloud composer environments run COMPOSER_ENV --location LOCATION dags trigger -- rpg_data_foundation_na
```

**Scaling beyond Composer:** When tile count or per-tile size outgrows Composer workers, the next step is **Apache Sedona on Dataproc**: a Composer task can trigger a Dataproc job that runs Spark + Sedona, reads Overture and OSM from GCS/S3, uses Sedona’s spatial partitioning and H3 functions, and writes silver/gold back to GCS. This plan does not implement that; it is the documented scaling path.

---

## Development

Install dependencies (from `pyproject.toml`) for local editing and optional CLI usage:

```bash
pip install -e .
```

Prefer **Makefile targets** for day-to-day use. For runs without Make (e.g. custom `run_local` options), use `PYTHONPATH=src` and the same env vars; you can pass `--only overture_sample` or `--only osm_extract` to run a single pipeline task.

---

## GCP Training Pipeline (OPQ + Student Model)

For GPU-accelerated training on GCP, see [docs/Student_Model_Training_Guide.md](docs/Student_Model_Training_Guide.md).

### Quick Start

```bash
# 1. Generate training data (auto-generates embeddings via OpenRouter)
PYTHONPATH=src python scripts/prepare_student_training_data.py \
  --gold-path gs://your-bucket/gold/venues.parquet \
  --output-path gs://your-bucket/training/student/ \
  --embedding-model openai/text-embedding-3-small \
  --num-samples 10000

# Or with existing embeddings
PYTHONPATH=src python scripts/prepare_student_training_data.py \
  --gold-path gs://your-bucket/gold/venues.parquet \
  --embeddings-path gs://your-bucket/embeddings/venues.parquet \
  --opq-model-path gs://your-bucket/models/optiona_default \
  --output-path gs://your-bucket/training/student/ \
  --num-samples 5000

# 2. Validate training data
python scripts/validate_training_data.py gs://your-bucket/training/student/train.jsonl -v

# 3. Fine-tune with Unsloth (4-bit, T4-compatible)
pip install unsloth "trl<0.9.0" datasets
PYTHONPATH=src python scripts/train_student_unsloth.py \
  --training-data /tmp/train.jsonl \
  --validation-data /tmp/validation.jsonl \
  --output-dir /tmp/rpg_student
```

### Scripts

| Script | Purpose |
|--------|---------|
| `scripts/train_opq_gcp.py` | Train OPQ rotation matrix + codebooks on GPU |
| `scripts/prepare_student_training_data.py` | Generate (embedding → tokens) training pairs |
| `scripts/validate_training_data.py` | Validate data quality before training |
| `scripts/train_student_unsloth.py` | Fine-tune student model with Unsloth (LoRA + GGUF export) |
| `docs/Student_Model_Training_Guide.md` | Full documentation |

### Outputs

- **OPQ model**: `rotation_matrix.pt` + `codebooks.pt`
- **Student model (LoRA)**: Adapter weights for merge with base model
- **Student model (GGUF)**: Quantized model for Ollama serving
