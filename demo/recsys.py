"""Small hybrid retrieval demo: BM25 + hashed text vectors + direct LLM IDs.

The point of this demo is deliberately narrow:
1. Ask an LLM to return item IDs directly from a catalog (no trained ranker).
2. Compare that with a BM25 arm and a dense-vector arm.
3. Rerank the union with Voyage AI's small reranker through OpenRouter.

The dataset is synthetic and lives in demo/data. No real user data is used.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import time
import urllib.error
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"

TOKEN_RE = re.compile(r"[a-z0-9]+")
SYNONYMS: dict[str, tuple[str, ...]] = {
    "quiet": ("calm", "hushed", "low-key"),
    "loud": ("noisy", "lively", "energetic"),
    "work": ("laptop", "study", "outlets", "wifi"),
    "study": ("quiet", "laptop", "outlets", "wifi"),
    "late": ("midnight", "night", "open-late"),
    "cheap": ("budget", "affordable", "inexpensive"),
    "vegetarian": ("vegan", "plant-based"),
    "stroller": ("pram", "family", "kids"),
    "bookstore": ("books", "bookshop", "reading"),
    "cocktail": ("drinks", "bar", "cocktails"),
    "park": ("green", "outside", "walk"),
    "jazz": ("music", "live-music"),
    "beer": ("taproom", "brewery", "local-beer"),
    "climbing": ("bouldering", "gym"),
    "bakery": ("croissant", "pastry", "bread"),
}


def load_json(name: str) -> Any:
    return json.loads((DATA_DIR / name).read_text(encoding="utf-8"))


def load_data() -> tuple[list[dict], list[dict], list[dict]]:
    return load_json("items.json"), load_json("users.json"), load_json("interactions.json")


def tokenize(text: str) -> list[str]:
    return TOKEN_RE.findall(text.lower().replace("-", " "))


def expand_tokens(tokens: list[str]) -> list[str]:
    expanded = list(tokens)
    for token in tokens:
        expanded.extend(SYNONYMS.get(token, ()))
    return expanded


def item_text(item: dict, *, include_description: bool = True) -> str:
    parts = [
        item.get("name", ""),
        item.get("category", ""),
        item.get("neighborhood", ""),
        " ".join(item.get("tags", [])),
    ]
    if include_description:
        parts.append(item.get("description", ""))
    return " ".join(part for part in parts if part)


class BM25Index:
    """A small, dependency-free BM25 implementation."""

    def __init__(self, items: list[dict], *, k1: float = 1.5, b: float = 0.75) -> None:
        self.items = items
        self.k1 = k1
        self.b = b
        self.documents = [tokenize(item_text(item)) for item in items]
        self.doc_lengths = [len(doc) for doc in self.documents]
        self.avg_length = sum(self.doc_lengths) / max(len(self.doc_lengths), 1)
        self.doc_freqs = Counter()
        for doc in self.documents:
            self.doc_freqs.update(set(doc))
        self.n_docs = len(items)

    def search(self, query: str, top_k: int = 10) -> list[tuple[str, float]]:
        query_tokens = expand_tokens(tokenize(query))
        scores: list[tuple[str, float]] = []
        for item, doc, doc_len in zip(self.items, self.documents, self.doc_lengths):
            counts = Counter(doc)
            score = 0.0
            for token in query_tokens:
                freq = counts.get(token, 0)
                if not freq:
                    continue
                df = self.doc_freqs.get(token, 0)
                idf = math.log(1 + (self.n_docs - df + 0.5) / (df + 0.5))
                denom = freq + self.k1 * (1 - self.b + self.b * doc_len / max(self.avg_length, 1e-9))
                score += idf * (freq * (self.k1 + 1)) / denom
            if score > 0:
                scores.append((item["id"], round(score, 4)))
        scores.sort(key=lambda pair: (-pair[1], pair[0]))
        return scores[:top_k]


class HashEmbedder:
    """Deterministic hashed text embedding.

    This is intentionally local and dependency-free. It is a stand-in for a
    proper embedding model at demo scale; the retrieval interface is the same
    if you swap in a real encoder later.
    """

    def __init__(self, dimension: int = 384) -> None:
        self.dimension = dimension

    def embed(self, text: str) -> list[float]:
        tokens = expand_tokens(tokenize(text))
        vector = [0.0] * self.dimension
        features: list[tuple[str, float]] = [(token, 1.0) for token in tokens]
        features += [(" ".join(tokens[i : i + 2]), 0.5) for i in range(len(tokens) - 1)]
        for feature, weight in features:
            digest = hashlib.blake2b(feature.encode("utf-8"), digest_size=8).digest()
            raw = int.from_bytes(digest, "big")
            index = raw % self.dimension
            sign = 1.0 if (raw >> 8) & 1 else -1.0
            vector[index] += sign * weight
        norm = math.sqrt(sum(value * value for value in vector)) or 1.0
        return [value / norm for value in vector]


class DenseIndex:
    """Exact cosine search over the small demo catalog.

    At this size exact search is simpler and more accurate than an ANN index.
    The interface is the one you would back with HNSW/FAISS at catalog scale.
    """

    def __init__(self, items: list[dict], embedder: HashEmbedder | None = None) -> None:
        self.items = items
        self.embedder = embedder or HashEmbedder()
        self.vectors = [self.embedder.embed(item_text(item)) for item in items]

    def search(self, query: str, top_k: int = 10) -> list[tuple[str, float]]:
        query_vector = self.embedder.embed(query)
        scores = []
        for item, vector in zip(self.items, self.vectors):
            score = sum(a * b for a, b in zip(query_vector, vector))
            scores.append((item["id"], round(score, 4)))
        scores.sort(key=lambda pair: (-pair[1], pair[0]))
        return scores[:top_k]


def _history_summary(user: dict, item_by_id: dict[str, dict]) -> str:
    history = [item_by_id[item_id] for item_id in user.get("history", []) if item_id in item_by_id]
    if not history:
        return "No saved places yet."
    return "; ".join(f"{item['name']} ({item['category']}, {item['neighborhood']})" for item in history)


CATEGORY_TERMS: dict[str, tuple[str, ...]] = {
    "Coffee": ("coffee", "cafe", "espresso"),
    "Ramen": ("ramen", "noodle"),
    "Bakery": ("bakery", "croissant", "pastry", "bread"),
    "Bookstore": ("bookstore", "bookshop", "books"),
    "Bar": ("bar", "cocktail", "wine", "beer", "drinks"),
    "Park": ("park", "bench", "playground", "walk"),
    "Music": ("jazz", "music", "show", "concert"),
    "Active": ("climbing", "bouldering", "gym", "yoga", "run", "bike"),
    "Market": ("market",),
    "Restaurant": ("restaurant", "dinner"),
    "Record store": ("record", "vinyl"),
}

NEARBY = {
    "Kensington": {"Kensington", "Queen West", "Little Italy"},
    "Queen West": {"Queen West", "Kensington", "Little Italy"},
    "Annex": {"Annex", "Yorkville", "Bloorcourt"},
    "Little Italy": {"Little Italy", "Kensington", "Queen West"},
    "Leslieville": {"Leslieville", "Riverside"},
    "Riverside": {"Riverside", "Leslieville"},
    "Distillery District": {"Distillery District", "Old Town"},
    "Old Town": {"Old Town", "Distillery District", "Harbourfront"},
    "Harbourfront": {"Harbourfront", "Old Town"},
    "Yorkville": {"Yorkville", "Annex"},
    "Junction": {"Junction"},
    "Corktown": {"Corktown", "Old Town"},
    "Riverdale": {"Riverdale"},
    "Christie": {"Christie", "Annex"},
    "Bloorcourt": {"Bloorcourt", "Annex"},
}


def parse_constraints(query: str, items: list[dict]) -> dict:
    """Pull explicit hard constraints out of a natural-language query."""
    q = query.lower()
    categories = {
        category
        for category, terms in CATEGORY_TERMS.items()
        if any(term in q for term in terms)
    }
    known_neighborhoods = {item["neighborhood"] for item in items}
    neighborhoods = {hood for hood in known_neighborhoods if hood.lower() in q}
    if "campus" in q:
        neighborhoods.add("Annex")
    if any(term in q for term in ("near", "around", "close to", "next to")):
        expanded = set()
        for hood in neighborhoods:
            expanded.update(NEARBY.get(hood, {hood}))
        neighborhoods = expanded
    quiet = any(
        phrase in q
        for phrase in ("quiet", "calm", "not too loud", "not loud", "won't be too loud", "isn't too loud")
    )
    loud = "loud" in q and not quiet
    return {
        "categories": sorted(categories),
        "neighborhoods": sorted(neighborhoods),
        "quiet": quiet,
        "loud": loud,
        "late": any(term in q for term in ("late", "midnight", "open late", "late-night")),
        "early": any(term in q for term in ("early", "morning", "breakfast")),
        "stroller": "stroller" in q or "pram" in q,
        "vegetarian": "vegetarian" in q or "vegan" in q,
        "cheap": any(term in q for term in ("cheap", "budget", "affordable", "under $")),
    }


def item_matches(item: dict, constraints: dict) -> bool:
    if constraints.get("categories") and item["category"] not in constraints["categories"]:
        return False
    if constraints.get("neighborhoods") and item["neighborhood"] not in constraints["neighborhoods"]:
        return False
    if constraints.get("quiet") and item.get("noise") in {"loud", "lively"}:
        return False
    if constraints.get("loud") and item.get("noise") not in {"loud", "lively"}:
        return False
    if constraints.get("late") and not item.get("late"):
        return False
    if constraints.get("early") and "early" not in item.get("tags", []):
        return False
    if constraints.get("stroller") and not item.get("stroller_friendly"):
        return False
    if constraints.get("vegetarian") and not any(
        tag in {"vegetarian", "vegetarian-option", "vegan"} for tag in item.get("tags", [])
    ):
        return False
    if constraints.get("cheap") and item.get("price") != "$":
        return False
    return True



def _catalog_for_prompt(items: list[dict]) -> str:
    rows = []
    for item in items:
        rows.append(
            " | ".join(
                [
                    item["id"],
                    item["name"],
                    item["category"],
                    item["neighborhood"],
                    f"price={item.get('price', '')}",
                    f"noise={item.get('noise', '')}",
                    f"late={item.get('late', False)}",
                    f"stroller={item.get('stroller_friendly', False)}",
                    ",".join(item.get("tags", [])),
                    item["description"],
                ]
            )
        )
    return "\n".join(rows)


def _deepseek_request(path: str, payload: dict, api_key: str, timeout: int = 90) -> dict:
    base_url = os.environ.get("DEEPSEEK_BASE_URL", "https://api.deepseek.com/v1").rstrip("/")
    body = json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        f"{base_url}{path}",
        data=body,
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"DeepSeek {exc.code}: {detail[:800]}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"DeepSeek request failed: {exc.reason}") from exc


def _openrouter_request(path: str, payload: dict, api_key: str, timeout: int = 60) -> dict:
    body = json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        f"{os.environ.get('OPENROUTER_BASE_URL', 'https://openrouter.ai/api/v1').rstrip('/')}{path}",
        data=body,
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
            "HTTP-Referer": os.environ.get("OPENROUTER_HTTP_REFERER", "http://localhost:8000"),
            "X-Title": os.environ.get("OPENROUTER_X_TITLE", "hybrid-recsys-demo"),
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"OpenRouter {exc.code}: {detail[:800]}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"OpenRouter request failed: {exc.reason}") from exc


def _parse_json_content(content: str) -> dict:
    content = content.strip()
    if content.startswith("```"):
        content = re.sub(r"^```(?:json)?\s*", "", content)
        content = re.sub(r"\s*```$", "", content)
    try:
        parsed = json.loads(content)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"LLM did not return valid JSON: {content[:500]}") from exc
    if not isinstance(parsed, dict):
        raise RuntimeError(f"LLM returned {type(parsed).__name__}, expected an object")
    return parsed


def llm_model_label(model: str | None = None) -> str:
    """Human-facing name for the direct API model alias."""
    label = os.environ.get("RECSYS_LLM_LABEL", "").strip()
    if label:
        return label
    model = model or os.environ.get("DEEPSEEK_MODEL", "deepseek-flash")
    if model == "deepseek-flash":
        return "deepseek-v4.1-flash"
    return model


def direct_llm_ids(
    *,
    user: dict,
    query: str,
    items: list[dict],
    item_by_id: dict[str, dict],
    deepseek_api_key: str,
    model: str | None = None,
) -> dict:
    """Ask DeepSeek directly to return item IDs from the catalog."""
    model = model or os.environ.get("DEEPSEEK_MODEL", "deepseek-flash")
    system = (
        "You are a recommender. Select the best places from the supplied catalog. "
        "Return JSON only, with this exact shape: "
        '{"ids": ["item_...", ...], "why": "one short sentence"}. '
        "Use only IDs that appear in the catalog. Do not invent IDs. "
        "Pick at most 8. Prefer a small, coherent set over a long list. "
        "Treat explicit constraints in the request as hard filters: if the user says "
        "quiet, do not choose a loud place; if they say late, only choose a place with "
        "late=true; if they say stroller, only choose stroller=true; if they ask for "
        "vegetarian, only choose a place that supports it. Check every selected item "
        "against the request before answering. If the request names a category (ramen, "
        "cafe, bar, bakery, bookstore, park, music, restaurant), return only items in "
        "that category or a directly equivalent one. If the request names a neighborhood, "
        "prefer items in that neighborhood; do not silently substitute a different one. "
        "The 'why' sentence may only use facts present in the selected item descriptions; "
        "do not invent amenities, hours, or attributes."
    )
    prompt = "\n".join(
        [
            f"USER PROFILE:\n{user['description']}",
            f"HOME: {user.get('home', '')}",
            f"RECENT HISTORY:\n{_history_summary(user, item_by_id)}",
            f"REQUEST:\n{query}",
            "CATALOG (id | name | category | neighborhood | tags | description):",
            _catalog_for_prompt(items),
        ]
    )
    started = time.perf_counter()
    response = _deepseek_request(
        "/chat/completions",
        {
            "model": model,
            "temperature": 0,
            "response_format": {"type": "json_object"},
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": prompt},
            ],
        },
        deepseek_api_key,
    )
    latency_ms = round((time.perf_counter() - started) * 1000)
    content = response["choices"][0]["message"]["content"]
    parsed = _parse_json_content(content)
    raw_ids = parsed.get("ids", [])
    if not isinstance(raw_ids, list):
        raise RuntimeError("LLM JSON field 'ids' is not a list")
    ids = []
    invalid = []
    for value in raw_ids:
        item_id = str(value)
        if item_id in item_by_id:
            if item_id not in ids:
                ids.append(item_id)
        else:
            invalid.append(item_id)
    return {
        "model": model,
        "model_label": llm_model_label(model),
        "provider": "deepseek-direct",
        "ids": ids,
        "items": [item_by_id[item_id] for item_id in ids],
        "why": str(parsed.get("why", "")),
        "invalid_ids": invalid,
        "latency_ms": latency_ms,
        "raw_response": content,
    }


def voyage_rerank(
    *,
    query: str,
    documents: list[str],
    api_key: str,
    model: str | None = None,
    top_n: int = 10,
) -> dict:
    """Rerank documents with Voyage AI's small reranker through OpenRouter."""
    model = model or os.environ.get("RECSYS_RERANK_MODEL", "mongodb/rerank-3-lite")
    started = time.perf_counter()
    response = _openrouter_request(
        "/rerank",
        {"model": model, "query": query, "documents": documents, "top_n": top_n},
        api_key,
    )
    latency_ms = round((time.perf_counter() - started) * 1000)
    return {"model": model, "response": response, "latency_ms": latency_ms}


def _rrf(arms: dict[str, list[tuple[str, float]]], k: int = 60) -> list[tuple[str, float]]:
    scores: dict[str, float] = {}
    for results in arms.values():
        for rank, (item_id, _) in enumerate(results, start=1):
            scores[item_id] = scores.get(item_id, 0.0) + 1.0 / (k + rank)
    return sorted(scores.items(), key=lambda pair: (-pair[1], pair[0]))


def recommend(
    *,
    user_id: str,
    query: str,
    deepseek_api_key: str | None = None,
    openrouter_api_key: str | None = None,
    top_k: int = 8,
    use_llm: bool = True,
    use_rerank: bool = True,
) -> dict:
    items, users, interactions = load_data()
    item_by_id = {item["id"]: item for item in items}
    user = next((u for u in users if u["id"] == user_id), None)
    if user is None:
        raise ValueError(f"Unknown user_id: {user_id}")
    if not query.strip():
        raise ValueError("query must not be empty")

    constraints = parse_constraints(query, items)
    retrieval_items = [item for item in items if item_matches(item, constraints)]
    constraint_fallback = False
    if not retrieval_items:
        retrieval_items = items
        constraint_fallback = True

    bm25 = BM25Index(retrieval_items)
    dense = DenseIndex(retrieval_items)
    started = time.perf_counter()

    with ThreadPoolExecutor(max_workers=3) as pool:
        bm25_future = pool.submit(bm25.search, query, max(top_k * 3, 12))
        dense_future = pool.submit(dense.search, query, max(top_k * 3, 12))
        llm_future = (
            pool.submit(
                direct_llm_ids,
                user=user,
                query=query,
                items=items,
                item_by_id=item_by_id,
                deepseek_api_key=deepseek_api_key,
                model=None,
            )
            if use_llm and deepseek_api_key
            else None
        )
        bm25_results = bm25_future.result()
        dense_results = dense_future.result()
        llm_result = llm_future.result() if llm_future else None

    warnings = []
    if use_llm and not deepseek_api_key:
        warnings.append("DEEPSEEK_API_KEY is not set; direct LLM IDs are disabled.")
    if use_rerank and not openrouter_api_key:
        warnings.append("OPENROUTER_API_KEY is not set; Voyage reranking is disabled.")
    if constraint_fallback:
        warnings.append(
            "No item satisfied every hard constraint; the retrieval arms fell back to the full catalog."
        )

    if llm_result is None:
        llm_result = {
            "model": os.environ.get("DEEPSEEK_MODEL", "deepseek-flash"),
            "model_label": llm_model_label(),
            "provider": "deepseek-direct",
            "ids": [],
            "items": [],
            "why": "",
            "invalid_ids": [],
            "latency_ms": 0,
            "raw_response": "",
        }
    if llm_result["invalid_ids"]:
        warnings.append(f"LLM returned unknown IDs: {', '.join(llm_result['invalid_ids'])}")

    sources: dict[str, set[str]] = {}
    for source, results in (("bm25", bm25_results), ("dense", dense_results)):
        for item_id, _ in results:
            sources.setdefault(item_id, set()).add(source)
    for item_id in llm_result["ids"]:
        sources.setdefault(item_id, set()).add("llm")

    # Candidate order before the API reranker. This is also the fallback when
    # the reranker is unavailable.
    fallback_order = _rrf(
        {"bm25": bm25_results, "dense": dense_results, "llm": [(i, 0.0) for i in llm_result["ids"]]}
    )
    candidate_ids = [item_id for item_id, _ in fallback_order][: max(top_k * 4, 20)]

    reranked = []
    rerank_error = None
    rerank_latency = 0
    if use_rerank and openrouter_api_key and candidate_ids:
        documents = [
            f"{item_by_id[item_id]['name']} | {item_by_id[item_id]['category']} | "
            f"{item_by_id[item_id]['neighborhood']} | {item_by_id[item_id]['description']}"
            for item_id in candidate_ids
        ]
        rerank_query = (
            f"{query}\nUser profile: {user['description']}\n"
            f"Recent history: {_history_summary(user, item_by_id)}"
        )
        try:
            reranked_response = voyage_rerank(
                query=rerank_query,
                documents=documents,
                api_key=openrouter_api_key,
                top_n=min(top_k, len(documents)),
            )
            rerank_latency = reranked_response["latency_ms"]
            results = reranked_response["response"].get("results", [])
            for result in results:
                index = result.get("index")
                if not isinstance(index, int) or index < 0 or index >= len(candidate_ids):
                    continue
                item_id = candidate_ids[index]
                reranked.append(
                    {
                        "item": item_by_id[item_id],
                        "score": result.get("relevance_score"),
                        "sources": sorted(sources.get(item_id, set())),
                    }
                )
        except Exception as exc:  # noqa: BLE001 - surface the provider error in the UI
            rerank_error = str(exc)
            warnings.append(f"Voyage rerank failed; showing candidate order instead: {exc}")
    if not reranked:
        reranked = [
            {
                "item": item_by_id[item_id],
                "score": score,
                "sources": sorted(sources.get(item_id, set())),
            }
            for item_id, score in fallback_order[:top_k]
        ]

    elapsed_ms = round((time.perf_counter() - started) * 1000)
    return {
        "user": user,
        "query": query,
        "items_count": len(items),
        "interactions_count": len(interactions),
        "constraints": constraints,
        "retrieval_pool": len(retrieval_items),
        "constraint_fallback": constraint_fallback,
        "models": {
            "llm": llm_model_label(),
            "llm_id": os.environ.get("DEEPSEEK_MODEL", "deepseek-flash"),
            "llm_provider": "deepseek-direct",
            "reranker": os.environ.get("RECSYS_RERANK_MODEL", "mongodb/rerank-3-lite"),
            "reranker_provider": "openrouter",
        },
        "arms": {
            "bm25": [{"item": item_by_id[i], "score": s} for i, s in bm25_results],
            "dense": [{"item": item_by_id[i], "score": s} for i, s in dense_results],
            "llm": llm_result,
        },
        "reranked": reranked[:top_k],
        "rerank_error": rerank_error,
        "warnings": warnings,
        "timings_ms": {"total": elapsed_ms, "rerank": rerank_latency},
    }
