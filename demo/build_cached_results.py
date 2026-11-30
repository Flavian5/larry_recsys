#!/usr/bin/env python3
"""Generate cached real API results for the demo's example queries."""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from env import ENV  # noqa: F401 - importing it loads sibling-repo dotenvs
from recsys import load_data, recommend  # noqa: E402

ROOT = Path(__file__).resolve().parent
CACHE_PATH = ROOT / "data" / "cached_results.json"


def main() -> int:
    deepseek_api_key = os.environ.get("DEEPSEEK_API_KEY", "").strip()
    openrouter_api_key = os.environ.get("OPENROUTER_API_KEY", "").strip()
    if not deepseek_api_key or not openrouter_api_key:
        print("Set DEEPSEEK_API_KEY and OPENROUTER_API_KEY to generate live cached examples.", file=sys.stderr)
        return 1
    _, users, _ = load_data()
    cache: dict[str, dict] = {}
    for user in users:
        for query in user["queries"]:
            print(f"[cache] {user['id']} :: {query}", flush=True)
            result = recommend(
                user_id=user["id"],
                query=query,
                deepseek_api_key=deepseek_api_key,
                openrouter_api_key=openrouter_api_key,
            )
            # Keep the cache focused on what the UI displays; the raw model
            # response is useful for debugging but makes the file much larger.
            result.get("arms", {}).get("llm", {}).pop("raw_response", None)
            cache[f"{user['id']}::{query}"] = result
    CACHE_PATH.write_text(json.dumps(cache, indent=2) + "\n", encoding="utf-8")
    print(f"wrote {CACHE_PATH} ({len(cache)} examples)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
