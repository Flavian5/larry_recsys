#!/usr/bin/env python3
"""Serve the hybrid retrieval demo and its JSON API using only the standard library."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

from recsys import llm_model_label, load_data, recommend
from env import ENV

ROOT = Path(__file__).resolve().parent
STATIC = ROOT / "static"
CACHE_PATH = ROOT / "data" / "cached_results.json"
MAX_BODY = 1_000_000


def load_cache() -> dict[str, dict]:
    if not CACHE_PATH.exists():
        return {}
    try:
        data = json.loads(CACHE_PATH.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return {}
    return data if isinstance(data, dict) else {}


def cache_key(user_id: str, query: str) -> str:
    return f"{user_id}::{query.strip()}"


def bootstrap_payload() -> dict:
    items, users, interactions = load_data()
    return {
        "items": items,
        "users": users,
        "interactions": interactions,
        "counts": {"items": len(items), "users": len(users), "interactions": len(interactions)},
        "has_keys": {
            "llm": bool(os.environ.get("DEEPSEEK_API_KEY", "").strip()),
            "rerank": bool(os.environ.get("OPENROUTER_API_KEY", "").strip()),
        },
        "models": {
            "llm": llm_model_label(),
            "llm_id": os.environ.get("DEEPSEEK_MODEL", "deepseek-flash"),
            "llm_provider": "deepseek-direct",
            "reranker": os.environ.get("RECSYS_RERANK_MODEL", "mongodb/rerank-3-lite"),
            "reranker_provider": "openrouter",
        },
    }


class Handler(BaseHTTPRequestHandler):
    server_version = "HybridRecsysDemo/1.0"

    def _send_json(self, payload: dict, status: int = HTTPStatus.OK) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_file(self, path: Path) -> None:
        if not path.is_file():
            self.send_error(HTTPStatus.NOT_FOUND)
            return
        body = path.read_bytes()
        content_type = {
            ".html": "text/html; charset=utf-8",
            ".css": "text/css; charset=utf-8",
            ".js": "application/javascript; charset=utf-8",
            ".svg": "image/svg+xml",
            ".json": "application/json; charset=utf-8",
        }.get(path.suffix, "application/octet-stream")
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802 - http.server API
        path = urlparse(self.path).path
        if path in {"/", "/index.html"}:
            self._send_file(STATIC / "index.html")
            return
        if path == "/api/bootstrap":
            self._send_json(bootstrap_payload())
            return
        if path == "/health":
            self._send_json({"ok": True})
            return
        if path.startswith("/static/"):
            relative = path.removeprefix("/static/")
            target = (STATIC / relative).resolve()
            if STATIC.resolve() not in target.parents and target != STATIC.resolve():
                self.send_error(HTTPStatus.NOT_FOUND)
                return
            self._send_file(target)
            return
        self.send_error(HTTPStatus.NOT_FOUND)

    def do_POST(self) -> None:  # noqa: N802 - http.server API
        path = urlparse(self.path).path
        if path != "/api/recommend":
            self.send_error(HTTPStatus.NOT_FOUND)
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            self._send_json({"error": "invalid Content-Length"}, HTTPStatus.BAD_REQUEST)
            return
        if length <= 0 or length > MAX_BODY:
            self._send_json({"error": "request body is empty or too large"}, HTTPStatus.BAD_REQUEST)
            return
        try:
            payload = json.loads(self.rfile.read(length).decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            self._send_json({"error": f"invalid JSON: {exc}"}, HTTPStatus.BAD_REQUEST)
            return
        user_id = str(payload.get("user_id", "")).strip()
        query = str(payload.get("query", "")).strip()
        if not user_id or not query:
            self._send_json({"error": "user_id and query are required"}, HTTPStatus.BAD_REQUEST)
            return

        deepseek_api_key = os.environ.get("DEEPSEEK_API_KEY", "").strip()
        openrouter_api_key = os.environ.get("OPENROUTER_API_KEY", "").strip()
        use_cache = os.environ.get("RECSYS_USE_CACHE", "").lower() in {"1", "true", "yes"}
        cache = load_cache()
        cached = cache.get(cache_key(user_id, query))

        if use_cache or not (deepseek_api_key or openrouter_api_key):
            if cached:
                result = dict(cached)
                result["mode"] = "cached"
                if not (deepseek_api_key and openrouter_api_key):
                    result.setdefault("warnings", []).insert(
                        0, "Provider keys are not set; showing the cached example result."
                    )
                self._send_json(result)
                return
            self._send_json(
                {
                    "error": "No provider keys are set and this query has no cached result.",
                    "hint": "Set DEEPSEEK_API_KEY and OPENROUTER_API_KEY, or choose one of the precomputed example queries.",
                },
                HTTPStatus.SERVICE_UNAVAILABLE,
            )
            return

        started = time.perf_counter()
        try:
            result = recommend(
                user_id=user_id,
                query=query,
                deepseek_api_key=deepseek_api_key or None,
                openrouter_api_key=openrouter_api_key or None,
            )
            result["mode"] = "live"
            result.setdefault("timings_ms", {})["wall"] = round((time.perf_counter() - started) * 1000)
            self._send_json(result)
        except Exception as exc:  # noqa: BLE001 - return a useful UI error
            if cached:
                result = dict(cached)
                result["mode"] = "cached"
                result.setdefault("warnings", []).insert(0, f"Live request failed; showing cached result: {exc}")
                self._send_json(result)
                return
            self._send_json({"error": str(exc)}, HTTPStatus.BAD_GATEWAY)

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002 - stdlib signature
        sys.stderr.write(f"{self.address_string()} - {format % args}\n")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()

    if not (STATIC / "index.html").exists():
        print("Missing demo/static/index.html", file=sys.stderr)
        return 1

    server = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"Hybrid recsys demo: http://{args.host}:{args.port}")
    print(f"LLM: {llm_model_label()} ({os.environ.get('DEEPSEEK_MODEL', 'deepseek-flash')} via DeepSeek direct)")
    print(f"Reranker: {os.environ.get('RECSYS_RERANK_MODEL', 'mongodb/rerank-3-lite')} (OpenRouter)")
    if ENV.get("source"):
        print(f"Dotenv: {ENV['source']}")
    if not os.environ.get("DEEPSEEK_API_KEY") or not os.environ.get("OPENROUTER_API_KEY"):
        print("One or both provider keys are missing; cached examples will be used where needed.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping.")
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
