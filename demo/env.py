"""Load provider credentials from a local dotenv without committing them.

The demo deliberately keeps secrets out of the repository. At runtime it looks
for the same dotenv files used by the other local repos, preferring a file that
contains both the DeepSeek and OpenRouter keys. Existing environment variables
always win.
"""

from __future__ import annotations

import os
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
DEMO_ROOT = Path(__file__).resolve().parent
GITHUB_ROOT = Path.home() / "Documents" / "GitHub"

PREFERRED_FILES = (
    Path.home() / ".hermes" / ".env",
    GITHUB_ROOT / "semopai" / ".env",
    GITHUB_ROOT / "pmdb_prompt_lib" / ".env",
    GITHUB_ROOT / "foundry" / ".env",
)

ALIASES = {
    "DEEPSEEK_API_KEY": ("DEEPSEEK_API_KEY", "REVIEW_PRIMARY_API_KEY"),
    "OPENROUTER_API_KEY": ("OPENROUTER_API_KEY", "REVIEW_FALLBACK_API_KEY"),
    "DEEPSEEK_BASE_URL": ("DEEPSEEK_BASE_URL", "REVIEW_PRIMARY_BASE_URL"),
    "DEEPSEEK_MODEL": ("DEEPSEEK_MODEL", "REVIEW_PRIMARY_MODEL"),
    "OPENROUTER_BASE_URL": ("OPENROUTER_BASE_URL", "REVIEW_FALLBACK_BASE_URL"),
}


def _parse_dotenv(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    try:
        lines = path.read_text(encoding="utf-8", errors="ignore").splitlines()
    except OSError:
        return values
    for line in lines:
        text = line.strip()
        if not text or text.startswith("#") or "=" not in text:
            continue
        if text.startswith("export "):
            text = text[7:].strip()
        name, value = text.split("=", 1)
        name = name.strip()
        value = value.strip().strip('"').strip("'")
        if name and value:
            values[name] = value
    return values


def _candidate_files() -> list[Path]:
    explicit = os.environ.get("RECSYS_ENV_FILE", "").strip()
    if explicit:
        path = Path(explicit).expanduser()
        return [path] if path.is_file() else []

    candidates: list[Path] = []
    configured_dirs = os.environ.get("RECSYS_ENV_DIRS", "").strip()
    if configured_dirs:
        for entry in configured_dirs.split(os.pathsep):
            directory = Path(entry).expanduser()
            if directory.is_dir():
                candidates.extend(sorted(directory.glob("*/.env")))
    else:
        candidates.extend(PREFERRED_FILES)
        if GITHUB_ROOT.is_dir():
            candidates.extend(sorted(GITHUB_ROOT.glob("*/.env")))
        candidates.extend([REPO_ROOT / ".env", DEMO_ROOT / ".env"])

    seen = set()
    unique = []
    for path in candidates:
        key = str(path.resolve())
        if key not in seen:
            seen.add(key)
            unique.append(path)
    return unique


def load_environment() -> dict:
    """Fill missing provider variables and return non-secret status metadata."""
    parsed = [(path, _parse_dotenv(path)) for path in _candidate_files()]
    selected = None
    selected_values: dict[str, str] = {}

    # Prefer a single dotenv that has both keys, so the LLM and reranker come
    # from the same local configuration.
    for path, values in parsed:
        has_deepseek = any(name in values for name in ALIASES["DEEPSEEK_API_KEY"])
        has_openrouter = any(name in values for name in ALIASES["OPENROUTER_API_KEY"])
        if has_deepseek and has_openrouter:
            selected = path
            selected_values = values
            break

    if not selected_values:
        for path, values in parsed:
            if any(name in values for name in ALIASES["DEEPSEEK_API_KEY"]) or any(
                name in values for name in ALIASES["OPENROUTER_API_KEY"]
            ):
                selected = path
                selected_values = values
                break

    if not selected_values:
        return {
            "source": None,
            "deepseek": bool(os.environ.get("DEEPSEEK_API_KEY")),
            "openrouter": bool(os.environ.get("OPENROUTER_API_KEY")),
            "model": os.environ.get("DEEPSEEK_MODEL", "deepseek-flash"),
        }

    for canonical, names in ALIASES.items():
        if os.environ.get(canonical, "").strip():
            continue
        for name in names:
            if name in selected_values:
                os.environ[canonical] = selected_values[name]
                break

    return {
        "source": str(selected),
        "deepseek": bool(os.environ.get("DEEPSEEK_API_KEY")),
        "openrouter": bool(os.environ.get("OPENROUTER_API_KEY")),
        "model": os.environ.get("DEEPSEEK_MODEL", "deepseek-flash"),
    }


ENV = load_environment()
