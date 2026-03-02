"""
OpenRouter embedding client with retry logic and batch processing.
"""

from __future__ import annotations

import time
from pathlib import Path

import numpy as np
import pandas as pd
import requests
from pydantic import BaseModel


class EmbeddingRequest(BaseModel):
    """Single embedding request payload."""

    model: str
    input: str


class EmbeddingResponse(BaseModel):
    """OpenRouter embedding response."""

    data: list[dict]
    model: str


class OpenRouterEmbeddingClient:
    """Client for generating embeddings via OpenRouter API."""

    def __init__(
        self,
        api_key: str,
        model: str = "openai/text-embedding-3-small",
        dimension: int = 1536,
        batch_size: int = 100,
        max_retries: int = 3,
        timeout_seconds: int = 60,
    ):
        self.api_key = api_key
        self.model = model
        self.dimension = dimension
        self.batch_size = batch_size
        self.max_retries = max_retries
        self.timeout = timeout_seconds
        self.base_url = "https://openrouter.ai/api/v1/embeddings"

    def embed_texts(self, texts: list[str]) -> np.ndarray:
        """
        Generate embeddings for a list of texts.

        Args:
            texts: List of text strings to embed

        Returns:
            numpy array of shape (len(texts), dimension)
        """
        all_embeddings = []

        # Process in batches
        for i in range(0, len(texts), self.batch_size):
            batch = texts[i : i + self.batch_size]
            embedding = self._embed_batch_with_retry(batch)
            all_embeddings.append(embedding)

        return np.vstack(all_embeddings)

    def _embed_batch_with_retry(self, batch: list[str]) -> np.ndarray:
        """Embed a single batch with retry logic."""
        last_error = None

        for attempt in range(self.max_retries):
            try:
                return self._embed_batch(batch)
            except Exception as e:
                last_error = e
                if attempt < self.max_retries - 1:
                    wait_time = 2**attempt  # Exponential backoff
                    print(
                        f"Attempt {attempt + 1} failed: {e}. Retrying in {wait_time}s..."
                    )
                    time.sleep(wait_time)
                else:
                    raise RuntimeError(
                        f"Failed after {self.max_retries} attempts: {last_error}"
                    ) from last_error

        # This should never be reached but keeps type checker happy
        raise RuntimeError("Unexpected error in retry logic")

    def _embed_batch(self, batch: list[str]) -> np.ndarray:
        """Embed a single batch without retry logic."""
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }

        # OpenRouter uses OpenAI-compatible format
        payload = {
            "model": self.model,
            "input": batch,
        }

        response = requests.post(
            self.base_url,
            headers=headers,
            json=payload,
            timeout=self.timeout,
        )

        if response.status_code != 200:
            raise RuntimeError(
                f"API request failed with status {response.status_code}: {response.text}"
            )

        data = response.json()

        # Extract embeddings from response
        embeddings = []
        for item in data.get("data", []):
            embeddings.append(item["embedding"])

        return np.array(embeddings, dtype=np.float32)

    def embed_dataframe(
        self,
        df: pd.DataFrame,
        text_column: str,
        id_column: str = "gers_id",
    ) -> pd.DataFrame:
        """
        Generate embeddings for a DataFrame's text column.

        Args:
            df: DataFrame containing text to embed
            text_column: Name of column containing text
            id_column: Name of column containing IDs

        Returns:
            DataFrame with added 'embedding' column (as numpy array)
        """
        texts = df[text_column].fillna("").tolist()
        embeddings = self.embed_texts(texts)

        result = df.copy()
        result["embedding"] = [emb for emb in embeddings]

        return result


def embed_gold_data(
    gold_path: Path | str,
    output_path: Path | str,
    api_key: str,
    model: str = "openai/text-embedding-3-small",
    batch_size: int = 100,
    max_retries: int = 3,
) -> Path:
    """
    Convenience function to embed Gold dataset.

    Args:
        gold_path: Path to Gold Parquet file
        output_path: Path to save embeddings
        api_key: OpenRouter API key
        model: Embedding model name
        batch_size: Batch size for API calls
        max_retries: Max retry attempts

    Returns:
        Path to output file
    """
    # Load gold data
    df = pd.read_parquet(gold_path)

    # Ensure gold_text column exists
    if "gold_text" not in df.columns:
        raise ValueError("Gold data must contain 'gold_text' column")

    # Determine dimension from model
    dimension_map = {
        "openai/text-embedding-3-small": 1536,
        "openai/text-embedding-3-large": 3072,
        "cohere/embed-english-v3": 1024,
        "cohere/embed-multilingual-v3": 768,
    }
    dimension = dimension_map.get(model, 1536)

    print(f"[embeddings] Loading gold from {gold_path}")
    print(f"[embeddings] Rows: {len(df)}, Model: {model}, Dimension: {dimension}")

    # Create client
    client = OpenRouterEmbeddingClient(
        api_key=api_key,
        model=model,
        dimension=dimension,
        batch_size=batch_size,
        max_retries=max_retries,
    )

    # Generate embeddings
    print("[embeddings] Generating embeddings...")
    result = client.embed_dataframe(df, text_column="gold_text")

    # Save
    output = Path(output_path)
    output.parent.mkdir(parents=True, exist_ok=True)
    result.to_parquet(output)
    print(f"[embeddings] Wrote {output}")

    return output
