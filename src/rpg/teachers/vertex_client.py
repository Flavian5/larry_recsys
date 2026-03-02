"""
GCP Vertex AI client for teacher model query generation.

Provides direct access to Gemini models via Vertex AI without OpenRouter.
"""

from __future__ import annotations


from vertexai.generative_models import GenerativeModel

# Model mappings for Vertex AI
VERTEX_MODEL_MAP = {
    "3.1-pro": "gemini-2.0-pro",
    "3.1-pro-preview": "gemini-2.0-pro",
    "3-flash": "gemini-2.0-flash",
    "3-flash-preview": "gemini-2.0-flash",
}


class VertexTeacherClient:
    """Generate query variations using GCP Vertex AI Gemini models."""

    def __init__(
        self,
        project: str,
        location: str = "us-central1",
        model: str = "3-flash",
        temperature: float = 0.8,
        max_tokens: int = 1024,
    ):
        """
        Initialize Vertex AI teacher client.

        Args:
            project: GCP project ID
            location: GCP region (default: us-central1)
            model: Model variant (3.1-pro, 3-flash, etc.)
            temperature: Sampling temperature
            max_tokens: Maximum tokens in response
        """
        import google.auth
        import google.auth.exceptions
        from google.cloud import aiplatform

        # Initialize Vertex AI
        try:
            aiplatform.init(project=project, location=location)
        except google.auth.exceptions.DefaultCredentialsError:
            raise RuntimeError(
                "GCP credentials not found. Run 'gcloud auth application-default login'"
            )

        self.project = project
        self.location = location
        self.temperature = temperature
        self.max_tokens = max_tokens

        # Map model name to Vertex AI model ID
        vertex_model_id = VERTEX_MODEL_MAP.get(model, model)
        self.model = GenerativeModel(vertex_model_id)

    def generate_variations(
        self,
        query: str,
        num_variations: int = 3,
    ) -> list[str]:
        """
        Generate query variations via Vertex AI.

        Args:
            query: Original query
            num_variations: Number of variations to generate

        Returns:
            List of query variations
        """
        prompt = f"""Generate {num_variations} different phrasings of this search query.
Keep the meaning the same but vary the wording naturally.

Original: {query}

Variations (one per line):"""

        response = self.model.generate_content(
            prompt,
            generation_config={
                "temperature": self.temperature,
                "max_output_tokens": self.max_tokens,
            },
        )

        text = response.text
        variations = [line.strip() for line in text.split("\n") if line.strip()]
        return variations[:num_variations]


class VertexTeacherQueryGenerator:
    """Wrapper for teacher query generation using Vertex AI."""

    def __init__(
        self,
        project: str,
        location: str = "us-central1",
        model: str = "3-flash",
        temperature: float = 0.8,
        max_tokens: int = 1024,
    ):
        self.client = VertexTeacherClient(
            project=project,
            location=location,
            model=model,
            temperature=temperature,
            max_tokens=max_tokens,
        )

    def generate_venue_queries(
        self,
        venue_name: str,
        venue_type: str,
        description: str,
        city: str,
        neighborhood: str,
        num_queries: int = 5,
    ) -> list[tuple[str, str]]:
        """
        Generate diverse queries for a venue.

        Args:
            venue_name: Name of the venue
            venue_type: Type/category of venue
            description: Venue description
            city: City location
            neighborhood: Neighborhood location
            num_queries: Number of queries to generate

        Returns:
            List of (query, query_type) tuples
        """
        prompt = f"""Given this venue:
- Name: {venue_name or 'unknown'}
- Type: {venue_type or 'venue'}
- Description: {description or ''}
- Location: {city or 'the city'}, {neighborhood or 'the area'}

Generate {num_queries} diverse natural language queries that would retrieve this venue.

Include variety:
1. Simple/naive query
2. Query with dietary restriction or specific need
3. Query with temporal context (time of day, day of week)
4. Query with social context (date, group, occasion)
5. Complex/multi-part query

Each query should be realistic and steerable. Output as a JSON array of strings."""

        response = self.client.model.generate_content(
            prompt,
            generation_config={
                "temperature": self.client.temperature,
                "max_output_tokens": self.client.max_tokens,
            },
        )

        import json
        import re

        text = response.text

        try:
            queries = json.loads(text)
        except json.JSONDecodeError:
            match = re.search(r"\[.*\]", text, re.DOTALL)
            if match:
                queries = json.loads(match.group())
            else:
                queries = [
                    line.strip()
                    for line in text.split("\n")
                    if line.strip() and not line.startswith("[")
                ]

        if not isinstance(queries, list):
            queries = [str(queries)]

        query_types = ["simple", "dietary", "temporal", "social", "complex"]
        typed_queries = []
        for i, q in enumerate(queries[:num_queries]):
            query_type = query_types[i % len(query_types)]
            typed_queries.append((q, query_type))

        return typed_queries


def create_vertex_client(
    project: str,
    location: str = "us-central1",
    model: str = "3-flash",
) -> VertexTeacherClient:
    """Factory function to create Vertex AI teacher client."""
    return VertexTeacherClient(project=project, location=location, model=model)
