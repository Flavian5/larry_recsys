"""Tests for GCP Vertex AI teacher client."""

import pytest
from unittest.mock import MagicMock, patch


class TestVertexTeacherClient:
    """Tests for VertexTeacherClient."""

    @patch("google.cloud.aiplatform.init")
    @patch("src.rpg.teachers.vertex_client.GenerativeModel")
    def test_init_with_project(self, mock_model_class, mock_init):
        """Test initialization with GCP project."""
        mock_model = MagicMock()
        mock_model_class.return_value = mock_model

        from src.rpg.teachers.vertex_client import VertexTeacherClient

        client = VertexTeacherClient(
            project="test-project",
            location="us-central1",
            model="3-flash",
        )

        assert client.project == "test-project"
        assert client.location == "us-central1"
        mock_init.assert_called_once_with(
            project="test-project", location="us-central1"
        )

    @patch("google.cloud.aiplatform.init")
    @patch("src.rpg.teachers.vertex_client.GenerativeModel")
    def test_generate_variations(self, mock_model_class, mock_init):
        """Test query variation generation."""
        mock_model = MagicMock()
        mock_response = MagicMock()
        mock_response.text = "find coffee\ncoffee shop near me\nbest coffee"
        mock_model.generate_content.return_value = mock_response
        mock_model_class.return_value = mock_model

        from src.rpg.teachers.vertex_client import VertexTeacherClient

        client = VertexTeacherClient(
            project="test-project",
            model="3-flash",
        )

        variations = client.generate_variations("coffee shop", num_variations=3)

        assert len(variations) == 3
        assert "find coffee" in variations


class TestVertexTeacherQueryGenerator:
    """Tests for VertexTeacherQueryGenerator."""

    @patch("google.cloud.aiplatform.init")
    @patch("src.rpg.teachers.vertex_client.GenerativeModel")
    def test_generate_venue_queries(self, mock_model_class, mock_init):
        """Test venue query generation."""
        mock_model = MagicMock()
        mock_response = MagicMock()
        mock_response.text = (
            '["coffee shop near me", "best coffee in downtown", "vegan cafe"]'
        )
        mock_model.generate_content.return_value = mock_response
        mock_model_class.return_value = mock_model

        from src.rpg.teachers.vertex_client import VertexTeacherQueryGenerator

        generator = VertexTeacherQueryGenerator(
            project="test-project",
            location="us-central1",
            model="3-flash",
        )

        queries = generator.generate_venue_queries(
            venue_name="Starbucks",
            venue_type="cafe",
            description="Coffee shop",
            city="San Francisco",
            neighborhood="Downtown",
            num_queries=3,
        )

        assert len(queries) <= 3
        # Check tuple format (query, query_type)
        assert all(isinstance(q, tuple) and len(q) == 2 for q in queries)


class TestCreateVertexClient:
    """Tests for factory function."""

    @patch("google.cloud.aiplatform.init")
    @patch("src.rpg.teachers.vertex_client.GenerativeModel")
    def test_create_vertex_client(self, mock_model_class, mock_init):
        """Test factory function."""
        mock_model = MagicMock()
        mock_model_class.return_value = mock_model

        from src.rpg.teachers.vertex_client import (
            create_vertex_client,
            VertexTeacherClient,
        )

        client = create_vertex_client(
            project="test-project",
            location="us-central1",
            model="3-flash",
        )

        assert isinstance(client, VertexTeacherClient)
        assert client.project == "test-project"


class TestVertexQueryGenerator:
    """Tests for retrieval/search.py VertexQueryGenerator."""

    def test_vertex_query_generator_import(self):
        """Test that VertexQueryGenerator can be imported."""
        from src.rpg.retrieval.search import VertexQueryGenerator

        # Verify the class exists
        assert VertexQueryGenerator is not None

    def test_vertex_query_generator_has_generate_variations(self):
        """Test that VertexQueryGenerator has generate_variations method."""
        from src.rpg.retrieval.search import VertexQueryGenerator

        # Verify the method exists
        assert hasattr(VertexQueryGenerator, "generate_variations")
