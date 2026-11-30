from __future__ import annotations

import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import recsys  # noqa: E402


class RetrievalTests(unittest.TestCase):
    def setUp(self) -> None:
        self.items, self.users, self.interactions = recsys.load_data()
        self.item_by_id = {item["id"]: item for item in self.items}

    def test_bm25_finds_quiet_work_cafe(self) -> None:
        results = recsys.BM25Index(self.items).search("quiet cafe where I can work", top_k=5)
        ids = [item_id for item_id, _ in results]
        self.assertIn("item_coffee_01", ids)

    def test_dense_finds_science_bookstore(self) -> None:
        results = recsys.DenseIndex(self.items).search("used bookstore with a science section", top_k=5)
        ids = [item_id for item_id, _ in results]
        self.assertIn("item_book_01", ids)

    def test_direct_ids_drops_unknown_ids(self) -> None:
        user = self.users[0]
        fake = {
            "choices": [
                {
                    "message": {
                        "content": '{"ids": ["item_coffee_01", "item_does_not_exist"], "why": "Quiet and close."}'
                    }
                }
            ]
        }
        with patch.object(recsys, "_deepseek_request", return_value=fake):
            result = recsys.direct_llm_ids(
                user=user,
                query="quiet cafe",
                items=self.items,
                item_by_id=self.item_by_id,
                deepseek_api_key="test",
            )
        self.assertEqual(result["ids"], ["item_coffee_01"])
        self.assertEqual(result["invalid_ids"], ["item_does_not_exist"])
        self.assertEqual(result["why"], "Quiet and close.")

    def test_recommend_without_key_uses_retrieval_arms(self) -> None:
        result = recsys.recommend(user_id="user_maya", query="quiet cafe", deepseek_api_key=None, openrouter_api_key=None)
        self.assertTrue(result["arms"]["bm25"])
        self.assertTrue(result["arms"]["dense"])
        self.assertEqual(result["arms"]["llm"]["ids"], [])
        self.assertTrue(result["reranked"])

    def test_hard_constraints_filter_loud_cafes(self) -> None:
        constraints = recsys.parse_constraints("a quiet cafe near Kensington", self.items)
        self.assertIn("Coffee", constraints["categories"])
        self.assertIn("Kensington", constraints["neighborhoods"])
        quiet = self.item_by_id["item_coffee_01"]
        loud = self.item_by_id["item_coffee_02"]
        self.assertTrue(recsys.item_matches(quiet, constraints))
        self.assertFalse(recsys.item_matches(loud, constraints))

    def test_nearby_neighborhoods_are_included(self) -> None:
        constraints = recsys.parse_constraints("a quiet cafe near Kensington", self.items)
        self.assertIn("Queen West", constraints["neighborhoods"])

    def test_history_is_part_of_user_profile(self) -> None:
        user = self.users[0]
        summary = recsys._history_summary(user, self.item_by_id)
        self.assertIn("Quiet Hours Coffee", summary)


if __name__ == "__main__":
    unittest.main()
