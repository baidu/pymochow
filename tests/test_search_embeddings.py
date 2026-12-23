"""Offline query-count tests for the default pipeline."""

import sys
import unittest
from unittest.mock import Mock, patch

# The pipeline imports the provider package even with a custom embedder.
with patch.dict(sys.modules, {"appbuilder": Mock()}):
    from pymochow.ai.pipeline import DefaultPipeline
    from pymochow.model.table import (
        BM25SearchRequest,
        HybridSearchRequest,
        VectorBatchSearchRequest,
        VectorTopkSearchRequest,
    )


class SearchEmbeddingTest(unittest.TestCase):
    def test_wrong_count_is_rejected_before_sending_or_modifying_the_request(self):
        for mode in ("vector_search", "hybrid_search"):
            for requested, returned in ((1, 0), (1, 2), (2, 1), (2, 3)):
                with self.subTest(mode=mode, requested=requested, returned=returned):
                    embedder, table = Mock(), Mock()
                    embedder.embedding_text.return_value = [[1.0]] * returned
                    cls = VectorTopkSearchRequest if requested == 1 else VectorBatchSearchRequest
                    vector = cls(vector_field="content")
                    request = vector
                    if mode == "hybrid_search":
                        request = HybridSearchRequest(
                            vector_request=vector,
                            bm25_request=BM25SearchRequest(index_name="text", search_text="query"),
                        )
                    with self.assertRaisesRegex(ValueError, "embedding"):
                        getattr(DefaultPipeline(), mode)(["query"] * requested, embedder, table, request)
                    getattr(table, mode).assert_not_called()
                    self.assertIsNone(vector.vector if requested == 1 else vector.vectors)

    def test_valid_queries_keep_their_order(self):
        embedder, table = Mock(), Mock()
        embedder.embedding_text.return_value = [[2.0], [1.0]]
        request = VectorBatchSearchRequest(vector_field="content")
        result = DefaultPipeline().vector_search(["second", "first"], embedder, table, request)
        self.assertIs(result, table.vector_search.return_value)
        self.assertEqual(request.to_dict()["anns"]["vectorFloats"], [[2.0], [1.0]])
