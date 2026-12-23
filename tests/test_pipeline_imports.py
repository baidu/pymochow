"""Exercise the public search pipeline without a cloud service."""

import sys
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch


class TestPipelineImports(unittest.TestCase):
    def test_use_custom_embedder_without_appbuilder(self):
        with patch.dict(sys.modules, {"appbuilder": None}):
            from pymochow.ai.embedder import Embedder
            from pymochow.ai.pipeline import DefaultPipeline
            from pymochow.model.table import VectorTopkSearchRequest

            embedder = Mock(spec=Embedder)
            embedder.embedding_text.return_value = [[1.0, 2.0]]
            table = Mock()
            request = VectorTopkSearchRequest(vector_field="content")
            DefaultPipeline().vector_search(["query"], embedder, table, request)
            table.vector_search.assert_called_once()
            self.assertEqual(request.to_dict()["anns"]["vectorFloats"], [1.0, 2.0])

    def test_qianfan_still_uses_the_selected_model_and_message(self):
        sdk = SimpleNamespace(Embedding=Mock(), Message=Mock())
        sdk.Embedding.return_value.batch.return_value.content = [[3.0]]
        with patch.dict(sys.modules, {"appbuilder": sdk}):
            from pymochow.ai.embedder import QianfanEmbedder

            embedder = QianfanEmbedder(model="example")
            self.assertEqual(embedder.embedding_text(["hello"]), [[3.0]])
            sdk.Embedding.assert_called_once_with("example")
            sdk.Message.assert_called_once_with(["hello"])
            sdk.Embedding.return_value.batch.assert_called_once_with(sdk.Message.return_value)
