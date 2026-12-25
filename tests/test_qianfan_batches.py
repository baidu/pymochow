"""Offline tests for the boundaries between Qianfan embedding batches."""

import sys
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch


class QianfanBatchTest(unittest.TestCase):
    def setUp(self):
        sdk = Mock()
        sdk.Message.side_effect = lambda texts: texts
        modules = patch.dict(sys.modules, {"appbuilder": sdk})
        modules.start()
        self.addCleanup(modules.stop)
        from pymochow.ai.embedder import QianfanEmbedder

        self.embedder = QianfanEmbedder(batch=2)
        self.batch = sdk.Embedding.return_value.batch
        sleep = patch("pymochow.ai.embedder.qianfan_embedder.time.sleep")
        sleep.start()
        self.addCleanup(sleep.stop)

    def test_bad_batch_does_not_partially_update_chunks(self):
        for result in (None, [], [[1]], [[1], [2], [3]]):
            with self.subTest(result=result):
                chunks = [SimpleNamespace(content=text, embedding=None) for text in ("a", "b")]
                self.batch.return_value = SimpleNamespace(content=result)
                with self.assertRaisesRegex(ValueError, "embedding"):
                    self.embedder.embedding(chunks)
                self.assertEqual([chunk.embedding for chunk in chunks], [None, None])

    def test_compensating_counts_cannot_shift_text_vectors(self):
        # Three vectors in total, but the boundary between requests is wrong.
        self.batch.side_effect = [
            SimpleNamespace(content=[[1]]), SimpleNamespace(content=[[2], [3]])
        ]
        with self.assertRaisesRegex(ValueError, "embedding"):
            self.embedder.embedding_text(["a", "b", "c"])
        self.assertEqual(self.batch.call_count, 1)

    def test_short_final_batch_preserves_order(self):
        self.batch.side_effect = lambda texts: SimpleNamespace(content=[[len(t)] for t in texts])
        texts = ["aaa", "b", "cc"]
        self.assertEqual(self.embedder.embedding_text(texts), [[3], [1], [2]])
        chunks = [SimpleNamespace(content=text) for text in texts]
        self.embedder.embedding(chunks)
        self.assertEqual([chunk.embedding for chunk in chunks], [[3], [1], [2]])
