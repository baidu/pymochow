"""Offline checks for preparing a document before writing it."""

import sys
import unittest
from unittest.mock import Mock, call, patch

with patch.dict(sys.modules, {"appbuilder": Mock()}):
    from pymochow.ai.pipeline import DefaultPipeline


class IngestTests(unittest.TestCase):
    def test_bad_batch_sizes_do_not_start_ingestion(self):
        for size in (0, -1, True, 1.5):
            with self.subTest(size=size), self.assertRaisesRegex(ValueError, "batch_size"):
                DefaultPipeline(batch_size=size)

    def test_processing_failure_leaves_both_tables_untouched(self):
        for stage in ("processor", "embedder", "mapping"):
            with self.subTest(stage=stage):
                processor, embedder, meta, chunks = Mock(), Mock(), Mock(), Mock()
                items = [Mock(), Mock()]
                embedder.embedding.return_value = items
                failing = {
                    "processor": processor.process_doc,
                    "embedder": embedder.embedding,
                    "mapping": items[-1].to_row,
                }[stage]
                failing.side_effect = RuntimeError(stage)
                with self.assertRaisesRegex(RuntimeError, stage):
                    DefaultPipeline().ingest_doc(Mock(), processor, embedder, meta, chunk_table=chunks)
                meta.insert.assert_not_called()
                chunks.insert.assert_not_called()

    def test_success_keeps_metadata_first_and_preserves_chunk_order(self):
        doc, embedder, tables = Mock(), Mock(), Mock()
        doc.to_row.return_value = "document"
        items = [Mock() for _ in range(3)]
        for index, item in enumerate(items):
            item.to_row.return_value = index
        embedder.embedding.return_value = items
        DefaultPipeline(2).ingest_doc(doc, Mock(), embedder, tables.meta, chunk_table=tables.chunks)
        self.assertEqual(tables.mock_calls, [
            call.meta.insert(rows=["document"]),
            call.chunks.insert(rows=[0, 1]),
            call.chunks.insert(rows=[2]),
        ])
