"""Offline regression checks for maximum_pages_totake."""

import unittest

from pymochow.model.document import DocumentChunk


class SplitterLimitTest(unittest.TestCase):
    def test_take_first_chunks_in_order(self):
        try:
            from pymochow.ai.splitter import LangchainDocSplitter
        except ModuleNotFoundError as exc:
            if exc.name == "langchain":
                self.skipTest("LangChain is optional")
            raise

        source = DocumentChunk(kb_id="kb", doc_id="source", doc_name="sample", content="abcdefghijkl")
        for limit, count in [(None, 4), (0, 0), (1, 1), (3, 3), (4, 4), (8, 4)]:
            with self.subTest(limit=limit):
                splitter = LangchainDocSplitter(
                    maximum_page_length=3, page_overlap_length=0, maximum_pages_totake=limit
                )
                chunks = splitter.split(source)
                self.assertEqual([c.content for c in chunks], ["abc", "def", "ghi", "jkl"][:count])
                self.assertEqual([c.sequence_number for c in chunks], list(range(1, count + 1)))
                self.assertTrue(all(c.doc_id == source.doc_id for c in chunks))
