import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from baidubce.services.bos.bos_client import BosClient

from pymochow.ai.dochub import BosDocumentHub, DocumentHubEnv


class BosListingTest(unittest.TestCase):
    def test_list_follows_markers_and_skips_directory_entries(self):
        client = BosClient.__new__(BosClient)
        env = DocumentHubEnv("example.invalid", "unused", "unused", "bos://bucket/docs", ".")
        with patch.object(BosDocumentHub, "_create_bos_client", return_value=client):
            hub = BosDocumentHub(env)

        def item(key):
            return SimpleNamespace(key=key, size=10, last_modified="2025-01-01T00:00:00Z")

        client.list_objects = Mock(side_effect=[
            SimpleNamespace(contents=[item("docs/a.txt"), item("docs/sub/")],
                            is_truncated=True, next_marker="docs/sub/"),
            SimpleNamespace(contents=[item("docs/sub/b.txt")], is_truncated=False),
        ])
        docs = hub.list()
        self.assertEqual([doc.doc_name for doc in docs], ["a.txt", "sub/b.txt"])
        self.assertEqual(docs[1].uri, "bos://bucket/docs/sub/b.txt")
        calls = client.list_objects.call_args_list
        self.assertEqual(calls[1][1]["marker"], "docs/sub/")
        self.assertEqual([call[1]["prefix"] for call in calls], ["docs/", "docs/"])
