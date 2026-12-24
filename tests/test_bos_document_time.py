import unittest
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import Mock, patch

from baidubce.services.bos.bos_client import BosClient

from pymochow.ai.dochub import BosDocumentHub, DocumentHubEnv
from pymochow.model.document import Document


class BosDocumentTimeTest(unittest.TestCase):
    def setUp(self):
        cache = TemporaryDirectory()
        self.addCleanup(cache.cleanup)
        env = DocumentHubEnv("example.invalid", "unused", "unused", "bos://bucket", cache.name)
        self.client = BosClient.__new__(BosClient)
        self.client.list_objects = Mock()
        self.client.get_object_meta_data = Mock()
        self.client.get_object_to_file = Mock()
        with patch.object(BosDocumentHub, "_create_bos_client", return_value=self.client):
            self.hub = BosDocumentHub(env)

    def test_list_uses_utc(self):
        item = SimpleNamespace(key="a.txt", size=5, last_modified="2024-01-01T00:00:00Z")
        self.client.list_objects.return_value = SimpleNamespace(contents=[item], is_truncated=False)
        self.assertEqual(self.hub.list()[0].ctime, 1704067200)

    def test_load_uses_gmt(self):
        self.client.get_object_meta_data.return_value.metadata = SimpleNamespace(
            content_length=5, last_modified="Mon, 01 Jan 2024 00:00:00 GMT"
        )
        doc = self.hub.load(Document(doc_name="a.txt"))
        self.assertEqual(doc.ctime, 1704067200)
