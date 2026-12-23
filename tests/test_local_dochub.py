import os
import tempfile
import unittest
from pathlib import Path

from pymochow.ai.dochub import DocumentHubEnv, LocalDocumentHub
from pymochow.model.document import Document


class LocalDocumentHubTest(unittest.TestCase):
    def test_absolute_root_round_trip(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            source = root / "input.txt"
            source.write_text("hello", encoding="utf-8")
            cache = root / "local cache"
            paths = ["local://" + str(cache)]
            if os.name == "nt":
                paths.extend(["local://" + cache.as_posix(), "local:///" + cache.as_posix()])

            for index, path in enumerate(paths):
                with self.subTest(path=path):
                    hub = LocalDocumentHub(DocumentHubEnv(root_path=path))
                    name = os.path.join("docs", f"{index}.txt")
                    added = hub.add(Document(doc_name=name, file_path=str(source)))
                    self.assertEqual(Path(added.file_path), cache / name)
                    self.assertIn(name, [doc.doc_name for doc in hub.list()])
                    loaded = hub.load(Document(doc_name=name))
                    self.assertEqual(Path(loaded.file_path).read_bytes(), b"hello")
