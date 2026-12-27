"""Offline parity checks for the two sparse index description paths."""

import unittest
from unittest.mock import Mock

from pymochow.model.database import Database
from pymochow.model.enum import IndexState, IndexType, MetricType


class SparseIndexDescriptionTest(unittest.TestCase):
    def test_describe_sparse_index(self):
        connection = Mock()
        database = Database(connection, "demo")
        index = {
            "indexName": "sparse_vector_idx",
            "indexType": "SPARSE_OPTIMIZED_FLAT",
            "field": "vector",
            "metricType": "IP",
        }
        connection.send_request.return_value.table = {
            "partition": {"partitionNum": 1},
            "schema": {"fields": [], "indexes": [index]},
            "replication": 3,
            "description": "",
            "createTime": "",
            "state": "NORMAL",
            "aliases": [],
        }
        table = database.describe_table("items")
        connection.send_request.return_value.index = index
        sparse = table.describe_index("sparse_vector_idx")
        self.assertEqual(sparse.to_dict(), table.schema.indexes[0].to_dict())
        self.assertEqual(sparse.index_type, IndexType.SPARSE_OPTIMIZED_FLAT)
        self.assertEqual(sparse.metric_type, MetricType.IP)
        self.assertEqual(sparse.field, "vector")

        for state in (IndexState.NORMAL, IndexState.BUILDING):
            connection.send_request.return_value.index = dict(index, state=state.value)
            self.assertEqual(table.describe_index("sparse_vector_idx").state, state)
