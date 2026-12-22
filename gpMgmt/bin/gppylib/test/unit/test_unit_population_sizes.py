#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
import ast
from pathlib import Path
import unittest
from unittest.mock import Mock, patch


class PopulationSizeQueries(unittest.TestCase):
    def setUp(self):
        self.dbconn = Mock()
        self.methods = []
        for script, names in (
            ("gpexpand", ("_populate_regular_tables", "_populate_partitioned_tables")),
            ("gpshrink", ("_populate_regular_tables",)),
        ):
            source = Path(__file__).resolve().parents[3] / script
            tree = ast.parse(source.read_text())
            for node in ast.walk(tree):
                if isinstance(node, ast.FunctionDef) and node.name in names:
                    namespace = {
                        "dbconn": self.dbconn,
                        "os": Mock(),
                        "undone_status": "NOT STARTED",
                        "ExpansionError": RuntimeError,
                        "ShrinkError": RuntimeError,
                    }
                    exec(
                        compile(
                            ast.Module(body=[node], type_ignores=[]),
                            str(source),
                            "exec",
                        ),
                        namespace,
                    )
                    self.methods.append(namespace[node.name])
        self.assertEqual(3, len(self.methods))
        self.dbconn.query.return_value = []

    def test_population_size_queries(self):
        gp = Mock()
        gp.options = Mock()
        gp.logger = Mock()
        gp.conn = Mock()
        gp.connect_database = Mock(return_value=Mock())
        for method in self.methods:
            for simple in (False, True):
                with self.subTest(method=method.__name__, simple=simple):
                    gp.options.simple_progress = simple
                    with patch.object(self.dbconn, "execSQL") as execute:
                        method(gp, "testdb")
                    sql = execute.call_args_list[0][0][1]
                    self.assertNotIn("pg_relation_size", sql)
                    if simple:
                        self.assertIn("0 as source_bytes", sql)
                        self.assertNotIn("cbdb_relation_size", sql)
                    else:
                        self.assertEqual(1, sql.count("cbdb_relation_size"))
                        self.assertIn("SELECT DISTINCT tableoid FROM tables", sql)
                        self.assertIn("LEFT JOIN pg_catalog.cbdb_relation_size", sql)
                        self.assertIn("sizes.reloid = tables.tableoid", sql)
                    self.assertIn("COPY (", sql)
                    self.assertIn(
                        "status_detail FROM", execute.call_args_list[-1][0][1]
                    )
