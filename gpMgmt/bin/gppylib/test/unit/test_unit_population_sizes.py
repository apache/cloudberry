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
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
from pathlib import Path
import unittest
from unittest.mock import Mock, patch


class PopulationSizeQueries(unittest.TestCase):
    def test_population_size_queries(self):
        for script, methods, phase in (
            (
                "gpexpand",
                ("_populate_regular_tables", "_populate_partitioned_tables"),
                "expansion",
            ),
            ("gpshrink", ("_populate_regular_tables",), "shrink"),
        ):
            source = Path(__file__).resolve().parents[3] / script
            loader = SourceFileLoader(script + "_population", str(source))
            module = module_from_spec(spec_from_loader(loader.name, loader))
            loader.exec_module(module)
            gp = object.__new__(getattr(module, script))
            gp.options = Mock()
            gp.logger = Mock()
            gp.conn = Mock()
            gp.connect_database = Mock(return_value=Mock())
            for method in methods:
                for simple in (False, True):
                    with self.subTest(script=script, method=method, simple=simple):
                        gp.options.simple_progress = simple
                        with (
                            patch.object(module.dbconn, "execSQL") as execute,
                            patch.object(module.dbconn, "query", return_value=[]),
                            patch.object(module.os, "unlink"),
                        ):
                            getattr(gp, method)("testdb")
                        sql = execute.call_args_list[0][0][1]
                        self.assertNotIn("pg_relation_size", sql)
                        self.assertNotIn("tables.*", sql)
                        self.assertIn("current_database() as dbname", sql)
                        self.assertIn("c.oid as table_oid", sql)
                        # COPY has no column list: verify the full outer order.
                        columns = (
                            "tables.dbname",
                            "tables.fq_name",
                            "tables.table_oid",
                            "tables.root_partition_oid",
                            "tables.rank",
                            "tables.external_writable",
                            "tables.undone_status",
                            "tables." + phase + "_started",
                            "tables." + phase + "_finished",
                            "0 as source_bytes"
                            if simple
                            else "sizes.size as source_bytes",
                        )
                        expected = "SELECT " + ", ".join(columns) + " FROM"
                        self.assertIn(expected, " ".join(sql.split()))
                        if simple:
                            self.assertNotIn("cbdb_relation_size", sql)
                        else:
                            self.assertEqual(1, sql.count("cbdb_relation_size"))
                            self.assertIn("SELECT DISTINCT table_oid FROM tables", sql)
                            self.assertIn(
                                "LEFT JOIN pg_catalog.cbdb_relation_size", sql
                            )
                            self.assertIn("sizes.reloid = tables.table_oid", sql)
                        self.assertIn("COPY (", sql)
                        self.assertIn(
                            "COPY " + script + ".status_detail FROM",
                            execute.call_args_list[-1][0][1],
                        )
