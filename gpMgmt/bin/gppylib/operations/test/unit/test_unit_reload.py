#!/usr/bin/env python3

import os
import unittest

from gppylib.mainUtils import ExceptionNoStackTraceNeeded
from gppylib.operations.reload import GpReload
from mock import MagicMock, Mock, call, mock_open, patch

class GpReloadTestCase(unittest.TestCase):

    def setUp(self):
        class Options:
            def __init__(self):
                if 'PGPORT' not in os.environ:
                    self.port = None
                else:
                    self.port = os.environ['PGPORT']

                self.table_file = '/tmp/table_file'
                self.database = 'testdb'
                self.interactive = False
        args = None
        self.reload = GpReload(Options(), args)

    def tearDown(self):
        if self.reload.table_file and os.path.exists(self.reload.table_file):
            os.remove(self.reload.table_file)

    def test_validate_options_table_file_not_specified(self):
        self.reload.table_file = None
        with self.assertRaisesRegex(ExceptionNoStackTraceNeeded, 'Please specify table file'):
            self.reload.validate_options()

    @patch('os.path.exists', return_value=False)
    def test_validate_options_table_file_does_not_exist(self, mock1):
        with self.assertRaisesRegex(ExceptionNoStackTraceNeeded, 'Unable to find table file "/tmp/table_file"'):
            self.reload.validate_options()

    @patch('os.path.exists', return_value=True)
    def test_validate_options_database_not_specified(self, mock1):
        self.reload.database = None
        with self.assertRaisesRegex(ExceptionNoStackTraceNeeded, 'Please specify the correct database'):
            self.reload.validate_options()

    @patch('os.path.exists', return_value=True)
    @patch('os.environ')
    def test_validate_options_no_port(self, mock1, mock2):
        self.reload.port = None
        with self.assertRaisesRegex(ExceptionNoStackTraceNeeded, 'Please specify PGPORT using -p option or set PGPORT in the environment'):
            self.reload.validate_options()

    @patch('os.path.exists', return_value=True)
    def test_validate_options_valid(self, mock1):
        self.reload.validate_options()

    def test_parse_line_empty_table(self):
        line = 'public.:sort_column'
        with self.assertRaises(Exception):
            self.reload.parse_line(line)

    def test_parse_line_empty_schema(self):
        line = '.t1:sort_column'
        with self.assertRaises(Exception):
            self.reload.parse_line(line)

    def test_parse_line_empty_columns(self):
        line = 'public.t1:'
        with self.assertRaises(Exception):
            self.reload.parse_line(line)

    def test_parse_columns_empty_line(self):
        columns = ''
        with self.assertRaisesRegex(Exception, 'Empty column'):
            self.reload.parse_columns(columns)

    def test_parse_columns_single_column(self):
        columns = 'single_col'
        self.assertEqual([('single_col', 'asc')], self.reload.parse_columns(columns))

    def test_parse_columns_empty_columns(self):
        columns = '   , c2 foo'
        with self.assertRaisesRegex(Exception, 'Empty column'):
            self.reload.parse_columns(columns)

    def test_parse_column_single_sort_order(self):
        columns = 'single_col asc'
        self.assertEqual([('single_col', 'asc')], self.reload.parse_columns(columns))

    def test_parse_column_invalid_sort_order1(self):
        columns = 'c1, c2 foo'
        with self.assertRaisesRegex(Exception, 'Invalid sort order foo'):
            self.reload.parse_columns(columns)

    def test_parse_column_invalid_sort_order2(self):
        columns = 'c1, c2 foo bar'
        with self.assertRaisesRegex(Exception, 'Invalid sort order specified'):
            self.reload.parse_columns(columns)

    def test_validate_table_file_empty_table_name(self):
        self.reload.table_file = '/tmp/table_file'

        with open(self.reload.table_file, 'w') as fp:
            fp.write('public.t1: a, b\n')
            fp.write('public.: a, b\n')

        try:
            with self.assertRaisesRegex(ExceptionNoStackTraceNeeded, "Line 'public.: a, b' is not formatted correctly"):
                self.reload.validate_table_file()
        finally:
            if os.path.exists(self.reload.table_file):
                os.remove(self.reload.table_file)

    def test_validate_table_file_empty_schema_name(self):
        self.reload.table_file = '/tmp/table_file'

        with open(self.reload.table_file, 'w') as fp:
            fp.write('public.t1: a, b\n')
            fp.write('.t1: a, b\n')

        try:
            with self.assertRaisesRegex(ExceptionNoStackTraceNeeded, "Line '.t1: a, b' is not formatted correctly"):
                self.reload.validate_table_file()
        finally:
            if os.path.exists(self.reload.table_file):
                os.remove(self.reload.table_file)

    def test_validate_table_file_empty_column_list(self):
        self.reload.table_file = '/tmp/table_file'

        with open(self.reload.table_file, 'w') as fp:
            fp.write('public.t1:\n')

        try:
            with self.assertRaisesRegex(ExceptionNoStackTraceNeeded, "Line 'public.t1:' is not formatted correctly"):
                self.reload.validate_table_file()
        finally:
            if os.path.exists(self.reload.table_file):
                os.remove(self.reload.table_file)

    def test_validate_table_file_invalid_sort_order(self):
        self.reload.table_file = '/tmp/table_file'

        with open(self.reload.table_file, 'w') as fp:
            fp.write('public.t1: a, b\n')
            fp.write('public.t2: a, b foo\n')

        try:
            with self.assertRaisesRegex(ExceptionNoStackTraceNeeded, "Line 'public.t2: a, b foo' is not formatted correctly"):
                self.reload.validate_table_file()
        finally:
            if os.path.exists(self.reload.table_file):
                os.remove(self.reload.table_file)

    def test_validate_table_file_valid_data1(self):
        self.reload.table_file = '/tmp/table_file'

        with open(self.reload.table_file, 'w') as fp:
            fp.write('public.t1: a, b\n')
            fp.write('public.t2: a, b\n')

        try:
            expected_output = [('public', 't1', [('a', 'asc'), ('b', 'asc')]), ('public', 't2', [('a', 'asc'), ('b', 'asc')])]
            self.assertEqual(expected_output, self.reload.validate_table_file())
        finally:
            if os.path.exists(self.reload.table_file):
                os.remove(self.reload.table_file)

    def test_validate_table_file_valid_data2(self):
        self.reload.table_file = '/tmp/table_file'

        with open(self.reload.table_file, 'w') as fp:
            fp.write('public.t1: a, b desc\n')
            fp.write('public.t2: a desc, b\n')

        try:
            expected_output = [('public', 't1', [('a', 'asc'), ('b', 'desc')]), ('public', 't2', [('a', 'desc'), ('b', 'asc')])]
            self.assertEqual(expected_output, self.reload.validate_table_file())
        finally:
            if os.path.exists(self.reload.table_file):
                os.remove(self.reload.table_file)

    @patch('gppylib.operations.reload.dbconn.connect')
    @patch('gppylib.operations.reload.dbconn.querySingleton', return_value=0)
    def test_validate_table_invalid_table(self, mock1, mock2):
        with self.assertRaisesRegex(ExceptionNoStackTraceNeeded, "Table public.t1 does not exist"):
            self.reload.validate_table('public', 't1')

    @patch('gppylib.operations.reload.dbconn.connect')
    @patch('gppylib.operations.reload.dbconn.querySingleton', return_value=1)
    def test_validate_table_valid_table(self, mock1, mock2):
        self.reload.validate_table('public', 't1')

    @patch('gppylib.operations.reload.dbconn.connect')
    def test_validate_columns_invalid_column(self, mock1):
        m = Mock()
        m.fetchall.return_value=[['a', 'x'], ['b', 'y']]
        with patch('gppylib.operations.reload.dbconn.query', return_value=m) as p:
            with self.assertRaisesRegex(ExceptionNoStackTraceNeeded, 'Table public.t1 does not have column c'):
                self.reload.validate_columns('public', 't1', [('a', 'x'), ('b', 'y'), ('c', 'z')])

    @patch('gppylib.operations.reload.dbconn.connect')
    def test_validate_columns_valid_column1(self, mock1):
        m = Mock()
        m.fetchall.return_value=[['a', 'x'], ['b', 'y'], ['c', 'z']]
        with patch('gppylib.operations.reload.dbconn.query', return_value=m) as p:
            self.reload.validate_columns('public', 't1', [('a', 'x'), ('b', 'y'), ('c', 'z')])

    @patch('gppylib.operations.reload.dbconn.connect')
    def test_validate_columns_valid_column2(self, mock1):
        m = Mock()
        m.fetchall.return_value=[['a', 'w'], ['b', 'x'], ['c', 'y'], ['d', 'z']]
        with patch('gppylib.operations.reload.dbconn.query', return_value=m) as p:
            self.reload.validate_columns('public', 't1', [('a', 'w'), ('b', 'x'), ('c', 'y'), ('d', 'z')])

    @patch('gppylib.operations.reload.dbconn.querySingleton', return_value=0)
    @patch('gppylib.operations.reload.dbconn.connect')
    def test_check_indexes_no_indexes(self, mock1, mock2):
        self.assertTrue(self.reload.check_indexes('public', 't1'))

    @patch('gppylib.operations.reload.ask_yesno', return_value=True)
    @patch('gppylib.operations.reload.dbconn.connect')
    @patch('gppylib.operations.reload.dbconn.querySingleton', return_value=1)
    def test_check_indexes_with_indexes_with_continue(self, mock1, mock2, mock3):
        self.reload.interactive=True
        self.assertTrue(self.reload.check_indexes('public', 't1'))

    @patch('gppylib.operations.reload.ask_yesno', return_value=False)
    @patch('gppylib.operations.reload.dbconn.connect')
    @patch('gppylib.operations.reload.dbconn.querySingleton', return_value=1)
    def test_check_indexes_with_indexes_without_continue(self, mock1, mock2, mock3):
        self.reload.interactive=True
        self.assertFalse(self.reload.check_indexes('public', 't1'))

    @patch('gppylib.operations.reload.dbconn.connect')
    @patch('gppylib.operations.reload.dbconn.query', side_effect=[[('public', 'x1')], [('public', 'x2')]])
    def test_get_parent_partition_map(self, mock1, mock2):
        expected = {('public', 't1'): ('public', 'x1'), ('public', 't2'): ('public', 'x2')}
        self.reload.table_list = [('public', 't1', 'a b c d'), ('public', 't2', 'd e f g')]
        self.assertEqual(expected, self.reload.get_parent_partitions())

    @patch('gppylib.operations.reload.dbconn.connect') 
    @patch('gppylib.operations.reload.dbconn.query', side_effect=[[('public', 'x1')], []])
    def test_get_parent_partition_map_non_partition(self, mock1, mock2):
        expected = {('public', 't1'): ('public', 'x1'), ('public', 't2'): ('public', 't2')}
        self.reload.table_list = [('public', 't1', 'a b c d'), ('public', 't2', 'd e f g')]
        self.assertEqual(expected, self.reload.get_parent_partitions())

    @patch('gppylib.operations.reload.dbconn.connect')
    def test_get_partition_ancestors(self, mock_connect):
        self.reload.port = 5432
        mock_cursor = Mock()
        mock_cursor.fetchall.return_value = [('public', 'p'), ('public', 'p_mid')]
        with patch('gppylib.operations.reload.dbconn.query', return_value=mock_cursor) as mock_query:
            self.assertEqual([('public', 'p'), ('public', 'p_mid')],
                             self.reload.get_partition_ancestors('public', 'p_mid_1'))
            query_sql = mock_query.call_args[0][1]
            self.assertIn("""pg_catalog.pg_partition_ancestors('"public"."p_mid_1"')""", query_sql)
            self.assertIn('WITH ORDINALITY', query_sql)
            self.assertIn('WHERE a.ord > 1', query_sql)
            self.assertIn('ORDER BY a.ord DESC', query_sql)
        mock_cursor.close.assert_called_once_with()
        mock_connect.assert_called_once()

    @patch('gppylib.operations.reload.dbconn.connect')
    def test_get_partition_ancestors_reuses_connection(self, mock_connect):
        mock_conn = Mock()
        mock_cursor = Mock()
        mock_cursor.fetchall.return_value = [('public', 'p')]
        with patch('gppylib.operations.reload.dbconn.query', return_value=mock_cursor) as mock_query:
            self.assertEqual([('public', 'p')],
                             self.reload.get_partition_ancestors('public', 'p_1', conn=mock_conn))
            self.assertIs(mock_conn, mock_query.call_args[0][0])
        mock_cursor.close.assert_called_once_with()
        mock_connect.assert_not_called()
        mock_conn.close.assert_not_called()

    @patch('gppylib.operations.reload.dbconn.connect')
    def test_has_inheritance_children(self, mock_connect):
        self.reload.port = 5432
        with patch('gppylib.operations.reload.dbconn.querySingleton', return_value=1) as mock_qs:
            self.assertTrue(self.reload.has_inheritance_children("My'Schema", 'Parent'))
            query_sql = mock_qs.call_args[0][1]
            self.assertIn('pg_catalog.pg_inherits', query_sql)
            self.assertIn("ns.nspname = 'My''Schema'", query_sql)
            self.assertIn("c.relname = 'Parent'", query_sql)
            self.assertIn("c.relkind != 'p'", query_sql)
        mock_connect.assert_called_once()

        mock_connect.reset_mock()
        mock_conn = Mock()
        with patch('gppylib.operations.reload.dbconn.querySingleton', return_value=0) as mock_qs:
            self.assertFalse(self.reload.has_inheritance_children('public', 'part_root', conn=mock_conn))
            self.assertIs(mock_conn, mock_qs.call_args[0][0])
        mock_connect.assert_not_called()
        mock_conn.close.assert_not_called()

    def test_validate_tables_rejects_ordinary_inheritance_parent(self):
        self.reload.table_list = [('public', 'parent', [('id', 'asc')])]
        with patch.object(GpReload, 'validate_mid_level_partitions') as mock_mid, \
             patch.object(GpReload, 'validate_table') as mock_table, \
             patch.object(GpReload, 'has_inheritance_children', return_value=True) as mock_inh, \
             patch.object(GpReload, 'validate_columns') as mock_cols:
            with self.assertRaisesRegex(ExceptionNoStackTraceNeeded,
                                        'Inheritance parent table public.parent is not supported by gpreload'):
                self.reload.validate_tables()
        mock_mid.assert_called_once_with('public', 'parent')
        mock_table.assert_called_once_with('public', 'parent')
        mock_inh.assert_called_once_with('public', 'parent')
        mock_cols.assert_not_called()

    @patch('gppylib.operations.reload.dbconn.connect')
    def test_catalog_and_partition_helpers_quote_identifiers(self, mock_connect):
        self.reload.port = 5432
        schema = r"My'Sch\1"
        table = 'Items"1'
        expected_regclass = r'''E'"My''Sch\\1"."Items""1"' '''.strip()
        self.reload.table_list = [(schema, table, [('Value', 'asc')])]
        self.reload.parent_partition_map = {(schema, table): ('public', 'Root')}

        with patch('gppylib.operations.reload.dbconn.querySingleton', return_value=1) as mock_qs:
            self.reload.validate_table(schema, table)
            sql = mock_qs.call_args[0][1]
            self.assertIn(r"nspname = E'My''Sch\\1'", sql)
            self.assertIn("""relname = 'Items"1'""", sql)

            self.reload.check_indexes(schema, table)
            sql = mock_qs.call_args[0][1]
            self.assertIn(r"nspname=E'My''Sch\\1'", sql)
            self.assertIn("""relname='Items"1'""", sql)

            self.reload.get_table_size(schema, table)
            sql = mock_qs.call_args[0][1]
            self.assertIn("pg_relation_size(%s)" % expected_regclass, sql)

        mock_cursor = Mock()
        mock_cursor.fetchall.return_value = [('Value',)]
        with patch('gppylib.operations.reload.dbconn.query', return_value=mock_cursor) as mock_query:
            self.reload.validate_columns(schema, table, [('Value', 'asc')])
            sql = mock_query.call_args[0][1]
            self.assertIn(r"pg_namespace.nspname = E'My''Sch\\1'", sql)
            self.assertIn("""pg_class.relname = 'Items"1'""", sql)

        mock_cursor = Mock()
        mock_cursor.fetchall.return_value = [(True,)]
        with patch('gppylib.operations.reload.dbconn.query', return_value=mock_cursor) as mock_query:
            self.reload.validate_mid_level_partitions(schema, table)
            self.assertIn("pg_partition_tree(%s)" % expected_regclass, mock_query.call_args[0][1])

        with patch('gppylib.operations.reload.dbconn.query', return_value=[('public', 'Root')]) as mock_query:
            self.reload.get_parent_partitions()
            self.assertIn("pg_partition_root(%s)" % expected_regclass, mock_query.call_args[0][1])

        mock_cursor = Mock()
        mock_cursor.fetchall.return_value = [('public', 'Root')]
        with patch('gppylib.operations.reload.dbconn.query', return_value=mock_cursor) as mock_query:
            self.reload.get_partition_ancestors(schema, table)
            self.assertIn("pg_catalog.pg_partition_ancestors(%s)" % expected_regclass,
                          mock_query.call_args[0][1])

    def test_get_table_columns(self):
        mock_conn = Mock()
        mock_cursor = Mock()
        mock_cursor.fetchall.return_value = [('id',), ('quantity',), ('price',), ('unit price ',)]
        with patch('gppylib.operations.reload.dbconn.query', return_value=mock_cursor) as mock_query:
            self.assertEqual(['id', 'quantity', 'price', 'unit price '],
                             self.reload.get_table_columns("My'Schema", 'orders1', mock_conn))
            self.assertIs(mock_conn, mock_query.call_args[0][0])
            query_sql = mock_query.call_args[0][1]
            self.assertIn('pg_catalog.pg_attribute', query_sql)
            self.assertIn("ns.nspname = 'My''Schema'", query_sql)
            self.assertIn("c.relname = 'orders1'", query_sql)
            self.assertIn('attnum > 0', query_sql)
            self.assertIn('NOT attisdropped', query_sql)
            self.assertIn('ORDER BY attnum', query_sql)
        mock_cursor.close.assert_called_once_with()

    @patch('gppylib.operations.reload.logger')
    @patch.object(GpReload, 'has_inheritance_children', return_value=False)
    @patch.object(GpReload, 'get_table_columns', return_value=['id', 'val'])
    @patch.object(GpReload, 'get_partition_ancestors', return_value=[])
    @patch.object(GpReload, 'check_indexes', return_value=True)
    @patch.object(GpReload, 'get_table_size', return_value='8192 bytes')
    @patch.object(GpReload, 'get_row_count', return_value=2)
    @patch('gppylib.operations.reload.dbconn.query')
    @patch('gppylib.operations.reload.dbconn.querySingleton', return_value=2)
    @patch('gppylib.operations.reload.dbconn.execSQL')
    @patch('gppylib.operations.reload.dbconn.connect')
    def test_reload_tables_commits_and_drops_temp_table(self, mock_connect, mock_exec_sql,
                                                        mock_query_singleton, mock_query,
                                                        mock_row_count, mock_table_size,
                                                        mock_check_indexes, mock_ancestors,
                                                        mock_columns, mock_inheritance, mock_logger):
        mock_conn = Mock()
        mock_connect.return_value = mock_conn
        insert_cursor = Mock(rowcount=2)
        mock_query.return_value = insert_cursor
        self.reload.port = 5432
        self.reload.table_list = [
            ('a', 't', [('id', 'asc')]),
            ('b', 't', [('id', 'desc')]),
        ]
        self.reload.parent_partition_map = {
            ('a', 't'): ('a', 't'),
            ('b', 't'): ('b', 't'),
        }

        self.reload.reload_tables()

        expected_exec_calls = [
            call(mock_conn, 'BEGIN'),
            call(mock_conn, 'SET LOCAL row_security = off'),
            call(mock_conn, 'LOCK TABLE "a"."t" IN ACCESS EXCLUSIVE MODE'),
            call(mock_conn, 'CREATE TEMP TABLE "temp_t" ON COMMIT DROP AS SELECT * FROM "a"."t"'),
            call(mock_conn, 'TRUNCATE TABLE "a"."t"'),
            call(mock_conn, 'COMMIT'),
            call(mock_conn, 'BEGIN'),
            call(mock_conn, 'SET LOCAL row_security = off'),
            call(mock_conn, 'LOCK TABLE "b"."t" IN ACCESS EXCLUSIVE MODE'),
            call(mock_conn, 'CREATE TEMP TABLE "temp_t" ON COMMIT DROP AS SELECT * FROM "b"."t"'),
            call(mock_conn, 'TRUNCATE TABLE "b"."t"'),
            call(mock_conn, 'COMMIT'),
        ]
        expected_query_calls = [
            call(mock_conn, 'INSERT INTO "a"."t" ("id", "val") SELECT "id", "val" FROM "temp_t" ORDER BY "id" asc'),
            call(mock_conn, 'INSERT INTO "b"."t" ("id", "val") SELECT "id", "val" FROM "temp_t" ORDER BY "id" desc'),
        ]
        self.assertEqual(expected_exec_calls, mock_exec_sql.call_args_list)
        self.assertEqual(expected_query_calls, mock_query.call_args_list)
        self.assertEqual([call('"a"."t"'), call('"b"."t"')], mock_row_count.call_args_list)
        self.assertEqual([
            call(mock_conn, 'SELECT count(*) FROM "temp_t"'),
            call(mock_conn, 'SELECT count(*) FROM "a"."t"'),
            call(mock_conn, 'SELECT count(*) FROM "temp_t"'),
            call(mock_conn, 'SELECT count(*) FROM "b"."t"'),
        ], mock_query_singleton.call_args_list)
        self.assertEqual([
            call('a', 't', conn=mock_conn),
            call('b', 't', conn=mock_conn),
        ], mock_ancestors.call_args_list)
        self.assertEqual([
            call('a', 't', conn=mock_conn),
            call('b', 't', conn=mock_conn),
        ], mock_inheritance.call_args_list)
        self.assertEqual(2, insert_cursor.close.call_count)
        mock_conn.commit.assert_called_once_with()
        mock_conn.close.assert_called_once_with()

    @patch('gppylib.operations.reload.logger')
    @patch.object(GpReload, 'check_indexes', return_value=True)
    @patch.object(GpReload, 'get_table_size', return_value='8192 bytes')
    @patch.object(GpReload, 'get_row_count', return_value=2)
    @patch('gppylib.operations.reload.dbconn.query')
    @patch('gppylib.operations.reload.dbconn.querySingleton', return_value=2)
    @patch('gppylib.operations.reload.dbconn.execSQL')
    @patch('gppylib.operations.reload.dbconn.connect')
    def test_reload_tables_leaf_partition_locks_ancestors_before_leaf(self, mock_connect, mock_exec_sql,
                                                                      mock_query_singleton, mock_query,
                                                                      mock_row_count, mock_table_size,
                                                                      mock_check_indexes, mock_logger):
        mock_conn = Mock()
        mock_connect.return_value = mock_conn
        self.reload.port = 5432
        self.reload.table_list = [
            ('public', 'p_1', [('id', 'asc')]),
            ('public', 'p_mid_1', [('id', 'desc')]),
        ]
        self.reload.parent_partition_map = {
            ('public', 'p_1'): ('public', 'p'),
            ('public', 'p_mid_1'): ('public', 'p'),
        }

        events = []
        ancestor_results = iter([
            [('public', 'p')],
            [('public', 'p')],
            [('public', 'p'), ('public', 'p_mid')],
            [('public', 'p'), ('public', 'p_mid')],
        ])

        def record_ancestors(schema_name, table_name, conn=None):
            events.append(('ancestors', schema_name, table_name, conn is mock_conn))
            return next(ancestor_results)

        def record_inheritance(schema_name, table_name, conn=None):
            events.append(('inheritance', schema_name, table_name, conn is mock_conn))
            return False

        def record_columns(schema_name, table_name, conn):
            events.append(('columns', schema_name, table_name, conn is mock_conn))
            return ['id', 'quantity', 'price']

        def record_exec_sql(conn, sql):
            events.append(('sql', sql))

        def record_query(conn, sql):
            events.append(('query', sql))
            return Mock(rowcount=2)

        mock_exec_sql.side_effect = record_exec_sql
        mock_query.side_effect = record_query

        with patch.object(GpReload, 'get_partition_ancestors', side_effect=record_ancestors), \
             patch.object(GpReload, 'has_inheritance_children', side_effect=record_inheritance), \
             patch.object(GpReload, 'get_table_columns', side_effect=record_columns):
            self.reload.reload_tables()

        expected_events = [
            ('ancestors', 'public', 'p_1', False),
            ('sql', 'BEGIN'),
            ('sql', 'SET LOCAL row_security = off'),
            ('sql', 'LOCK TABLE ONLY "public"."p" IN SHARE UPDATE EXCLUSIVE MODE'),
            ('sql', 'LOCK TABLE "public"."p_1" IN ACCESS EXCLUSIVE MODE'),
            ('ancestors', 'public', 'p_1', True),
            ('inheritance', 'public', 'p_1', True),
            ('columns', 'public', 'p_1', True),
            ('sql', 'CREATE TEMP TABLE "temp_p_1" ON COMMIT DROP AS SELECT * FROM "public"."p_1"'),
            ('sql', 'TRUNCATE TABLE "public"."p_1"'),
            ('query', 'INSERT INTO "public"."p" ("id", "quantity", "price") SELECT "id", "quantity", "price" FROM "temp_p_1" ORDER BY "id" asc'),
            ('sql', 'COMMIT'),
            ('ancestors', 'public', 'p_mid_1', False),
            ('sql', 'BEGIN'),
            ('sql', 'SET LOCAL row_security = off'),
            ('sql', 'LOCK TABLE ONLY "public"."p", ONLY "public"."p_mid" IN SHARE UPDATE EXCLUSIVE MODE'),
            ('sql', 'LOCK TABLE "public"."p_mid_1" IN ACCESS EXCLUSIVE MODE'),
            ('ancestors', 'public', 'p_mid_1', True),
            ('inheritance', 'public', 'p_mid_1', True),
            ('columns', 'public', 'p_mid_1', True),
            ('sql', 'CREATE TEMP TABLE "temp_p_mid_1" ON COMMIT DROP AS SELECT * FROM "public"."p_mid_1"'),
            ('sql', 'TRUNCATE TABLE "public"."p_mid_1"'),
            ('query', 'INSERT INTO "public"."p" ("id", "quantity", "price") SELECT "id", "quantity", "price" FROM "temp_p_mid_1" ORDER BY "id" desc'),
            ('sql', 'COMMIT'),
        ]
        self.assertEqual(expected_events, events)
        mock_conn.commit.assert_called_once_with()
        mock_conn.close.assert_called_once_with()

    @patch('gppylib.operations.reload.logger')
    @patch.object(GpReload, 'check_indexes', return_value=True)
    @patch.object(GpReload, 'get_table_size', return_value='8192 bytes')
    @patch.object(GpReload, 'get_row_count', return_value=2)
    @patch('gppylib.operations.reload.dbconn.execSQL')
    @patch('gppylib.operations.reload.dbconn.connect')
    def test_reload_tables_aborts_if_leaf_changed_before_lock(self, mock_connect, mock_exec_sql,
                                                              mock_row_count, mock_table_size,
                                                              mock_check_indexes, mock_logger):
        cases = [
            ('detached', []),
            ('reparented', [('public', 'other')]),
        ]
        for label, pre_lock_ancestors in cases:
            with self.subTest(case=label):
                mock_conn = Mock()
                mock_connect.return_value = mock_conn
                mock_exec_sql.reset_mock()
                self.reload.port = 5432
                self.reload.table_list = [('public', 'p1', [('id', 'asc')])]
                self.reload.parent_partition_map = {('public', 'p1'): ('public', 'p')}

                with patch.object(GpReload, 'get_partition_ancestors', return_value=pre_lock_ancestors):
                    with self.assertRaisesRegex(Exception, 'Partition hierarchy for public.p1 changed during reload'):
                        self.reload.reload_tables()

                mock_exec_sql.assert_not_called()
                mock_conn.close.assert_called_once_with()

    @patch('gppylib.operations.reload.logger')
    @patch.object(GpReload, 'check_indexes', return_value=True)
    @patch.object(GpReload, 'get_table_size', return_value='8192 bytes')
    @patch.object(GpReload, 'get_row_count', return_value=2)
    @patch('gppylib.operations.reload.dbconn.execSQL')
    @patch('gppylib.operations.reload.dbconn.connect')
    def test_reload_tables_aborts_if_partition_changes_before_lock_acquired(self, mock_connect, mock_exec_sql,
                                                                            mock_row_count, mock_table_size,
                                                                            mock_check_indexes, mock_logger):
        cases = [
            (
                'detached_leaf',
                ('public', 'p1'),
                ('public', 'p'),
                [[('public', 'p')], []],
                [
                    'BEGIN',
                    'SET LOCAL row_security = off',
                    'LOCK TABLE ONLY "public"."p" IN SHARE UPDATE EXCLUSIVE MODE',
                    'LOCK TABLE "public"."p1" IN ACCESS EXCLUSIVE MODE',
                ],
            ),
            (
                'reparented_mid_level',
                ('public', 'p_mid_1'),
                ('public', 'p'),
                [[('public', 'p'), ('public', 'p_mid')], [('public', 'p'), ('public', 'p_mid2')]],
                [
                    'BEGIN',
                    'SET LOCAL row_security = off',
                    'LOCK TABLE ONLY "public"."p", ONLY "public"."p_mid" IN SHARE UPDATE EXCLUSIVE MODE',
                    'LOCK TABLE "public"."p_mid_1" IN ACCESS EXCLUSIVE MODE',
                ],
            ),
            (
                'attached_standalone',
                ('public', 't'),
                ('public', 't'),
                [[('public', 'p')]],
                [
                    'BEGIN',
                    'SET LOCAL row_security = off',
                    'LOCK TABLE "public"."t" IN ACCESS EXCLUSIVE MODE',
                ],
            ),
        ]
        for label, table_key, parent_key, ancestor_sequence, expected_sql in cases:
            with self.subTest(case=label):
                mock_conn = Mock()
                mock_connect.return_value = mock_conn
                mock_exec_sql.reset_mock()
                schema_name, table_name = table_key
                self.reload.port = 5432
                self.reload.table_list = [(schema_name, table_name, [('id', 'asc')])]
                self.reload.parent_partition_map = {table_key: parent_key}

                with patch.object(GpReload, 'get_partition_ancestors', side_effect=ancestor_sequence):
                    with self.assertRaisesRegex(Exception,
                                                'Partition hierarchy for %s.%s changed during reload'
                                                % (schema_name, table_name)):
                        self.reload.reload_tables()

                self.assertEqual([call(mock_conn, sql) for sql in expected_sql],
                                 mock_exec_sql.call_args_list)
                mock_conn.close.assert_called_once_with()

    @patch('gppylib.operations.reload.logger')
    @patch.object(GpReload, 'has_inheritance_children', return_value=True)
    @patch.object(GpReload, 'get_partition_ancestors', return_value=[])
    @patch.object(GpReload, 'check_indexes', return_value=True)
    @patch.object(GpReload, 'get_table_size', return_value='8192 bytes')
    @patch.object(GpReload, 'get_row_count', return_value=2)
    @patch('gppylib.operations.reload.dbconn.execSQL')
    @patch('gppylib.operations.reload.dbconn.connect')
    def test_reload_tables_aborts_if_inheritance_child_added_before_lock(self, mock_connect, mock_exec_sql,
                                                                         mock_row_count, mock_table_size,
                                                                         mock_check_indexes, mock_ancestors,
                                                                         mock_inheritance, mock_logger):
        mock_conn = Mock()
        mock_connect.return_value = mock_conn
        self.reload.port = 5432
        self.reload.table_list = [('public', 'parent', [('id', 'asc')])]
        self.reload.parent_partition_map = {('public', 'parent'): ('public', 'parent')}

        with self.assertRaisesRegex(ExceptionNoStackTraceNeeded,
                                    'Inheritance parent table public.parent is not supported by gpreload'):
            self.reload.reload_tables()

        expected_calls = [
            call(mock_conn, 'BEGIN'),
            call(mock_conn, 'SET LOCAL row_security = off'),
            call(mock_conn, 'LOCK TABLE "public"."parent" IN ACCESS EXCLUSIVE MODE'),
        ]
        self.assertEqual(expected_calls, mock_exec_sql.call_args_list)
        mock_inheritance.assert_called_once_with('public', 'parent', conn=mock_conn)
        mock_conn.close.assert_called_once_with()

    @patch('gppylib.operations.reload.logger')
    @patch.object(GpReload, 'has_inheritance_children', return_value=False)
    @patch.object(GpReload, 'get_table_columns', return_value=['id', 'quantity', 'price', 'Order', 'unit price', 'a"b', 'Value'])
    @patch.object(GpReload, 'get_partition_ancestors',
                  return_value=[('My Schema', 'Orders'), ('select', 'mid "1"')])
    @patch.object(GpReload, 'check_indexes', return_value=True)
    @patch.object(GpReload, 'get_table_size', return_value='8192 bytes')
    @patch.object(GpReload, 'get_row_count', return_value=1)
    @patch('gppylib.operations.reload.dbconn.query')
    @patch('gppylib.operations.reload.dbconn.querySingleton', return_value=1)
    @patch('gppylib.operations.reload.dbconn.execSQL')
    @patch('gppylib.operations.reload.dbconn.connect')
    def test_reload_tables_quotes_all_identifiers(self, mock_connect, mock_exec_sql,
                                                  mock_query_singleton, mock_query,
                                                  mock_row_count, mock_table_size,
                                                  mock_check_indexes, mock_ancestors,
                                                  mock_columns, mock_inheritance, mock_logger):
        mock_conn = Mock()
        mock_connect.return_value = mock_conn
        mock_query.return_value = Mock(rowcount=1)
        self.reload.port = 5432
        self.reload.table_list = [('public', 'Items', [('Value', 'asc'), ('Order', 'desc')])]
        self.reload.parent_partition_map = {('public', 'Items'): ('My Schema', 'Orders')}

        self.reload.reload_tables()

        expected_cols = '"id", "quantity", "price", "Order", "unit price", "a""b", "Value"'
        mock_row_count.assert_called_once_with('"public"."Items"')
        self.assertEqual([
            call(mock_conn, 'BEGIN'),
            call(mock_conn, 'SET LOCAL row_security = off'),
            call(mock_conn,
                 'LOCK TABLE ONLY "My Schema"."Orders", ONLY "select"."mid ""1""" IN SHARE UPDATE EXCLUSIVE MODE'),
            call(mock_conn, 'LOCK TABLE "public"."Items" IN ACCESS EXCLUSIVE MODE'),
            call(mock_conn, 'CREATE TEMP TABLE "temp_Items" ON COMMIT DROP AS SELECT * FROM "public"."Items"'),
            call(mock_conn, 'TRUNCATE TABLE "public"."Items"'),
            call(mock_conn, 'COMMIT'),
        ], mock_exec_sql.call_args_list)
        self.assertEqual([
            call(mock_conn, 'SELECT count(*) FROM "temp_Items"'),
            call(mock_conn, 'SELECT count(*) FROM "public"."Items"'),
        ], mock_query_singleton.call_args_list)
        mock_query.assert_called_once_with(
            mock_conn,
            'INSERT INTO "My Schema"."Orders" ({cols}) SELECT {cols} FROM "temp_Items" ORDER BY "Value" asc,"Order" desc'
            .format(cols=expected_cols),
        )

    @patch('gppylib.operations.reload.logger')
    @patch.object(GpReload, 'has_inheritance_children', return_value=False)
    @patch.object(GpReload, 'get_table_columns', return_value=['id'])
    @patch.object(GpReload, 'get_partition_ancestors', return_value=[])
    @patch.object(GpReload, 'check_indexes', return_value=True)
    @patch.object(GpReload, 'get_table_size', return_value='8192 bytes')
    @patch.object(GpReload, 'get_row_count', return_value=2)
    @patch('gppylib.operations.reload.dbconn.query')
    @patch('gppylib.operations.reload.dbconn.querySingleton', side_effect=[2, 1])
    @patch('gppylib.operations.reload.dbconn.execSQL')
    @patch('gppylib.operations.reload.dbconn.connect')
    def test_reload_tables_row_count_mismatch_does_not_commit(self, mock_connect, mock_exec_sql,
                                                              mock_query_singleton, mock_query,
                                                              mock_row_count, mock_table_size,
                                                              mock_check_indexes, mock_ancestors,
                                                              mock_columns, mock_inheritance, mock_logger):
        mock_conn = Mock()
        mock_connect.return_value = mock_conn
        self.reload.port = 5432
        self.reload.table_list = [('a', 't', [('id', 'asc')])]
        self.reload.parent_partition_map = {('a', 't'): ('a', 't')}

        with self.assertRaisesRegex(Exception, r'Row count for temp table\(2\) does not match\(1\)'):
            self.reload.reload_tables()

        expected_calls = [
            call(mock_conn, 'BEGIN'),
            call(mock_conn, 'SET LOCAL row_security = off'),
            call(mock_conn, 'LOCK TABLE "a"."t" IN ACCESS EXCLUSIVE MODE'),
            call(mock_conn, 'CREATE TEMP TABLE "temp_t" ON COMMIT DROP AS SELECT * FROM "a"."t"'),
        ]
        self.assertEqual(expected_calls, mock_exec_sql.call_args_list)
        mock_query.assert_not_called()
        mock_conn.commit.assert_called_once_with()
        mock_conn.close.assert_called_once_with()

    @patch('gppylib.operations.reload.logger')
    @patch.object(GpReload, 'has_inheritance_children', return_value=False)
    @patch.object(GpReload, 'get_table_columns', return_value=['id'])
    @patch.object(GpReload, 'get_partition_ancestors', return_value=[])
    @patch.object(GpReload, 'check_indexes', return_value=True)
    @patch.object(GpReload, 'get_table_size', return_value='8192 bytes')
    @patch.object(GpReload, 'get_row_count', return_value=2)
    @patch('gppylib.operations.reload.dbconn.query')
    @patch('gppylib.operations.reload.dbconn.querySingleton', side_effect=[2, 2])
    @patch('gppylib.operations.reload.dbconn.execSQL')
    @patch('gppylib.operations.reload.dbconn.connect')
    def test_reload_tables_inserted_row_count_mismatch_does_not_commit(self, mock_connect, mock_exec_sql,
                                                                       mock_query_singleton, mock_query,
                                                                       mock_row_count, mock_table_size,
                                                                       mock_check_indexes, mock_ancestors,
                                                                       mock_columns, mock_inheritance, mock_logger):
        mock_conn = Mock()
        mock_connect.return_value = mock_conn
        insert_cursor = Mock(rowcount=1)
        mock_query.return_value = insert_cursor
        self.reload.port = 5432
        self.reload.table_list = [('public', 'trig', [('id', 'asc')])]
        self.reload.parent_partition_map = {('public', 'trig'): ('public', 'trig')}

        with self.assertRaisesRegex(Exception, r'Inserted row count\(1\) does not match temp table\(2\)'):
            self.reload.reload_tables()

        expected_calls = [
            call(mock_conn, 'BEGIN'),
            call(mock_conn, 'SET LOCAL row_security = off'),
            call(mock_conn, 'LOCK TABLE "public"."trig" IN ACCESS EXCLUSIVE MODE'),
            call(mock_conn, 'CREATE TEMP TABLE "temp_trig" ON COMMIT DROP AS SELECT * FROM "public"."trig"'),
            call(mock_conn, 'TRUNCATE TABLE "public"."trig"'),
        ]
        self.assertEqual(expected_calls, mock_exec_sql.call_args_list)
        mock_query.assert_called_once_with(
            mock_conn,
            'INSERT INTO "public"."trig" ("id") SELECT "id" FROM "temp_trig" ORDER BY "id" asc',
        )
        insert_cursor.close.assert_called_once_with()
        mock_conn.commit.assert_called_once_with()
        mock_conn.close.assert_called_once_with()
