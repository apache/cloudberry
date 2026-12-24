import os
import imp
import sys

from .gp_unittest import *
from mock import *


def load_gpshrink():
    # gpshrink does not have a .py extension, so use imp to import it
    gpshrink_file = os.path.abspath(os.path.dirname(__file__) + "/../../../gpshrink")
    return imp.load_source('gpshrink', gpshrink_file)


class GpShrinkMainTestCase(GpTestCase):
    """Tests when the second phase of gpshrink removes the segments"""

    def setUp(self):
        self.subject = load_gpshrink()
        self.old_sys_argv = sys.argv
        sys.argv = ['gpshrink', '-i', '/tmp/gpshrink_input']
        self.options, self.args, self.parser = self.subject.parseargs()

        self.subject.logger = Mock(spec=['log', 'warn', 'info', 'debug', 'error', 'warning', 'fatal', 'exception'])

        self.shrink = Mock()
        self.shrink.size = 3
        self.shrink.end_time_reached = False
        shrink_class = Mock(return_value=self.shrink)
        shrink_class.prepare_gpdb_state.return_value = 'SHRINK STOPPED'

        self.apply_patches([
            patch('gpshrink.gpshrink', shrink_class),
            patch('gpshrink.get_default_logger', return_value=self.subject.logger),
            patch('gpshrink.setup_tool_logging'),
            patch('gpshrink.get_coordinatordatadir', return_value='/tmp/dirdoesnotexist'),
            patch('gpshrink.get_gphome', return_value='/tmp/gphome'),
            patch('os.path.exists', return_value=True),
            patch('gpshrink.is_gpshrink_running', return_value=False),
            patch('gpshrink.create_pid_file'),
            patch('gpshrink.remove_pid_file'),
            patch('gpshrink.GpCoordinatorEnvironment'),
            patch('gpshrink.configurationInterface'),
            patch('gpshrink.configurationImplGpdb'),
            patch('gpshrink.dbconn.DbURL'),
            patch('gpshrink.GpArray.initFromCatalog'),
        ])

    def tearDown(self):
        sys.argv = self.old_sys_argv
        self.subject._gp_shrink = None
        super(GpShrinkMainTestCase, self).tearDown()

    def run_main(self):
        with self.assertRaises(SystemExit) as cm:
            self.subject.main(self.options, self.args, self.parser)
        return cm.exception.code

    def test_segments_are_not_removed_if_tables_are_not_shrunk(self):
        self.shrink.perform_shrink.return_value = False

        self.assertEqual(self.run_main(), 1)

        self.shrink.lock_catalog.assert_not_called()
        self.shrink.update_catalog_remove_segments.assert_not_called()
        self.shrink.stop_remove_segments.assert_not_called()

    def test_end_time_reached_is_not_an_error(self):
        self.shrink.perform_shrink.return_value = False
        self.shrink.end_time_reached = True

        self.assertEqual(self.run_main(), 0)

        self.shrink.lock_catalog.assert_not_called()
        self.shrink.update_catalog_remove_segments.assert_not_called()
        self.subject.logger.error.assert_not_called()

    def test_check_error_marks_shrink_stopped(self):
        self.shrink.perform_shrink.return_value = True
        self.shrink.check_numsegments.side_effect = Exception('cannot connect')

        self.assertEqual(self.run_main(), 3)

        self.shrink.unlock_catalog.assert_called_once()
        self.shrink.mark_shrink_stopped.assert_called_once()
        self.shrink.update_catalog_remove_segments.assert_not_called()
        self.shrink.stop_remove_segments.assert_not_called()

    def test_segments_are_not_removed_if_catalog_has_tables_to_shrink(self):
        self.shrink.perform_shrink.return_value = True
        self.shrink.check_numsegments.return_value = False

        self.assertEqual(self.run_main(), 1)

        self.shrink.unlock_catalog.assert_called_once()
        self.shrink.mark_shrink_stopped.assert_called_once()
        self.shrink.update_catalog_remove_segments.assert_not_called()
        self.shrink.stop_remove_segments.assert_not_called()

    def test_segments_are_removed_after_all_tables_are_shrunk(self):
        self.shrink.perform_shrink.return_value = True
        self.shrink.check_numsegments.return_value = True

        self.assertEqual(self.run_main(), 0)

        calls = [c[0] for c in self.shrink.method_calls]
        self.assertLess(calls.index('perform_shrink'), calls.index('lock_catalog'))
        self.assertLess(calls.index('lock_catalog'), calls.index('check_numsegments'))
        self.assertLess(calls.index('check_numsegments'), calls.index('update_catalog_remove_segments'))
        self.assertLess(calls.index('unlock_catalog'), calls.index('stop_remove_segments'))
        self.shrink.mark_shrink_stopped.assert_not_called()


class GpShrinkTableTestCase(GpTestCase):
    """Tests of the checks that decide if all tables are shrunk"""

    def setUp(self):
        self.subject = load_gpshrink()
        self.subject.logger = Mock(spec=['log', 'warn', 'info', 'debug', 'error', 'warning', 'fatal', 'exception'])
        self.apply_patches([
            patch('gpshrink.dbconn.query'),
            patch('gpshrink.dbconn.execSQL'),
        ])
        self.mock_query = self.get_mock_from_apply_patch('query')
        self.mock_execSQL = self.get_mock_from_apply_patch('execSQL')

    def make_table(self, analyze=False):
        table = self.subject.ShrinkTable(options=Mock(analyze=analyze), size=3)
        table.dbname = 'testdb'
        table.fq_name = 'public.t1'
        table.table_oid = 16384
        table.root_partition_oid = None
        return table

    def test_shrink_skips_table_already_on_target_segments(self):
        self.mock_query.return_value.fetchone.return_value = (3,)

        self.assertTrue(self.make_table().shrink(Mock(), False))

        self.mock_execSQL.assert_not_called()

    def test_shrink_analyzes_table_already_on_target_segments(self):
        self.mock_query.return_value.fetchone.return_value = (3,)

        self.assertTrue(self.make_table(analyze=True).shrink(Mock(), False))

        self.mock_execSQL.assert_called_once_with(ANY, 'ANALYZE public.t1')

    def test_shrink_alters_table_on_more_segments(self):
        self.mock_query.return_value.fetchone.return_value = (4,)

        self.assertTrue(self.make_table().shrink(Mock(), False))

        self.mock_execSQL.assert_called_once_with(ANY, 'ALTER TABLE public.t1 SHRINK TABLE to 3')

    def test_check_numsegments_reports_tables_on_removed_segments(self):
        shrink = object.__new__(self.subject.gpshrink)
        shrink.logger = self.subject.logger
        shrink.dburl = Mock()
        shrink.size = 3
        shrink.connect_database = Mock()
        rows = {'postgres': [], 'testdb': [('public.t1', 4, 'r')]}
        shrink.connect_database.side_effect = lambda dbname: Mock(dbname=dbname)
        self.mock_query.side_effect = lambda conn, sql: Mock(fetchall=Mock(return_value=rows[conn.dbname]))

        with patch('gpshrink.dbconn.connect'), \
             patch('gpshrink.catalog.getDatabaseList',
                   return_value=[['postgres'], ['template0'], ['testdb']]):
            self.assertFalse(shrink.check_numsegments())

            rows['testdb'] = []
            self.assertTrue(shrink.check_numsegments())

        connected = [c[0][0] for c in shrink.connect_database.call_args_list]
        self.assertNotIn('template0', connected)

    def test_check_numsegments_explains_directory_tables(self):
        shrink = object.__new__(self.subject.gpshrink)
        shrink.logger = self.subject.logger
        shrink.dburl = Mock()
        shrink.size = 3
        shrink.connect_database = Mock()
        self.mock_query.return_value.fetchall.return_value = [('public.dt', 4, 'd')]

        with patch('gpshrink.dbconn.connect'), \
             patch('gpshrink.catalog.getDatabaseList', return_value=[['testdb']]):
            self.assertFalse(shrink.check_numsegments())

        errors = ' '.join(c[0][0] for c in self.subject.logger.error.call_args_list)
        self.assertIn('testdb.public.dt, directory table (numsegments 4)', errors)
        self.assertIn('Directory tables cannot be shrunk', errors)


if __name__ == '__main__':
    run_tests()
