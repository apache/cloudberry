import os
import imp

from .gp_unittest import *
from mock import *
from gparray import Segment, GpArray
from gppylib.db.dbconn import DbURL
from gppylib.db import catalog
from gppylib.gplog import *
from gppylib.system.configurationInterface import GpConfigurationProvider
from gppylib.system.environment import GpCoordinatorEnvironment
from gppylib.db import dbconn
from gppylib.gpcatalog import COORDINATOR_ONLY_TABLES_MAPPED, COORDINATOR_ONLY_TABLES_NON_MAPPED
import io
import sys

class GpExpand(GpTestCase):
    def setUp(self):
        # because gpexpand does not have a .py extension,
        # we have to use imp to import it
        # if we had a gpexpand.py, this is equivalent to:
        #   import gpexpand
        #   self.subject = gpexpand
        gpexpand_file = os.path.abspath(os.path.dirname(__file__) + "/../../../gpexpand")
        self.subject = imp.load_source('gpexpand', gpexpand_file)
        self.old_sys_argv = sys.argv
        sys.argv = []  # We need to do this otherwise, the parser will read the command line as the default arguments.
        self.options, self.args, self.parser = self.subject.parseargs()

        self.subject.logger = Mock(spec=['log', 'warn', 'info', 'debug', 'error', 'warning', 'fatal', 'exception'])

        # All we're doing here is checking files using open, which doesn't seem worth the effort to fully mock out
        self.subject.is_gpexpand_running = Mock(return_value=False)

        self.gparray = self.createGpArrayWith2Primary2Mirrors()
        self.apply_patches([
            patch('gpexpand.GpArray.initFromCatalog', return_value=self.gparray),
            patch('builtins.open', mock_open(), create=True),
            patch('builtins.input'),
            patch('gpexpand.copy.deepcopy', return_value=Mock()),
            patch('gpexpand.dbconn.query', return_value=FakeCursor()),
            patch('gpexpand.GpExpandStatus', return_value=Mock()),
            patch('gpexpand.GpExpandStatus.return_value.get_current_status', return_value=(None, None)),
            patch('gpexpand.GpStart.local', return_value=Mock()),
            patch('gpexpand.GpStop.local', return_value=Mock()),
            patch('gpexpand.chk_local_db_running', return_value=(True, True, True, True, True)),
            patch('gpexpand.get_local_db_mode', return_value='NORMAL'),
            patch('gpexpand.dbconn.DbURL', return_value=Mock(), spec=DbURL),
            patch('gpexpand.dbconn.connect', return_value=Mock()),
            patch('gpexpand.GpCoordinatorEnvironment', return_value=Mock(), spec=GpCoordinatorEnvironment),
            patch('gpexpand.configurationInterface.getConfigurationProvider'),
            patch('os.path.exists', return_value=Mock()),
            patch('gpexpand.get_default_logger', return_value=self.subject.logger),
            patch('gpexpand.HeapChecksum'),
        ])
        self.input_mock = self.get_mock_from_apply_patch("input")
        self.getConfigProviderFunctionMock = self.get_mock_from_apply_patch("getConfigurationProvider")
        self.gpCoordinatorEnvironmentMock = self.get_mock_from_apply_patch("GpCoordinatorEnvironment")
        self.previous_coordinator_data_directory = os.getenv('COORDINATOR_DATA_DIRECTORY', '')
        os.environ["COORDINATOR_DATA_DIRECTORY"] = '/tmp/dirdoesnotexist'
        configProviderMock = Mock(spec=GpConfigurationProvider)
        self.getConfigProviderFunctionMock.return_value = configProviderMock
        configProviderMock.initializeProvider.return_value = configProviderMock
        self.gpCoordinatorEnvironmentMock.return_value.getCoordinatorPort.return_value = 123456
        self.mock_heap_checksum = self.get_mock_from_apply_patch('HeapChecksum')
        self.mock_heap_checksum.return_value.get_coordinator_value.return_value = 1
        self.mock_heap_checksum.return_value.get_segments_checksum_settings.return_value = ([1], [1])
        self.mock_heap_checksum.return_value.are_segments_consistent.return_value = True
        self.mock_heap_checksum.return_value.check_segment_consistency.return_value = ([2], [], 1)

    def tearDown(self):
        os.environ['COORDINATOR_DATA_DIRECTORY'] = self.previous_coordinator_data_directory
        sys.argv = self.old_sys_argv
        super(GpExpand, self).tearDown()

    @patch('gpexpand.ExecuteSQLStatementsCommand')
    @patch('gpexpand.Command')
    @patch('gpexpand.SegmentStart')
    @patch('gpexpand.catalog.getDatabaseList',
           return_value=[['postgres'], ['template0'], ['template1'], ['gptest']])
    def test_cleanup_new_segments_removes_dependencies_of_coordinator_only_objects(
            self, m_dblist, m_segstart, m_command, m_execsql):
        new_primary = Segment.initFromString("4|2|p|p|n|u|sdw3|sdw3|40002|/data/primary/gpseg2")
        new_mirror = Segment.initFromString("5|2|m|m|n|u|sdw4|sdw4|50002|/data/mirror/gpseg2")
        gp = object.__new__(self.subject.gpexpand)
        gp.gparray = Mock()
        gp.gparray.getExpansionSegDbList.return_value = [new_primary, new_mirror]
        gp.dburl = Mock()
        gp.newPrimaryCount = 1
        gp.pool = Mock()
        gp.logger = self.subject.logger
        m_command.return_value.get_return_code.return_value = 0

        with patch('gpexpand.dbconn.DbURL') as m_dburl:
            gp.cleanup_new_segments()

        # Every database except template0, on the new primary only
        self.assertEqual(['postgres', 'template1', 'gptest'],
                         [c[1]['dbname'] for c in m_dburl.call_args_list])
        self.assertEqual({40002}, set(c[1]['port'] for c in m_dburl.call_args_list))
        self.assertEqual(3, m_execsql.call_count)

        statements = m_execsql.call_args[1]['sqlCommandList']
        depend = [s for s in statements if 'pg_catalog.pg_depend ' in s]
        shdepend = [s for s in statements if 'pg_catalog.pg_shdepend ' in s]
        self.assertEqual(1, len(depend))
        self.assertEqual(1, len(shdepend))
        self.assertTrue(depend[0].startswith('delete from pg_catalog.pg_depend where classid in ('))
        self.assertTrue(shdepend[0].startswith('delete from pg_catalog.pg_shdepend where classid in ('))
        # pg_shdepend is shared by all databases, only touch the current one
        self.assertIn('datname = current_database()', shdepend[0])
        for tab in COORDINATOR_ONLY_TABLES_MAPPED + COORDINATOR_ONLY_TABLES_NON_MAPPED:
            self.assertIn("'pg_catalog.%s'::regclass" % tab, depend[0])
            self.assertIn("'pg_catalog.%s'::regclass" % tab, shdepend[0])

    def test_stop_new_primary_segments_uses_configured_shutdown_mode(self):
        segment_template = self.subject.SegmentTemplate.__new__(self.subject.SegmentTemplate)
        segment_template.gparray = Mock()
        segment_template.gparray.getExpansionSegDbList.return_value = [self.primary0]
        segment_template.pool = Mock()
        segment_template.shutdown_mode = 'fast'

        with patch('gpexpand.SegmentStop') as segment_stop:
            segment_template._stop_new_primary_segments()

        segment_stop.assert_called_once()
        self.assertEqual('fast', segment_stop.call_args[1]['mode'])

    @patch('gpexpand.is_cluster_up_and_balanced', return_value=True)
    def test_validate_heap_checksums_aborts_when_cluster_inconsistent(self, mock1):
        self.options.filename = '/tmp/doesnotexist' # Replacement of the sys.argv

        self.mock_heap_checksum.return_value.get_segments_checksum_settings.return_value = ([1], [0])
        self.mock_heap_checksum.return_value.are_segments_consistent.return_value = False
        self.primary0.heap_checksum = 1
        self.primary1.heap_checksum = 0
        self.coordinator.heap_checksum = '1'
        self.mock_heap_checksum.return_value.check_segment_consistency.return_value = (
            [self.primary0], [self.primary1], self.coordinator.heap_checksum)

        with self.assertRaises(SystemExit):
            self.subject.main(self.options, self.args, self.parser)

        self.subject.logger.fatal.assert_any_call("Cluster heap checksum setting differences reported")
        self.subject.logger.fatal.assert_any_call("Heap checksum settings on 1 of 2 segment instances "
                                                          "do not match coordinator <<<<<<<<")
        self.subject.logger.error.assert_called_with("gpexpand failed: Segments have heap_checksum set "
                                                             "inconsistently to coordinator \n\nExiting...")

    # Cloudberry: validate_icproxy_addr() runs between validate_heap_checksums()
    # and the expected failure.  An empty gp_interconnect_proxy_addresses lets
    # it pass.
    @patch('gpexpand.dbconn.queryRow', return_value=('',))
    @patch('gpexpand.FileDirExists.return_value.filedir_exists', return_value=True)
    @patch('gpexpand.FileDirExists', return_value=Mock())
    @patch('gpexpand.is_cluster_up_and_balanced', return_value=True)
    def test_validate_heap_checksums_completes_when_cluster_consistent(self, mock1, mock2, mock3, mock4):
        """
        If all the segment checksums match the checksum at the coordinator, then the cluster is consistent.
        This is essentially making sure that the validate_heap_checksums() internal method has not detected any
        inconisistency.  However, since we are mocking all the dependencies, the actual message from gpexpand would be a
        failure from the method after validate_heap_checksums().
        """
        self.options.filename = '/tmp/doesnotexist' # Replacement of the sys.argv
        with self.assertRaises(SystemExit):
            self.subject.main(self.options, self.args, self.parser)
        self.subject.logger.info.assert_any_call("Heap checksum setting consistent across cluster")
        self.subject.logger.error.assert_called_with("gpexpand failed: Invalid input file: No expansion "
                                                                  "segments defined \n\nExiting...")

    #
    # unit tests for validate_icproxy_addr()
    #
    def _validate_icproxy_addr(self, addresses, ic_type):
        expander = Mock()
        expander.logger = self.subject.logger
        new_segments = [Mock(dbid='7', contentId='2', hostname='sdw2')]
        with patch('gpexpand.dbconn.queryRow', side_effect=[(addresses,), (ic_type,)]) as query:
            self.subject.gpexpand.validate_icproxy_addr(expander, new_segments)
        return query

    def test_validate_icproxy_addr_fails_without_new_address_in_proxy_mode(self):
        with self.assertRaisesRegex(Exception, "Checking ICProxy addresses failed"):
            self._validate_icproxy_addr('1:-1:cdw:1432,2:0:sdw1:16000', 'proxy')
        self.subject.logger.error.assert_any_call(
            ' gpconfig -c gp_interconnect_proxy_addresses -v "\'1:-1:cdw:1432,2:0:sdw1:16000,7:2:sdw2:{port}\'"'
            ' --skipvalidation')

    def test_validate_icproxy_addr_warns_without_new_address_in_other_modes(self):
        self._validate_icproxy_addr('1:-1:cdw:1432,2:0:sdw1:16000', 'udpifc')
        self.subject.logger.warning.assert_any_call(' Missing the address of dbid 7 in gp_interconnect_proxy_addresses')
        self.subject.logger.error.assert_not_called()

    def test_validate_icproxy_addr_passes_with_new_address(self):
        self._validate_icproxy_addr('1:-1:cdw:1432,2:0:sdw1:16000,7:2:sdw2:16001', 'proxy')
        self.subject.logger.info.assert_any_call("Checking ICProxy addresses passed")
        self.subject.logger.warning.assert_not_called()

    def test_validate_icproxy_addr_skips_check_when_addresses_unset(self):
        self._validate_icproxy_addr('', 'proxy')
        self.subject.logger.info.assert_not_called()
        self.subject.logger.warning.assert_not_called()

    def test_validate_icproxy_addr_skips_check_without_ic_proxy(self):
        # Without --enable-ic-proxy, gp_interconnect_proxy_addresses does not
        # exist and current_setting(..., true) returns NULL.
        query = self._validate_icproxy_addr(None, 'udpifc')
        self.assertEqual(query.call_count, 1)
        self.get_mock_from_apply_patch('connect').return_value.close.assert_called_once_with()
        self.subject.logger.info.assert_not_called()
        self.subject.logger.warning.assert_not_called()
        self.subject.logger.error.assert_not_called()

    #
    # unit tests for interview_setup()
    #
    def test_user_aborts(self):
        self.input_mock.return_value = "N"
        with self.assertRaises(SystemExit):
            self.subject.interview_setup(self.gparray, self.options)
        self.subject.logger.info.assert_any_call("User Aborted. Exiting...")

    def test_nonstandard_gpArray_user_aborts(self):
        self.input_mock.side_effect = ["Y", "N"]
        self.gparray.isStandardArray = Mock(return_value=(False, ""))
        with patch('sys.stdout', new=io.StringIO()) as mock_stdout:
            with self.assertRaises(SystemExit):
                self.subject.interview_setup(self.gparray, self.options)
            self.assertIn('The current system appears to be non-standard.', mock_stdout.getvalue())

        self.subject.logger.info.assert_any_call("User Aborted. Exiting...")

    @patch('gppylib.db.dbconn.querySingleton', return_value=0)
    def test_unit_cluster_up_and_balanced_true(self,mock1):
        expected = True
        actual = self.subject.is_cluster_up_and_balanced(dbconn.DbURL())
        self.assertEqual(actual, expected)

    @patch('gppylib.db.dbconn.querySingleton', return_value=2)
    def test_unit_cluster_up_and_balanced_false(self, mock):
        expected = False
        actual = self.subject.is_cluster_up_and_balanced(dbconn.DbURL())
        self.assertEqual(actual, expected)

    @patch('gppylib.db.dbconn.querySingleton', side_effect=Exception())
    def test_unit_cluster_up_and_balanced_exception(self, mock1):
        with self.assertRaises(Exception) as ex:
            self.subject.is_cluster_up_and_balanced(dbconn.DbURL())

        self.assertTrue('failed to query cluster role check' in str(ex.exception))

    @patch('gppylib.db.dbconn.connect', side_effect=Exception())
    def test_unit_cluster_up_and_balanced_conn_exception(self, mock1):
        with self.assertRaises(Exception) as ex:
            self.subject.is_cluster_up_and_balanced(dbconn.DbURL())

        self.assertTrue('failed to query cluster role check' in str(ex.exception))

    #
    # end tests for interview_setup()
    #

    def createGpArrayWith2Primary2Mirrors(self):
        self.coordinator = Segment.initFromString(
            "1|-1|p|p|s|u|cdw|cdw|5432|/data/coordinator")
        self.primary0 = Segment.initFromString(
            "2|0|p|p|s|u|aspen|sdw1|40000|/Users/pivotal/workspace/gpdb/gpAux/gpdemo/datadirs/qddir/demoDataDir-1")
        self.primary1 = Segment.initFromString(
            "3|1|p|p|s|u|sdw2|sdw2|40001|/data/primary1")
        self.mirror0 = Segment.initFromString(
            "4|0|m|m|s|u|sdw2|sdw2|50000|/data/mirror0")
        self.mirror1 = Segment.initFromString(
            "5|1|m|m|s|u|sdw1|sdw1|50001|/data/mirror1")
        return GpArray([self.coordinator, self.primary0, self.primary1, self.mirror0, self.mirror1])


class GpExpandTablespaceTests(GpTestCase):
    """Tests for tablespace detection in gpexpand (str vs int OID type mismatch)."""

    def setUp(self):
        gpexpand_file = os.path.abspath(os.path.dirname(__file__) + "/../../../gpexpand")
        self.subject = imp.load_source('gpexpand', gpexpand_file)
        self.subject.logger = Mock()
        self.coordinator = Segment.initFromString("1|-1|p|p|s|u|cdw|cdw|5432|/data/coordinator")
        self.gparray = GpArray([self.coordinator])
        self.options = Mock()
        self.options.filename = "/tmp/testexpand"
        self.options.simple_progress = True

    def _make_gpexpand(self):
        gp = object.__new__(self.subject.gpexpand)
        gp.options = self.options
        gp.gparray = self.gparray
        gp.logger = self.subject.logger
        gp.conn = None
        return gp

    @patch('gpexpand.os.listdir', return_value=["17019"])
    @patch('gpexpand.os.path.exists', return_value=False)
    def test_read_tablespace_file_detects_tablespace_with_int_oids(self, m_exists, m_listdir):
        # pg_tblspc names are strings, pg_tablespace OIDs are integers.
        # Without int() every tablespace looked unknown and was skipped
        # silently. With a tablespace present it must be detected, the input
        # file generated, and the user asked to review it and re-run with -i.
        gp = self._make_gpexpand()
        gp.get_tablespace_oid_names = Mock(return_value={17019: 'mytblspace'})
        gp.generate_tablespace_inputfile = Mock()

        with self.assertRaises(SystemExit):
            gp.read_tablespace_file()

        gp.generate_tablespace_inputfile.assert_called_once_with("/tmp/testexpand.ts")

    @patch('gpexpand.os.listdir', return_value=["17019"])
    @patch('gpexpand.os.readlink', return_value="/tbspc/1")
    @patch('builtins.open', new_callable=mock_open)
    def test_generate_tablespace_inputfile_writes_name_and_oid(self, m_open, m_readlink, m_listdir):
        # Normal case: pg_tblspc and pg_tablespace agree on one tablespace.
        # The input file must contain its name and OID in the header.
        gp = self._make_gpexpand()
        gp.get_tablespace_oid_names = Mock(return_value={17019: 'mytblspace'})

        gp.generate_tablespace_inputfile("/tmp/testexpand.ts")

        handle = m_open()
        written = "".join(call[0][0] for call in handle.write.call_args_list)
        self.assertIn("tableSpaceNameOrders=mytblspace", written)
        self.assertIn("tableSpaceOidOrders=17019", written)

    @patch('gpexpand.os.listdir', return_value=["17019", "99999"])
    @patch('gpexpand.os.readlink', return_value="/tbspc/1")
    @patch('builtins.open', new_callable=mock_open)
    def test_generate_tablespace_inputfile_skips_stray_oid(self, m_open, m_readlink, m_listdir):
        # An entry in pg_tblspc with no pg_tablespace row has no name and
        # nothing to copy for the new segments. It must be skipped before the
        # filesystem is touched: no KeyError, no OID in the input file.
        gp = self._make_gpexpand()
        gp.get_tablespace_oid_names = Mock(return_value={17019: 'mytblspace'})
        segment = Mock()
        segment.isSegmentPrimary.return_value = True
        segment.getSegmentDbId.return_value = 2
        gp.gparray = Mock()
        gp.gparray.coordinator = self.gparray.coordinator
        gp.gparray.getExpansionSegDbList.return_value = [segment]

        gp.generate_tablespace_inputfile("/tmp/testexpand.ts")

        handle = m_open()
        written = "".join(call[0][0] for call in handle.write.call_args_list)
        self.assertIn("tableSpaceNameOrders=mytblspace", written)
        self.assertIn("tableSpaceOidOrders=17019", written)
        self.assertIn("2|/tbspc", written)
        self.assertNotIn("99999", written)
        self.assertEqual(m_readlink.call_count, 1)


if __name__ == '__main__':
    run_tests()
