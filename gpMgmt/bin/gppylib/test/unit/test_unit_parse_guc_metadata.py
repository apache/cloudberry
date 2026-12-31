import os

import sys
import tempfile

from mock import patch

from .gp_unittest import *
from gpconfig_modules.parse_guc_metadata import ParseGuc


class TestParseGucMetadata(GpTestCase):
    def setUp(self):
        self.subject = ParseGuc()
        self.DEST_DIR = "/tmp/test_parseguc/bar"

    def test_main_writes_file(self):
        sys.argv = ["parse_guc_metadata", self.DEST_DIR]

        self.subject.main()

        dest_file = os.path.join(self.DEST_DIR, "share/greenplum", self.subject.DESTINATION_FILENAME)
        with open(dest_file, 'r') as f:
            lines = f.readlines()
        self.assertIn('is_superuser\n', lines)
        self.assertIn('gp_session_id\n', lines)

    def test_main_when_no_prefix_will_fail(self):
        sys.argv = ["parse_guc_metadata"]

        self.assertRaises(SystemExit, self.subject.main)

    def test_source_without_disallowed_gucs_will_fail(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            source = os.path.join(tmpdir, "guc_moved.c")
            dest_file = os.path.join(tmpdir, self.subject.DESTINATION_FILENAME)
            with open(source, 'w') as f:
                f.write('{"work_mem", PGC_USERSET, GUC_UNIT_KB}\n')

            with patch.object(ParseGuc, "get_source_c_file_paths", return_value=[source]):
                with self.assertRaisesRegex(Exception, "found in .*guc_moved.c"):
                    self.subject.write_gucs_to_file(dest_file)
            self.assertFalse(os.path.exists(dest_file))


if __name__ == '__main__':
    run_tests()
