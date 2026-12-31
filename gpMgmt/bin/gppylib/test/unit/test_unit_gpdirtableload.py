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

import importlib.machinery
import importlib.util
import io
import os
import sys
import tempfile
import threading
import unittest
from unittest import mock

from gppylib.commands.base import Command, CommandResult


def _load_gpdirtableload():
    script_path = os.path.abspath(
        os.path.join(os.path.dirname(__file__), '..', '..', '..', 'gpdirtableload')
    )
    loader = importlib.machinery.SourceFileLoader('gpdirtableload_mod', script_path)
    spec = importlib.util.spec_from_loader(loader.name, loader)
    module = importlib.util.module_from_spec(spec)
    loader.exec_module(module)
    return module


class _RecordingCommand(Command):
    def __init__(self, name, cmdStr, ctxt=None, behavior=None):
        # Skip Command.__init__ so tests do not depend on ExecutionContext.
        self.name = name
        self.cmdStr = cmdStr
        self.results = None
        self.behavior = behavior
        self.interrupted = False
        self.canceled = False

    def run(self, validateAfter=False):
        rc, stderr = self.behavior(self)
        self.set_results(CommandResult(rc, b'', stderr.encode(), True, self.interrupted))

    def interrupt(self):
        self.interrupted = True
        if hasattr(self, 'on_interrupt'):
            self.on_interrupt()

    def cancel(self):
        self.canceled = True


class GpDirTableLoadTest(unittest.TestCase):
    def setUp(self):
        self.mod = _load_gpdirtableload()
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        self.src_dir = os.path.join(self.temp_dir.name, 'src')
        self.dest_dir = os.path.join(self.temp_dir.name, 'dest')
        os.mkdir(self.src_dir)
        os.mkdir(self.dest_dir)
        for i in range(1, 4):
            with open(os.path.join(self.src_dir, 'f%d.txt' % i), 'w') as fh:
                fh.write('file %d\n' % i)

        self.gphome = os.path.join(self.temp_dir.name, 'gphome')
        os.mkdir(self.gphome)
        with open(os.path.join(self.gphome, 'cloudberry-env.sh'), 'w'):
            pass

        self.logfile_path = os.path.join(self.temp_dir.name, 'gpdirtableload.log')

        env_patch = mock.patch.dict(os.environ, {'GPHOME': self.gphome})
        env_patch.start()
        self.addCleanup(env_patch.stop)
        if 'GPHOME_LOADERS' in os.environ:
            saved = os.environ.pop('GPHOME_LOADERS')
            self.addCleanup(os.environ.__setitem__, 'GPHOME_LOADERS', saved)

    def _make_loader(self, extra_args, mode='upload', tasks=1):
        input_path = self.src_dir if mode == 'upload' else 'd'
        dest_path = 'd' if mode == 'upload' else self.dest_dir
        argv = [
            'gpdirtableload',
            '-d', 'dtltest',
            '--mode', mode,
            '--input-file', input_path,
            '--match', 'regex',
            '--dest-path', dest_path,
            '--table', 'dt1',
            '--tasks', str(tasks),
            '--logfile', self.logfile_path,
        ] + extra_args
        with mock.patch.object(sys, 'argv', argv), \
                mock.patch.object(sys, 'stdout', new=io.StringIO()):
            loader = self.mod.gpdirtableload(argv[1:])
        self.addCleanup(loader.logfile.close)
        loader.options.password = 'unused'
        if mode == 'upload':
            loader.collectAllFiles()
        else:
            loader.allFilesToDownload = ['d/f1.txt', 'd/f2.txt', 'd/f3.txt']
            loader.numFiles = len(loader.allFilesToDownload)
        loader.confirmWorkers()
        return loader

    def _make_command_factory(self, behavior, commands):
        def factory(name, ctxt, cmdStr):
            cmd = _RecordingCommand(name=name, cmdStr=cmdStr, ctxt=ctxt, behavior=behavior)
            commands.append(cmd)
            return cmd
        return factory

    def _run_and_capture(self, fn):
        stdout = io.StringIO()
        with mock.patch.object(sys, 'stdout', new=stdout):
            fn()
        return stdout.getvalue()

    def test_stop_on_error_defaults_to_false(self):
        argv = ['gpdirtableload', '--dest-path', 'd']
        with mock.patch.object(sys, 'argv', argv):
            args, _ = self.mod.parseargs()
        self.assertIs(args.stop_on_error, False)

    def test_stop_on_error_flag_sets_true(self):
        argv = ['gpdirtableload', '--dest-path', 'd', '--stop-on-error']
        with mock.patch.object(sys, 'argv', argv):
            args, _ = self.mod.parseargs()
        self.assertIs(args.stop_on_error, True)

    def test_stop_on_error_rejects_value_argument(self):
        for val in ('true', 'false'):
            argv = ['gpdirtableload', '--dest-path', 'd', '--stop-on-error', val]
            with mock.patch.object(sys, 'argv', argv), \
                    mock.patch.object(sys, 'stderr', new=io.StringIO()):
                with self.assertRaises(SystemExit) as cm:
                    self.mod.parseargs()
            self.assertEqual(cm.exception.code, 2)

    def test_upload_with_stop_on_error_runs_commands_and_succeeds(self):
        loader = self._make_loader(['--stop-on-error'])
        executed = []
        commands = []

        def behavior(cmd):
            executed.append(cmd.cmdStr)
            return 0, ''

        with mock.patch.object(
            self.mod, 'Command', side_effect=self._make_command_factory(behavior, commands)
        ):
            self._run_and_capture(loader.startUploadFiles)

        self.assertEqual(len(executed), 3)
        self.assertEqual(loader.exitValue, 0)

    def test_upload_with_stop_on_error_stops_after_first_failure(self):
        loader = self._make_loader(['--stop-on-error'], tasks=1)
        executed = []
        commands = []

        def behavior(cmd):
            executed.append(cmd.cmdStr)
            return 1, 'upload failed'

        with mock.patch.object(
            self.mod, 'Command', side_effect=self._make_command_factory(behavior, commands)
        ):
            with self.assertRaises(SystemExit) as cm:
                self._run_and_capture(loader.startUploadFiles)

        self.assertEqual(cm.exception.code, 2)
        self.assertEqual(len(executed), 1)
        self.assertEqual(loader.exitValue, 2)

    def test_upload_without_stop_on_error_runs_all_files_on_failure(self):
        loader = self._make_loader([], tasks=1)
        executed = []
        commands = []

        def behavior(cmd):
            executed.append(cmd.cmdStr)
            if len(executed) == 1:
                return 1, 'upload failed'
            return 0, ''

        with mock.patch.object(
            self.mod, 'Command', side_effect=self._make_command_factory(behavior, commands)
        ):
            with self.assertRaises(SystemExit) as cm:
                self._run_and_capture(loader.startUploadFiles)

        self.assertEqual(cm.exception.code, 2)
        self.assertEqual(len(executed), 3)
        self.assertEqual(loader.exitValue, 2)

    def test_upload_with_stop_on_error_halts_inflight_workers_on_failure(self):
        loader = self._make_loader(['--stop-on-error'], tasks=2)
        lock = threading.Lock()
        started = []
        second_started = threading.Event()
        release_second = threading.Event()
        commands = []

        def behavior(cmd):
            with lock:
                idx = len(started)
                started.append(cmd)
            if idx == 0:
                second_started.wait(timeout=5)
                return 1, 'first failed'
            if idx == 1:
                cmd.on_interrupt = release_second.set
                second_started.set()
                release_second.wait(timeout=5)
                return 1, 'interrupted'
            return 0, ''

        try:
            with mock.patch.object(
                self.mod, 'Command', side_effect=self._make_command_factory(behavior, commands)
            ):
                with self.assertRaises(SystemExit) as cm:
                    self._run_and_capture(loader.startUploadFiles)
        finally:
            second_started.set()
            release_second.set()

        self.assertEqual(cm.exception.code, 2)
        self.assertEqual(len(started), 2)
        self.assertTrue(started[1].interrupted)
        self.assertTrue(started[1].canceled)

    def test_download_with_stop_on_error_runs_commands_and_succeeds(self):
        loader = self._make_loader(['--stop-on-error'], mode='download')
        executed = []
        commands = []

        def behavior(cmd):
            executed.append(cmd.cmdStr)
            return 0, ''

        with mock.patch.object(
            self.mod, 'Command', side_effect=self._make_command_factory(behavior, commands)
        ):
            self._run_and_capture(loader.startDownloadFiles)

        self.assertEqual(len(executed), 3)
        self.assertEqual(loader.exitValue, 0)

    def test_download_with_stop_on_error_stops_after_first_failure(self):
        loader = self._make_loader(['--stop-on-error'], mode='download', tasks=1)
        executed = []
        commands = []

        def behavior(cmd):
            executed.append(cmd.cmdStr)
            return 1, 'download failed'

        with mock.patch.object(
            self.mod, 'Command', side_effect=self._make_command_factory(behavior, commands)
        ):
            with self.assertRaises(SystemExit) as cm:
                self._run_and_capture(loader.startDownloadFiles)

        self.assertEqual(cm.exception.code, 2)
        self.assertEqual(len(executed), 1)
        self.assertEqual(loader.exitValue, 2)

    def test_download_without_stop_on_error_runs_all_files_on_failure(self):
        loader = self._make_loader([], mode='download', tasks=1)
        executed = []
        commands = []

        def behavior(cmd):
            executed.append(cmd.cmdStr)
            if len(executed) == 1:
                return 1, 'download failed'
            return 0, ''

        with mock.patch.object(
            self.mod, 'Command', side_effect=self._make_command_factory(behavior, commands)
        ):
            with self.assertRaises(SystemExit) as cm:
                self._run_and_capture(loader.startDownloadFiles)

        self.assertEqual(cm.exception.code, 2)
        self.assertEqual(len(executed), 3)
        self.assertEqual(loader.exitValue, 2)


if __name__ == '__main__':
    unittest.main()
