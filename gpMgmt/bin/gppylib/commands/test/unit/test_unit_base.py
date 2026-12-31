#!/usr/bin/env python3
#
# Copyright (c) Greenplum Inc 2012. All Rights Reserved.
#

import os
import tempfile
import unittest
from mock import call, Mock, patch, ANY
from gppylib.commands.base import Command, CommandResult, WorkerPool, RemoteExecutionContext, GPHOME, LocalExecutionContext


class WorkerPoolTestCase(unittest.TestCase):

    def tearDown(self):
        Command.propagate_env_map.clear()

    def test_RemoteExecutionContext_uses_default_gphome(self):
        self.subject = RemoteExecutionContext("myhost", "my_stdin")
        cmd = Command("dummy name", "echo 'foo'")
        self.subject.execute(cmd)
        self.assertIn(". %s/cloudberry-env.sh;" % GPHOME, cmd.cmdStr)

    def test_RemoteExecutionContext_uses_provided_gphome_when_set(self):
        self.subject = RemoteExecutionContext(targetHost="myhost", stdin="my_stdin", gphome="other/gphome")
        cmd = Command("dummy name", "echo 'foo'")
        self.subject.execute(cmd)
        self.assertIn(". other/gphome/cloudberry-env.sh;", cmd.cmdStr)

    def test_LocalExecutionContext_uses_no_environment(self):
        self.subject = LocalExecutionContext(None)
        cmd = Command('test', cmdStr='ls /tmp')
        self.subject.execute(cmd)
        self.assertEqual("ls /tmp", cmd.cmdStr)

    def test_LocalExecutionContext_uses_ampersand(self):
        self.subject = LocalExecutionContext(None)
        cmd = Command('test', cmdStr='ls /tmp')
        cmd.propagate_env_map['foo'] = 1
        self.subject.execute(cmd)
        self.assertEqual("foo=1 && ls /tmp", cmd.cmdStr)

    def test_LocalExecutionContext_uses_ampersand_multiple(self):
        self.subject = LocalExecutionContext(None)
        cmd = Command('test', cmdStr='ls /tmp')
        cmd.propagate_env_map['foo'] = 1
        cmd.propagate_env_map['bar'] = 1
        self.subject.execute(cmd)
        self.assertEqual("bar=1 && foo=1 && ls /tmp", cmd.cmdStr)

    def test_RemoteExecutionContext_uses_ampersand_multiple(self):
        self.subject = RemoteExecutionContext('localhost', None, 'gphome')
        cmd = Command('test', cmdStr='ls /tmp')
        cmd.propagate_env_map['foo'] = 1
        cmd.propagate_env_map['bar'] = 1
        self.subject.execute(cmd)
        self.assertEqual("bar=1 && foo=1 && ssh -o StrictHostKeyChecking=no -o ServerAliveInterval=60 localhost "
                          "\". gphome/cloudberry-env.sh; bar=1 && foo=1 && ls /tmp\"", cmd.cmdStr)

    def run_with_fake_ssh(self, stderr, rc=255, refusals=1, on_sleep=None):
        """
        Run a remote command with an ssh that fails the first `refusals` times
        and then connects.  Return the command and the number of ssh calls.
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            with open(os.path.join(tmpdir, 'stderr'), 'w', newline='') as f:
                f.write(stderr)
            ssh = os.path.join(tmpdir, 'ssh')
            with open(ssh, 'w') as f:
                f.write('#!/bin/bash\n'
                        'cd "%s"\n'
                        'echo >> calls\n'
                        'if [ $(wc -l < calls) -le %d ]; then\n'
                        '  cat stderr >&2\n'
                        '  exit %d\n'
                        'fi\n'
                        'echo connected\n' % (tmpdir, refusals, rc))
            os.chmod(ssh, 0o755)
            cmd = Command('test', cmdStr='ls /tmp')
            context = RemoteExecutionContext('myhost', None, 'gphome')
            with patch.dict(os.environ, {'PATH': tmpdir + os.pathsep + os.environ['PATH']}), \
                    patch('gppylib.commands.base.time.sleep',
                          side_effect=lambda _: on_sleep and on_sleep(context)):
                context.execute(cmd)
            # Each attempt must wait for its command to finish.
            self.assertIsNotNone(context.proc.returncode)
            with open(os.path.join(tmpdir, 'calls')) as f:
                return cmd, len(f.readlines())

    # stderr of ssh when sshd drops the connection because of MaxStartups
    REFUSED = [
        # OpenSSH 7
        'ssh_exchange_identification: Connection closed by remote host\r\n',
        # OpenSSH 8.0 (Rocky 8)
        'kex_exchange_identification: Connection closed by remote host\r\n',
        'kex_exchange_identification: read: Connection reset by peer\r\n',
        # OpenSSH 8.7 (Rocky 9)
        'kex_exchange_identification: Connection closed by remote host\r\n'
        'Connection closed by 10.0.0.1 port 22\r\n',
        'kex_exchange_identification: read: Connection reset by peer\r\n'
        'Connection reset by 10.0.0.1 port 22\r\n',
        # OpenSSH 9.9 (Rocky 9)
        'Connection closed by 10.0.0.1 port 22\r\n',
        'Connection closed by fe80::1%eth0 port 22\r\n',
    ]

    def test_RemoteExecutionContext_retries_refused_connection(self):
        for stderr in self.REFUSED:
            with self.subTest(stderr=stderr):
                cmd, calls = self.run_with_fake_ssh(stderr)
                self.assertEqual(2, calls)
                self.assertEqual(0, cmd.get_return_code())
                self.assertEqual('connected', cmd.get_stdout())

    def test_RemoteExecutionContext_gives_up_after_max_retries(self):
        cmd, calls = self.run_with_fake_ssh(self.REFUSED[0], refusals=100)
        self.assertEqual(11, calls)
        self.assertEqual(255, cmd.get_return_code())

    def test_RemoteExecutionContext_does_not_retry_other_failures(self):
        for stderr in [
            # The command may have started.
            'Connection to 10.0.0.1 closed by remote host.\r\n',
            'Connection reset by 10.0.0.1 port 22\r\n',
            'client_loop: send disconnect: Broken pipe\r\n',
            'some output\nConnection closed by 10.0.0.1 port 22\r\n',
            # A remote command that itself uses ssh.
            'Connection closed by 10.0.0.1 port 22\r\nrsync: connection unexpectedly closed\n',
            # Another attempt would not help.
            'ssh: connect to host myhost port 22: Connection refused\r\n',
            'gpadmin@myhost: Permission denied (publickey).\r\n',
            '',
        ]:
            with self.subTest(stderr=stderr):
                cmd, calls = self.run_with_fake_ssh(stderr)
                self.assertEqual(1, calls)
                self.assertEqual(255, cmd.get_return_code())

    def test_RemoteExecutionContext_does_not_retry_when_ssh_did_not_fail(self):
        cmd, calls = self.run_with_fake_ssh(self.REFUSED[0], rc=1)
        self.assertEqual(1, calls)

    def test_RemoteExecutionContext_does_not_retry_after_interrupt(self):
        cmd, calls = self.run_with_fake_ssh(self.REFUSED[0], on_sleep=lambda context: context.interrupt())
        self.assertEqual(1, calls)

    @patch('gppylib.commands.base.socket.gethostname', return_value='myhost')
    @patch('gppylib.commands.base.LocalExecutionContext.execute', autospec=True)
    def test_RemoteExecutionContext_does_not_retry_on_local_host(self, mock_execute, mock_hostname):
        # Without ssh, the message can only come from the command itself.
        mock_execute.side_effect = lambda context, cmd, **kwargs: cmd.set_results(
            CommandResult(255, b'', self.REFUSED[0].encode(), True, False))
        RemoteExecutionContext('myhost', None, 'gphome').execute(Command('test', cmdStr='ls /tmp'))
        self.assertEqual(1, mock_execute.call_count)
