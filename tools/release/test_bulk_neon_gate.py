"""Offline checks for the Neon release gate's evidence and branch custody."""
import io
import json
import multiprocessing
import sys
import subprocess
import tempfile
import unittest
import xml.etree.ElementTree as ET
from contextlib import ExitStack, redirect_stdout
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

import bulk_neon_gate as gate


def write_suite(folder, name, methods, filename=None):
    suite = ET.Element('testsuite', name=name, tests=str(len(methods)), errors='0', failures='0', skipped='0')
    for method in methods:
        ET.SubElement(suite, 'testcase', classname=name, name=method)
    path = folder / ('TEST-' + (filename or name) + '.xml')
    ET.ElementTree(suite).write(path)
    return path


class SurefireEvidenceTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        self.inventory = {'bulk.StoreTest': ['reserve', 'replay'], 'bulk.JpaTest': ['rollback']}
        for name, methods in self.inventory.items():
            write_suite(self.folder, name, methods)

    def test_accepts_exact_suite_and_method_inventory_in_any_order(self):
        write_suite(self.folder, 'bulk.StoreTest', ['replay', 'reserve'])
        actual = gate.verify_reports(self.folder, self.inventory)
        self.assertEqual(actual, {k: sorted(v) for k, v in self.inventory.items()})

    def test_rejects_missing_foreign_and_duplicate_methods(self):
        for methods in (['reserve'], ['reserve', 'foreign'], ['reserve', 'reserve']):
            with self.subTest(methods=methods):
                write_suite(self.folder, 'bulk.StoreTest', methods)
                with self.assertRaises(gate.GateError):
                    gate.verify_reports(self.folder, self.inventory)

    def test_rejects_absent_unexpected_and_duplicated_suite(self):
        for name in ('bulk.ForeignTest', 'bulk.StoreTest'):
            with self.subTest(name=name):
                extra = write_suite(self.folder, name, ['reserve', 'replay'], 'extra')
                with self.assertRaises(gate.GateError):
                    gate.verify_reports(self.folder, self.inventory)
                extra.unlink()
        (self.folder / 'TEST-bulk.JpaTest.xml').unlink()
        with self.assertRaises(gate.GateError):
            gate.verify_reports(self.folder, self.inventory)

    def test_rejects_nonzero_counters_and_bad_case_even_if_summary_claims_success(self):
        for marker in ('skipped', 'failure', 'error', 'classname', 'tests', 'failures', 'errors', 'suite-skipped'):
            with self.subTest(marker=marker):
                path = write_suite(self.folder, 'bulk.JpaTest', ['rollback'])
                xml = ET.parse(path)
                suite = xml.getroot()
                case = suite.find('testcase')
                if marker in ('skipped', 'failure', 'error'):
                    ET.SubElement(case, marker)
                elif marker == 'classname':
                    case.set('classname', 'bulk.Other')
                else:
                    suite.set(marker.removeprefix('suite-'), '2')
                xml.write(path)
                with self.assertRaises(gate.GateError):
                    gate.verify_reports(self.folder, self.inventory)


class BranchLookupTests(unittest.TestCase):
    def test_neon_cli_receives_one_parseable_body_argument(self):
        body = {'branch': {'name': 'bulk-test'}}
        with mock.patch.object(gate.subprocess, 'run', return_value=subprocess.CompletedProcess([], 0, '{}', '')) as run:
            gate.api('/projects/p/branches', 'POST', body)
        args = run.call_args.args[0]
        self.assertEqual(json.loads(args[args.index('--data') + 1]), body)

    def test_definitive_create_rejection_is_distinct_from_transport_failure(self):
        for output, error in [('HTTP 403 Forbidden\n\n{}', gate.CreateRejected),
                              ('HTTP 500 Server Error\n\n{}', gate.GateError),
                              ('', gate.GateError)]:
            with mock.patch.object(gate.subprocess, 'run', return_value=subprocess.CompletedProcess([], 1, output, '')), self.subTest(output=output):
                with self.assertRaises(gate.GateError) as raised:
                    gate.api('/projects/p/branches', 'POST', {})
                self.assertIs(type(raised.exception), error)

    def test_only_an_explicit_http_404_proves_absence(self):
        for exit_code, output in ((1, 'HTTP 403 Forbidden\n\n{}'), (1, 'HTTP 429 Too Many Requests\n\n{}'),
                                  (1, 'HTTP 500 Internal Server Error\n\n{}'), (1, 'request failed'),
                                  (1, 'HTTP 200 OK\n\n{"branch":{"id":"br-x"}}')):
            with self.subTest(exit_code=exit_code, response=output):
                with mock.patch.object(gate.subprocess, 'run', return_value=subprocess.CompletedProcess([], exit_code, output, '')):
                    with self.assertRaises(gate.GateError):
                        gate.branch_by_id('/projects/p', 'br-x')
        for exit_code, output, expected in ((1, 'HTTP 404 Not Found\n\n{}', None),
                                             (0, 'HTTP 200 OK\ncontent-type: application/json\n\n{"branch":{"id":"br-x"}}',
                                              {'id': 'br-x'})):
            with mock.patch.object(gate.subprocess, 'run', return_value=subprocess.CompletedProcess([], exit_code, output, '')):
                self.assertEqual(gate.branch_by_id('/projects/p', 'br-x'), expected)

    def test_windows_executable_resolution_and_runtime_env_allowlist(self):
        with tempfile.TemporaryDirectory() as tmp:
            bin_dir = Path(tmp)
            neon_cmd = bin_dir / 'neon.CMD'
            neon_cmd.write_text('@ECHO off\n')
            node_exe = bin_dir / 'node.exe'
            node_exe.write_bytes(b'')
            cli_js = bin_dir / 'node_modules' / 'neon' / 'dist' / 'cli.js'
            cli_js.parent.mkdir(parents=True)
            cli_js.write_text('// cli\n')
            with mock.patch.object(gate.os, 'name', 'nt'), \
                 mock.patch.object(gate.shutil, 'which', return_value=str(neon_cmd)):
                with mock.patch.object(gate.subprocess, 'run', return_value=subprocess.CompletedProcess([], 0, '{}', '')) as run:
                    gate.api('/projects/p/branches?search=a&limit=100', 'GET')
                self.assertEqual(run.call_args.args[0][:2], [str(node_exe), str(cli_js)])
                with mock.patch.object(gate.subprocess, 'run', return_value=subprocess.CompletedProcess([], 0, 'HTTP 200 OK\n\n{"branch":{"id":"br-x"}}', '')) as run:
                    gate.branch_by_id('/projects/p', 'br-x')
                self.assertEqual(run.call_args.args[0][:2], [str(node_exe), str(cli_js)])

        fake_proc = mock.Mock()
        fake_proc.stdout = iter([])
        fake_proc.wait.return_value = 0
        fake_proc.poll.return_value = 0
        fake_env = {
            'PATH': 'C:\\Windows\\System32',
            'SystemRoot': 'C:\\Windows',
            'COMSPEC': 'C:\\Windows\\System32\\cmd.exe',
            'USERPROFILE': 'C:\\Users\\runner',
            'TEMP': 'C:\\Temp',
            'NEON_API_KEY': 'secret-neon',
            'GH_TOKEN': 'secret-gh',
            'CENTRAL_TOKEN_PASS': 'secret-central',
        }
        with mock.patch.object(gate.os, 'name', 'nt'), \
             mock.patch.dict(gate.os.environ, fake_env, clear=True), \
             mock.patch.object(gate.shutil, 'which', return_value='C:\\maven\\mvn.CMD'), \
             mock.patch.object(gate.subprocess, 'Popen', return_value=fake_proc) as popen:
            gate.run_suite({'BULK_NEON_OWNER_PASSWORD': 'pw1', 'BULK_NEON_RUNTIME_PASSWORD': 'pw2'})
        self.assertEqual(popen.call_args.args[0][0], 'C:\\maven\\mvn.CMD')
        passed_env = {key.upper(): value for key, value in popen.call_args.kwargs['env'].items()}
        for expected_key in ('SYSTEMROOT', 'COMSPEC', 'USERPROFILE', 'TEMP', 'PATH'):
            self.assertIn(expected_key, passed_env)
        for forbidden_key in ('NEON_API_KEY', 'GH_TOKEN', 'CENTRAL_TOKEN_PASS'):
            self.assertNotIn(forbidden_key, passed_env)


class ChildCustodyTests(unittest.TestCase):
    def setUp(self):
        self.row = dict(id='br-child', project_id='p', parent_id='br-parent', name='gate-unique',
                        default=False, protected=False)
        self.branch = self.row.copy()
        self.endpoints = [{'branch_id': 'br-other'}, {'branch_id': 'br-child'}]
        sandbox = ExitStack()
        self.addCleanup(sandbox.close)
        sandbox.enter_context(mock.patch.object(gate.time, 'sleep'))
        sandbox.enter_context(mock.patch.object(gate, 'locate_child', side_effect=self.by_name))
        sandbox.enter_context(mock.patch.object(gate, 'branch_by_id', side_effect=self.by_id, create=True))
        self.api = sandbox.enter_context(mock.patch.object(gate, 'api', side_effect=self.request))

    def by_name(self, base, name):
        return self.branch if self.branch and self.branch['name'] == name else None

    def by_id(self, base, child_id):
        return self.branch if self.branch and self.branch['id'] == child_id else None

    def request(self, path, method='GET', body=None):
        if method == 'DELETE' and self.branch and path == '/projects/p/branches/' + self.branch['id']:
            self.branch = None
            self.endpoints = [row for row in self.endpoints if row['branch_id'] != 'br-child']
            return {}
        if method == 'GET' and path == '/projects/p/endpoints':
            return {'endpoints': self.endpoints}
        raise AssertionError((path, method))

    def cleanup_child(self, child_id='br-child'):
        return gate.remove_child('/projects/p', 'p', 'br-parent', 'gate-unique', child_id)

    def test_recovers_exact_child_after_lost_create_reply_and_attests_removal(self):
        result = self.cleanup_child(child_id=None)
        self.assertTrue(result['branch_absent'] and result['endpoints_absent'])
        self.assertEqual(self.endpoints, [{'branch_id': 'br-other'}])
        self.assertIsNone(self.branch)

    def test_recovers_delayed_create_and_never_certifies_cleanup_without_child_identity(self):
        with mock.patch.object(gate, 'locate_child', side_effect=[None, self.row]):
            result = self.cleanup_child(child_id=None)
        self.assertTrue(result['branch_absent'] and result['endpoints_absent'])
        self.assertIsNone(self.branch)
        with mock.patch.object(gate, 'locate_child', return_value=None):
            with self.assertRaises(gate.GateError):
                self.cleanup_child(child_id=None)

    def test_refuses_substituted_default_protected_and_moved_branches(self):
        for change in ({'id': 'br-other'}, {'parent_id': 'br-other'}, {'project_id': 'other'},
                       {'default': True}, {'protected': True}, {'id': 'br-parent'}):
            with self.subTest(change=change):
                self.branch = dict(self.row, **change)
                with self.assertRaises(gate.GateError):
                    self.cleanup_child()
                self.assertFalse(any(len(c.args) >= 2 and c.args[1] == 'DELETE' for c in self.api.call_args_list))
                self.api.reset_mock()

    def test_different_name_is_not_proof_that_the_recorded_id_is_absent(self):
        self.branch['name'] = 'renamed-child'
        self.endpoints.clear()
        with self.assertRaises(gate.GateError):
            self.cleanup_child()
        self.assertIsNotNone(self.branch)

    def test_residual_endpoint_blocks_cleanup_receipt(self):
        self.branch = None
        with self.assertRaises(gate.GateError):
            self.cleanup_child()


def hold_checkout_in_separate_process(intent, ready, finish):
    gate.INTENT = intent
    with gate.checkout_custody():
        ready.set()
        finish.wait(30)


class CheckoutCustodyTests(unittest.TestCase):
    def test_run_and_recovery_contend_before_any_write_and_recover_after_process_death(self):
        context = multiprocessing.get_context('spawn')
        ready, finish = context.Event(), context.Event()
        with tempfile.TemporaryDirectory() as tmp:
            intent = Path(tmp) / 'artifacts/bulk-neon-intent.json'
            receipt = Path(tmp) / 'target/bulk-neon-gate.json'
            intent.parent.mkdir()
            receipt.parent.mkdir()
            intent.write_text('{"cleanup":{"branch_absent":true,"endpoints_absent":true}}')
            receipt.write_text('original receipt')
            original = (intent.read_bytes(), receipt.read_bytes())
            holder = context.Process(target=hold_checkout_in_separate_process, args=(intent, ready, finish))
            holder.start()
            try:
                self.assertTrue(ready.wait(10), 'Child failed to acquire checkout custody')
                with mock.patch.object(gate, 'INTENT', intent), mock.patch.object(gate, 'RECEIPT', receipt):
                    for contender in (gate.run, gate.recover_cleanup):
                        with self.subTest(command=contender.__name__), self.assertRaisesRegex(gate.GateError, 'owns this checkout'):
                            contender()
                        self.assertEqual(original, (intent.read_bytes(), receipt.read_bytes()))
                    holder.kill()
                    holder.join(10)
                    self.assertFalse(holder.is_alive())
                    gate.recover_cleanup()
                    self.assertEqual(original, (intent.read_bytes(), receipt.read_bytes()))
            finally:
                if holder.is_alive():
                    holder.kill()
                    holder.join(10)
                holder.close()


class GateReceiptTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        root = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.stack.enter_context(redirect_stdout(io.StringIO()))
        self.receipt = root / 'target/bulk-neon-gate.json'
        self.intent = root / 'artifacts/bulk-neon-intent.json'
        self.reports = root / 'target/surefire-neon-reports'
        self.reports.mkdir(parents=True)
        self.inventory = {'example.StoreTest': ['roundTrip']}
        inventory_path = root / 'inventory.json'
        inventory_path.write_text(json.dumps(self.inventory))
        write_suite(self.reports, 'example.StoreTest', ['roundTrip'])
        for key, value in {'ROOT': root, 'RECEIPT': self.receipt, 'INTENT': self.intent, 'INVENTORY': inventory_path}.items():
            self.stack.enter_context(mock.patch.object(gate, key, value))
        self.stack.enter_context(mock.patch.dict(gate.os.environ, {'BULK_NEON_PROJECT_ID': 'p',
                 'BULK_NEON_PARENT_ID': 'br-parent', 'BULK_NEON_EXPECTED_SHA': 'a' * 40}, clear=True))
        self.stack.enter_context(mock.patch.dict(sys.modules, {'psycopg': mock.Mock()}))
        self.check_source = self.replace('check_source', return_value=('a' * 40, 'b' * 40))
        self.replace('api', side_effect=self.request)
        self.replace('locate_child', return_value=None)
        self.replace('database_environment', return_value={'BULK_NEON_OWNER_PASSWORD': 'fixture-private-password'})
        self.run_suite = self.replace('run_suite')
        self.remove = self.replace('remove_child', return_value={'branch_absent': True, 'endpoints_absent': True})

    def replace(self, method, **kwargs):
        return self.stack.enter_context(mock.patch.object(gate, method, **kwargs))

    def request(self, path, method='GET', body=None):
        if path == '/projects/p':
            return {'project': {'pg_version': 17}}
        if path.endswith('/branches/br-parent'):
            return {'branch': dict(id='br-parent', project_id='p', expires_at=None)}
        if path.endswith('/branches') and method == 'POST':
            intent = json.loads(self.intent.read_text())
            self.assertEqual((intent['parent_id'], intent['name']), ('br-parent', body['branch']['name']))
            self.assertFalse(intent['cleanup']['branch_absent'])
            self.child = dict(body['branch'], id='br-child', project_id='p', default=False, protected=False)
            return {'branch': self.child}
        if path.endswith('/branches/br-child'):
            return {'branch': self.child}
        if path.endswith('/endpoints'):
            return {'endpoints': [dict(id='ep-child', branch_id='br-child', type='read_write',
                                       host='ep-child.region.neon.tech')]}
        raise AssertionError((path, method))

    def test_receipt_binds_commit_tree_test_names_and_cleanup(self):
        gate.run()
        raw = self.receipt.read_text()
        receipt = json.loads(raw)
        self.assertEqual(receipt['status'], 'passed')
        self.assertEqual((receipt['commit'], receipt['tree']), ('a' * 40, 'b' * 40))
        self.assertEqual(receipt['tests'], self.inventory)
        self.assertEqual(receipt['test_counts'], {'tests': 1, 'skipped': 0, 'errors': 0, 'failures': 0})
        self.assertEqual(receipt['cleanup'], {'branch_absent': True, 'endpoints_absent': True})
        self.assertEqual((receipt['parent_id'], receipt['branch_id'], receipt['endpoint_id']),
                         ('br-parent', 'br-child', 'ep-child'))
        self.assertNotIn('fixture-private-password', raw)

    def test_expires_after_passing_tests_and_cleanup(self):
        start = datetime(2026, 11, 28, tzinfo=timezone.utc)
        expiry = start + timedelta(minutes=90)
        finished = expiry + timedelta(microseconds=1)
        with mock.patch.object(gate, 'utcnow', side_effect=[start, start, finished]):
            with self.assertRaisesRegex(gate.GateError, 'assigned child TTL'):
                gate.run()
        receipt = json.loads(self.receipt.read_text())
        self.assertEqual(receipt, json.loads(self.intent.read_text()))
        self.assertEqual(receipt['status'], 'failed')
        self.assertEqual(receipt['tests'], self.inventory)
        self.assertEqual(receipt['finished_utc'], finished.isoformat())
        self.assertEqual(receipt['cleanup'], {'branch_absent': True, 'endpoints_absent': True})
        self.remove.assert_called_once()

    def test_exact_ttl_boundary_matches_pre_tag_verification(self):
        start = datetime(2026, 11, 28, tzinfo=timezone.utc)
        with mock.patch.object(gate, 'utcnow', side_effect=[start, start, start + timedelta(minutes=90)]):
            gate.run()
        self.assertEqual(json.loads(self.receipt.read_text())['status'], 'passed')

    def test_revokes_old_receipt_on_preflight_failure(self):
        self.receipt.write_text('{"status":"passed","commit":"old"}')
        self.check_source.side_effect = gate.GateError('dirty checkout')
        with self.assertRaises(gate.GateError):
            gate.run()
        self.assertFalse(self.receipt.exists() and json.loads(self.receipt.read_text()).get('status') == 'passed')
        self.run_suite.assert_not_called()

    def test_runner_failure_still_cleans_child_and_records_failure(self):
        self.run_suite.side_effect = gate.GateError('suite failed')
        with self.assertRaises(gate.GateError):
            gate.run()
        receipt = json.loads(self.receipt.read_text())
        self.assertEqual(receipt['status'], 'failed')
        self.assertTrue(receipt['cleanup']['branch_absent'])
        self.remove.assert_called_once()
        self.assertNotIn('tests', receipt)

    def test_source_change_after_maven_keeps_passing_reports_but_rejects_receipt(self):
        self.check_source.side_effect = [('a' * 40, 'b' * 40), gate.GateError('source changed')]
        with self.assertRaises(gate.GateError):
            gate.run()
        receipt = json.loads(self.receipt.read_text())
        self.assertEqual(receipt['tests'], self.inventory)
        self.assertEqual(receipt['status'], 'failed')
        self.assertTrue(receipt['cleanup']['endpoints_absent'])

    def test_unresolved_custody_blocks_new_run_until_recovery_of_the_same_child(self):
        gate.run()
        record = json.loads(self.intent.read_text())
        record.update(status='failed', cleanup={'endpoints_absent': False, 'branch_absent': False})
        self.intent.write_text(json.dumps(record))
        self.remove.reset_mock()
        with self.assertRaises(gate.GateError):
            gate.run()
        self.remove.assert_not_called()
        with mock.patch.dict(gate.os.environ, {'BULK_NEON_PARENT_ID': 'br-different'}):
            with self.assertRaises(gate.GateError):
                gate.recover_cleanup()
        self.remove.assert_not_called()
        gate.recover_cleanup()
        self.remove.assert_called_once_with('/projects/p', 'p', 'br-parent', record['name'], 'br-child')
        updated = json.loads(self.receipt.read_text())
        self.assertEqual(updated, json.loads(self.intent.read_text()))
        self.assertEqual(updated['status'], 'failed')
        self.assertTrue(updated['cleanup']['branch_absent'] and updated['cleanup']['endpoints_absent'])
        gate.recover_cleanup()
        self.remove.assert_called_once()

    def test_complete_reports_cannot_turn_failed_cleanup_into_a_pass(self):
        self.remove.side_effect = gate.GateError('cleanup unconfirmed')
        with self.assertRaises(gate.GateError):
            gate.run()
        receipt = json.loads(self.receipt.read_text())
        self.assertEqual(receipt['tests'], self.inventory)
        self.assertEqual(receipt['status'], 'failed')
        self.assertFalse(receipt['cleanup']['branch_absent'])


if __name__ == '__main__':
    unittest.main()
