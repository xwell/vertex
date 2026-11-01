import fcntl
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest
from unittest.mock import patch

from collector import atomic_json, Store
from replay import replay, run_worker
import replay_status as health
from test_collector import CONFIG, TARGET, HASH, result, torrent


class ReplayRuntimeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.store = Store(self.root / 'test.sqlite', CONFIG)
        self.code = "(function(){const config = {};\n    // CONFIG_END\nreturn function(md,t){};})()"
        self.store.db.execute('INSERT INTO policies VALUES(?,?,?,?,?,?,?,?,?)',
            ('p', 'test', 1000, 'test-build', 'delete', '{}', self.code, '[]', '{"deleteCron":"*/20 * * * * *"}'))
        self.store.set_meta('policy:test', 'p')
        for i in range(5):
            self.store.record(TARGET, result(1000 + i * 10, {HASH: torrent()}, full=i == 0))
        self.store.db.commit()

    def tearDown(self):
        self.store.db.close()
        self.tmp.cleanup()

    def replay(self, **kwargs):
        return replay(self.store.db, 1000, 1040, ['baseline', 'fast90'], {'test': 'test'},
                      {'test': '*/20 * * * * *'}, scratch_dir=self.root, **kwargs)

    def test_serial_single_context_jitless_preserves_variants_and_read_only(self):
        changes = self.store.db.total_changes
        progress = []
        r = self.replay(progress=lambda *v: progress.append(v))
        self.assertEqual([c['variant'] for c in r['clients']], ['baseline', 'fast90'])
        self.assertTrue(all(w['contexts'] == 1 and w['jitless'] for w in r['workerMetrics']))
        self.assertEqual(r['frames'], 5)
        self.assertEqual(r['execution']['concurrency'], 1)
        self.assertEqual(r['execution']['oldSpaceLimitMiB'], 128)
        self.assertEqual(r['execution']['semiSpaceLimitMiB'], 16)
        self.assertEqual(progress[-1][:2], (2, 2))
        self.assertEqual(self.store.db.total_changes, changes)
        self.assertFalse(list(self.root.glob('replay-work-*')))
        self.assertTrue(any('六小时' in c for c in r['caveats']))

    def test_worker_error_cleans_spool_and_does_not_return_partial_success(self):
        with patch('replay.run_worker', side_effect=TimeoutError('timeout')):
            with self.assertRaises(TimeoutError):
                self.replay()
        self.assertFalse(list(self.root.glob('replay-work-*')))

    def test_expired_total_budget_fails(self):
        with self.assertRaises(TimeoutError):
            self.replay(deadline=time.monotonic() - 1)

    def test_missing_client_checkpoint_is_not_success(self):
        with self.assertRaisesRegex(RuntimeError, 'checkpoints'):
            replay(self.store.db, 1000, 1040, ['baseline'], {'missing': 'missing'}, {})

    def test_future_checkpoints_not_used_for_empty_window(self):
        with self.assertRaisesRegex(RuntimeError, 'checkpoints'):
            replay(self.store.db, 0, 10, ['baseline'], {'test': 'test'}, {})

    def test_duplicate_variants_rejected(self):
        with self.assertRaises(ValueError):
            replay(self.store.db, 1000, 1040, ['baseline', 'baseline'], {'test': 'test'}, {})

    def input_file(self, code=None, complete=True):
        path = self.root / 'input.jsonl'
        header = {'type': 'header', 'from': 1000, 'to': 1040, 'variants': ['baseline'],
                  'aliases': {'test': '测试'}, 'fallbackCrons': {'test': '*/20 * * * * *'},
                  'policies': {'p': {'code': code or self.code, 'profile': {}, 'build': 'test', 'scheduling': {}}}}
        frame = {'clientId': 'test', 'policyId': 'p', 'pollId': 1, 'ts': 1000, 'full': True,
                 'frame': {'torrents': {HASH: torrent()}, 'removed': [], 'server': {}}}
        path.write_text(json.dumps(header, ensure_ascii=False) + '\n' + json.dumps(frame, ensure_ascii=False) + ('\n' if complete else ''))
        return path

    def test_worker_wall_deadline_kills_child(self):
        code = self.code.replace('function(md,t){}', 'function(md,t){while(true){}}')
        path = self.input_file(code)
        started = time.monotonic()
        with self.assertRaisesRegex(TimeoutError, 'worker'):
            run_worker(path, 'baseline', time.monotonic() + 5, worker_seconds=.1)
        self.assertLess(time.monotonic() - started, 3)

    def test_vm_watchdog_is_retained(self):
        code = self.code.replace('function(md,t){}', 'function(md,t){while(true){}}')
        with self.assertRaisesRegex(RuntimeError, 'Script execution timed out'):
            run_worker(self.input_file(code), 'baseline', time.monotonic() + 10)

    def test_truncated_input_does_not_publish_success(self):
        with self.assertRaisesRegex(RuntimeError, 'incomplete input'):
            run_worker(self.input_file(complete=False), 'baseline', time.monotonic() + 10)

    def test_chunked_unicode_input_matches_regular_file(self):
        path = self.input_file()
        text = path.read_text()
        command = ['/usr/bin/node', '--jitless', '--max-old-space-size=128',
                   str(Path(__file__).with_name('replay.cjs')), '--variant', 'baseline']
        with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
            data = text.encode()
            for i in range(0, len(data), 7):
                proc.stdin.write(data[i:i + 7])
                proc.stdin.flush()
            proc.stdin.close()
            proc.stdin = None
            output, errors = proc.communicate(timeout=10)
        self.assertEqual(proc.returncode, 0, errors)
        self.assertEqual(json.loads(output)['clients'], run_worker(path, 'baseline', time.monotonic() + 10)['clients'])


class ReplayStatusTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.directory = self.root / 'reports'
        self.directory.mkdir()

    def tearDown(self):
        self.tmp.cleanup()

    def begin(self):
        with patch.dict(os.environ, {'INVOCATION_ID': 'test-invocation'}):
            return health.begin(self.directory, 0, 100, 540, now=100)

    def test_failed_attempt_invalidates_latest_but_keeps_legacy_success(self):
        old = {'to': 50, 'clients': [{'old': True}]}
        atomic_json(self.directory / 'replay-latest.json', old)
        status = self.begin()
        self.assertEqual(health.load(self.directory / 'replay-latest.json')['clients'], [])
        health.fail(self.directory, status, '<script>unsafe</script>', now=120)
        self.assertEqual(health.load(self.directory / 'replay-latest.json')['status'], 'failed')
        self.assertEqual(health.load(self.directory / 'replay-last-success.json'), old)
        self.assertIn('&lt;script&gt;unsafe&lt;/script&gt;', (self.directory / 'replay-status.html').read_text())

    def test_success_has_expiry_and_stale_classification(self):
        status = self.begin()
        health.progress(self.directory, status, 1, 1)
        health.succeed(self.directory, status, {'from': 0, 'to': 100, 'clients': []}, 'replay-test.json', now=120)
        self.assertEqual(health.status_for_report(self.directory, 121)['status'], 'success')
        self.assertEqual(health.status_for_report(self.directory, 10000)['status'], 'stale')
        self.assertEqual(health.load(self.directory / 'replay-latest.json')['validUntil'], 7300)

    def test_deadline_and_systemd_oom_are_explicit(self):
        self.begin()
        work = self.root / 'replay-work-orphan'
        work.mkdir()
        self.assertEqual(health.status_for_report(self.directory, 641)['status'], 'interrupted')
        health.finalize(self.directory, 'oom-kill', 'test-invocation')
        status = health.load(self.directory / 'replay-status.json')
        self.assertEqual(status['status'], 'failed')
        self.assertIn('oom-kill', status['error'])
        self.assertFalse(work.exists())

    def test_finalize_does_not_clobber_other_invocation_or_active_lock(self):
        self.begin()
        health.finalize(self.directory, 'timeout', 'other')
        self.assertEqual(health.load(self.directory / 'replay-status.json')['status'], 'running')
        with (self.root / 'replay.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            health.finalize(self.directory, 'timeout', 'test-invocation')
        self.assertEqual(health.load(self.directory / 'replay-status.json')['status'], 'running')

    def test_cli_duplicate_lock_does_not_change_active_status(self):
        before = self.begin().copy()
        config = self.root / 'config.json'
        config.write_text(json.dumps({'state_dir': str(self.root)}))
        with (self.root / 'replay.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            completed = subprocess.run(['/usr/bin/python3', str(Path(__file__).with_name('replay.py')),
                '--config', str(config)], capture_output=True, text=True, timeout=5)
        self.assertNotEqual(completed.returncode, 0)
        self.assertIn('another replay', completed.stderr)
        self.assertEqual(health.load(self.directory / 'replay-status.json'), before)

    def test_finalize_keeps_success(self):
        status = self.begin()
        health.progress(self.directory, status, 1, 1)
        health.succeed(self.directory, status, {'from': 0, 'to': 100, 'clients': []}, 'replay-test.json', now=120)
        health.finalize(self.directory, 'success', 'test-invocation')
        self.assertEqual(health.load(self.directory / 'replay-status.json')['status'], 'success')
        self.assertEqual(health.load(self.directory / 'replay-latest.json')['status'], 'success')

    def test_report_links_live_status_and_escapes_status_snapshot(self):
        from report import render_html
        page = render_html({'generatedAt': 100, 'clients': [],
            'offlineReplay': {'status': 'failed', 'error': '<img src=x onerror=alert(1)>'}})
        self.assertIn('replay-status.html', page)
        self.assertIn('生成时快照', page)
        self.assertIn('failed', page)
        self.assertNotIn('<img', page)

    def test_missing_invalid_and_legacy_status_not_assumed_healthy(self):
        self.assertEqual(health.status_for_report(self.directory, 100)['status'], 'missing')
        (self.directory / 'replay-status.json').write_text('broken')
        self.assertEqual(health.status_for_report(self.directory, 100)['status'], 'missing')
        atomic_json(self.directory / 'replay-latest.json', {'to': 10, 'clients': []})
        self.assertEqual(health.status_for_report(self.directory, 100)['status'], 'unverified-legacy')


if __name__ == '__main__':
    unittest.main()
