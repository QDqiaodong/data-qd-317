"""Regression tests for the results=True rendezvous protocol.

The headline scenario drives real child processes (a replacement coordinator
and a SIGKILLed uploader) plus an in-process paused stream, matching the
deployment-coordinator handoff contract.
"""
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from rendezvous import (
    CHUNK_LIMIT,
    COMMITTED,
    MAX_CHUNKS,
    NOT_PUBLISHED,
    NOT_READY,
    RELEASED,
    STALE,
    TOTAL_LIMIT,
    WAITING,
    Rendezvous,
)

PROJECT = Path(__file__).resolve().parent
PY = sys.executable


def run_child(code, *args, timeout=60):
    return subprocess.run(
        [PY, '-B', '-c', code, *args], cwd=PROJECT,
        text=True, capture_output=True, timeout=timeout)


def wait_file(path, timeout=20):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if Path(path).exists():
            return Path(path).read_text()
        time.sleep(0.02)
    raise AssertionError('timed out waiting for %s' % path)


TAKEOVER_CODE = r'''
import sys
from rendezvous import Rendezvous
path, out = sys.argv[1], sys.argv[2]
g = Rendezvous(path, ['west', 'east'], results=True)
newgen = g.replace('west', 0)
rej = g.finish('west', 0, newgen, [b'before-arrival-must-not-count'])
with open(out, 'w') as f:
    f.write('%s|%s' % (newgen, rej))
'''

SUBMIT_WEST0_CODE = r'''
import sys
from rendezvous import Rendezvous
path, out = sys.argv[1], sys.argv[2]
g = Rendezvous(path, ['west', 'east'], results=True)
a = g.arrive('west', 0, 1)
chunks = [b'W0-' + bytes([0x41 + i]) * 4096 for i in range(8)]
f = g.finish('west', 0, 1, chunks)
with open(out, 'w') as fout:
    fout.write('%s|%s|%d' % (a, f, sum(len(c) for c in chunks)))
'''

KILL_UPLOAD_CODE = r'''
import os, sys, time
from rendezvous import Rendezvous
path, marker, gate = sys.argv[1], sys.argv[2], sys.argv[3]
g = Rendezvous(path, ['west', 'east'], results=True)
def chunks():
    for i in range(3):
        yield bytes([0x61 + i]) * (64 * 1024)
    with open(marker, 'w') as f:
        f.write('prefix-staged')
    for _ in range(600):
        if os.path.exists(gate):
            break
        time.sleep(0.05)
    yield b'after-gate-tail'
r = g.finish('west', 1, 1, chunks())
with open(marker + '.done', 'w') as f:
    f.write(r)
'''

RESUBMIT_WEST1_CODE = r'''
import sys
from rendezvous import Rendezvous
path, out = sys.argv[1], sys.argv[2]
g = Rendezvous(path, ['west', 'east'], results=True)
chunks = [bytes([0x77 + i % 5]) * (32 * 1024) for i in range(16)]
r = g.finish('west', 1, 1, chunks)
with open(out, 'w') as f:
    f.write('%s|%d' % (r, sum(len(c) for c in chunks)))
'''

EAST1_CODE = r'''
import sys
from rendezvous import Rendezvous
path = sys.argv[1]
g = Rendezvous(path, ['west', 'east'], results=True)
a = g.arrive('east', 1, 0)
r = g.finish('east', 1, 0, [b'east-phase1-' + b'E' * 8192])
print(a, r)
'''


class ResultsProtocolTests(unittest.TestCase):
    def setUp(self):
        self._temp = tempfile.TemporaryDirectory()
        self.temp = Path(self._temp.name)
        self.addCleanup(self._temp.cleanup)
        self.db = self.temp / 'group.db'

    def group(self, members=('west', 'east')):
        return Rendezvous(self.db, list(members), results=True)

    def test_arrival_waiting_released_and_state_shape(self):
        g = self.group()
        self.assertEqual(g.state(), (0, ()))
        self.assertEqual(g.arrive('west', 0, 0), WAITING)
        self.assertEqual(g.state(), (0, ('west',)))
        self.assertEqual(g.arrive('east', 0, 0), RELEASED)
        self.assertEqual(g.state(), (0, ('east', 'west')))
        # duplicate arrival does not change counts or return waiting again
        self.assertEqual(g.arrive('west', 0, 0), RELEASED)

    def test_replace_compares_generation_and_invalidates_uncommitted_arrival(self):
        g = self.group()
        g.arrive('west', 0, 0)
        g.arrive('east', 0, 0)
        self.assertEqual(g.replace('west', 5), STALE)
        self.assertEqual(g.replace('west', 0), 1)
        # wrong generation afterwards is stale and does not bump again
        self.assertEqual(g.replace('west', 0), STALE)
        self.assertEqual(g.replace('west', 1), 2)
        # the uncommitted seat's old arrival is gone; phase stays open/started
        self.assertEqual(g.state(), (0, ('east',)))
        # old generation arrivals and finishes are rejected as stale first
        self.assertEqual(g.arrive('west', 0, 1), STALE)
        self.assertEqual(g.finish('west', 0, 1, iter([b'x'])), STALE)

    def test_committed_seat_survives_other_seat_replacement(self):
        g = self.group()
        g.arrive('west', 0, 0)
        g.arrive('east', 0, 0)
        self.assertEqual(g.finish('east', 0, 0, [b'east-result']), COMMITTED)
        self.assertEqual(g.replace('west', 0), 1)
        self.assertEqual(g.state(), (0, ('east',)))
        # east's arrival and result are retained; its result is simply unpublished
        self.assertEqual(g.read('east', 0), NOT_PUBLISHED)
        self.assertEqual(g.arrive('west', 0, 1), RELEASED)
        self.assertEqual(g.finish('west', 0, 1, [b'west-result']), COMMITTED)
        self.assertEqual(g.state(), (1, ()))
        self.assertEqual(b''.join(g.read('east', 0)), b'east-result')
        self.assertEqual(b''.join(g.read('west', 0)), b'west-result')

    def test_finish_requires_started_phase_and_own_arrival(self):
        g = self.group(('a', 'b'))
        # nobody arrived yet
        self.assertEqual(g.finish('a', 0, 0, [b'x']), NOT_READY)
        g.arrive('a', 0, 0)
        # phase not started (b missing) even though a arrived
        self.assertEqual(g.finish('a', 0, 0, [b'x']), NOT_READY)
        g.arrive('b', 0, 0)
        # all arrived -> started; a can submit
        self.assertEqual(g.finish('a', 0, 0, [b'a']), COMMITTED)

    def test_commit_retry_is_idempotent_and_keeps_original(self):
        g = self.group(('s',))
        g.arrive('s', 0, 0)
        self.assertEqual(g.finish('s', 0, 0, [b'original']), COMMITTED)
        # same seat/phase/generation retry returns committed with old bytes
        self.assertEqual(g.finish('s', 0, 0, [b'different']), COMMITTED)
        self.assertEqual(g.state(), (1, ()))
        self.assertEqual(b''.join(g.read('s', 0)), b'original')
        # replay of the ended phase with the same current generation
        self.assertEqual(g.finish('s', 0, 0, [b'again']), COMMITTED)
        self.assertEqual(g.arrive('s', 0, 0), RELEASED)  # legal old-phase arrival
        # stale generation replay of the ended phase is rejected first
        self.assertEqual(g.arrive('s', 0, 9), STALE)
        self.assertEqual(g.finish('s', 0, 9, [b'x']), STALE)

    def test_future_phases_raise_value_error(self):
        g = self.group()
        g.arrive('west', 0, 0)
        with self.assertRaises(ValueError):
            g.arrive('east', 1, 0)
        with self.assertRaises(ValueError):
            g.finish('west', 1, 0, [b'x'])

    def test_phase_63_completes_to_64(self):
        g = self.group(('s',))
        for phase in range(63):
            self.assertEqual(g.arrive('s', phase, 0), RELEASED)
            self.assertEqual(
                g.finish('s', phase, 0, [('p%d' % phase).encode()]), COMMITTED)
            self.assertEqual(g.state()[0], phase + 1)
        self.assertEqual(g.arrive('s', 63, 0), RELEASED)
        self.assertEqual(g.state(), (63, ('s',)))
        self.assertEqual(g.finish('s', 63, 0, [b'last']), COMMITTED)
        self.assertEqual(g.state(), (64, ()))
        self.assertEqual(b''.join(g.read('s', 63)), b'last')
        for call in (lambda: g.arrive('s', 64, 0),
                     lambda: g.finish('s', 64, 0, [b'x']),
                     lambda: g.read('s', 64)):
            with self.assertRaises(ValueError):
                call()

    def test_persistence_across_reopen(self):
        g = self.group()
        g.arrive('west', 0, 0)
        g.arrive('east', 0, 0)
        g.finish('east', 0, 0, [b'e', b'a', b's', b't'])
        g.replace('west', 0)
        g.arrive('west', 0, 1)
        g.finish('west', 0, 1, [b'w', b'e', b's', b't'])
        # a fresh process-like reopen sees everything
        reopened = Rendezvous(self.db, ['west', 'east'], results=True)
        self.assertEqual(reopened.state(), (1, ()))
        self.assertEqual(b''.join(reopened.read('east', 0)), b'east')
        self.assertEqual(b''.join(reopened.read('west', 0)), b'west')
        self.assertEqual(reopened.replace('west', 1), 2)

    def test_modes_cannot_mix(self):
        results_db = self.temp / 'results.db'
        Rendezvous(results_db, ['a', 'b'], results=True)
        with self.assertRaises(ValueError):
            Rendezvous(results_db, ['a', 'b'])
        legacy_db = self.temp / 'legacy.db'
        Rendezvous(legacy_db, ['a', 'b'])
        with self.assertRaises(ValueError):
            Rendezvous(legacy_db, ['a', 'b'], results=True)

    def test_seat_count_and_name_bounds(self):
        with self.assertRaises(ValueError):
            Rendezvous(self.temp / 'zero.db', [], results=True)
        with self.assertRaises(ValueError):
            Rendezvous(self.temp / 'seventeen.db',
                       ['m%d' % i for i in range(17)], results=True)
        with self.assertRaises(ValueError):
            Rendezvous(self.temp / 'dup.db', ['a', 'a'], results=True)
        with self.assertRaises(ValueError):
            Rendezvous(self.temp / 'empty.db', [''], results=True)
        # exactly 16 seats is legal
        sixteen = Rendezvous(self.temp / 'sixteen.db',
                             ['m%d' % i for i in range(16)], results=True)
        self.assertEqual(sixteen.state(), (0, ()))

    def test_chunk_limits_and_failure_cleanup(self):
        g = self.group(('a', 'b'))
        g.arrive('a', 0, 0)
        g.arrive('b', 0, 0)

        with self.assertRaises(ValueError):
            g.finish('a', 0, 0, iter([b'x' * (CHUNK_LIMIT + 1)]))
        with self.assertRaises(ValueError):
            g.finish('a', 0, 0, (b'x' for _ in range(MAX_CHUNKS + 1)))
        with self.assertRaises(ValueError):
            g.finish('a', 0, 0,
                     (b'y' * CHUNK_LIMIT for _ in range(TOTAL_LIMIT // CHUNK_LIMIT + 1)))
        # rejected uploads leave no committed marker or readable prefix
        self.assertEqual(g.read('a', 0), NOT_PUBLISHED)
        raw = sqlite3.connect(self.db)
        self.assertEqual(
            raw.execute("SELECT COUNT(*) FROM results WHERE phase=0").fetchone()[0], 0)
        raw.close()

        # generator exceptions propagate and the same generation can retry
        class Boom(Exception):
            pass

        def failing():
            yield b'prefix'
            raise Boom('stream died')

        with self.assertRaises(Boom):
            g.finish('a', 0, 0, failing())
        self.assertEqual(g.read('a', 0), NOT_PUBLISHED)
        self.assertEqual(g.finish('a', 0, 0, [b'complete']), COMMITTED)
        # publication waits for every seat: b must commit to advance phase 0
        self.assertEqual(g.finish('b', 0, 0, [b'b-done']), COMMITTED)
        self.assertEqual(g.state(), (1, ()))
        self.assertEqual(b''.join(g.read('a', 0)), b'complete')
        self.assertEqual(b''.join(g.read('b', 0)), b'b-done')

    def test_concurrent_commits_advance_phase_once(self):
        members = ['m%d' % i for i in range(3)]
        g = Rendezvous(self.db, members, results=True)
        for m in members:
            self.assertEqual(g.arrive(m, 0, 0),
                             RELEASED if m == members[-1] else WAITING)

        def submit(member):
            return g.finish(member, 0, 0, [member.encode() * 16])

        with ThreadPoolExecutor(max_workers=3) as pool:
            results = list(pool.map(submit, members))
        self.assertEqual(results, [COMMITTED] * 3)
        self.assertEqual(g.state(), (1, ()))
        for m in members:
            self.assertEqual(b''.join(g.read(m, 0)), m.encode() * 16)


class SpecTakeoverScenarioTests(unittest.TestCase):
    """The narrative self-test from the task, with real OS processes."""

    def test_takeover_stale_and_kill_retry(self):
        with tempfile.TemporaryDirectory() as temp:
            d = Path(temp)
            db = d / 'group.db'
            group = Rendezvous(db, ['west', 'east'], results=True)

            # two seats arrive; east commits; west pauses mid-upload
            self.assertEqual(group.arrive('west', 0, 0), WAITING)
            self.assertEqual(group.arrive('east', 0, 0), RELEASED)
            east0 = b'east-phase0-payload-' + b'E' * 16384
            self.assertEqual(group.finish('east', 0, 0, [east0]), COMMITTED)

            paused = threading.Event()
            release_old = threading.Event()
            west_box = {}

            def old_west_upload():
                def gen():
                    yield b'W-prefix-' + b'w' * 4096
                    paused.set()
                    self.assertTrue(release_old.wait(timeout=30))
                    yield b'W-middle-' + b'm' * 4096
                    yield b'W-tail-' + b't' * 4096
                west_box['result'] = group.finish('west', 0, 0, gen())

            thread = threading.Thread(target=old_west_upload, daemon=True)
            thread.start()
            self.assertTrue(paused.wait(15), 'old west upload never paused')

            # another process reopens and takes over west BEFORE old stream released
            out_a = d / 'takeover.out'
            child = run_child(TAKEOVER_CODE, str(db), str(out_a))
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertEqual(wait_file(out_a), '1|not_ready')

            # substitute has not arrived: west arrival voided, phase 0 stuck,
            # east's committed result still unpublished
            self.assertEqual(group.state(), (0, ('east',)))
            self.assertEqual(group.read('east', 0), NOT_PUBLISHED)
            self.assertEqual(group.read('west', 0), NOT_PUBLISHED)

            # release the old stream: the stale-generation upload returns stale
            release_old.set()
            thread.join(timeout=20)
            self.assertFalse(thread.is_alive())
            self.assertEqual(west_box.get('result'), STALE)
            self.assertEqual(group.state(), (0, ('east',)))
            self.assertEqual(group.read('east', 0), NOT_PUBLISHED)

            # substitute arrives with generation 1 and submits -> phase 1
            out_b = d / 'submit.out'
            child = run_child(SUBMIT_WEST0_CODE, str(db), str(out_b))
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertEqual(wait_file(out_b), 'released|committed|32792')

            self.assertEqual(group.state(), (1, ()))
            self.assertEqual(b''.join(group.read('east', 0)), east0)
            expected_west0 = b''.join(
                b'W0-' + bytes([0x41 + i]) * 4096 for i in range(8))
            self.assertEqual(b''.join(group.read('west', 0)), expected_west0)

            # phase 1: both arrive, east commits, west upload is SIGKILLed
            self.assertEqual(group.arrive('west', 1, 1), WAITING)
            self.assertEqual(group.arrive('east', 1, 0), RELEASED)
            child = run_child(EAST1_CODE, str(db))
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertEqual(child.stdout.strip(), 'released committed')

            marker = d / 'kill-marker'
            gate = d / 'kill-gate'
            killed = subprocess.Popen(
                [PY, '-B', '-c', KILL_UPLOAD_CODE, str(db),
                 str(marker), str(gate)],
                cwd=PROJECT, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True)
            wait_file(marker, timeout=20)
            killed.kill()
            rc = killed.wait(timeout=15)
            killed.stderr.read()
            killed.stdout.close()
            killed.stderr.close()
            self.assertEqual(rc, -9)
            self.assertFalse((marker.with_suffix('.done')).exists())

            # prefix is staged only: no canonical chunks, no committed marker
            self.assertEqual(group.read('west', 1), NOT_PUBLISHED)
            self.assertEqual(group.state(), (1, ('east', 'west')))
            raw = sqlite3.connect(db)
            self.assertEqual(raw.execute(
                "SELECT COUNT(*) FROM staging s JOIN uploads u "
                "ON s.upload_id=u.id WHERE u.phase=1 AND u.member='west'"
            ).fetchone()[0], 3)
            self.assertEqual(raw.execute(
                "SELECT COUNT(*) FROM chunks WHERE phase=1 AND member='west'"
            ).fetchone()[0], 0)
            self.assertEqual(raw.execute(
                "SELECT COUNT(*) FROM results WHERE phase=1 AND member='west'"
            ).fetchone()[0], 0)
            raw.close()

            # same-generation resubmit completes and publishes phase 1
            out_d = d / 'resubmit.out'
            child = run_child(RESUBMIT_WEST1_CODE, str(db), str(out_d))
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertEqual(wait_file(out_d), 'committed|524288')

            self.assertEqual(group.state(), (2, ()))
            expected_west1 = b''.join(
                bytes([0x77 + i % 5]) * (32 * 1024) for i in range(16))
            self.assertEqual(b''.join(group.read('west', 1)), expected_west1)
            self.assertEqual(
                b''.join(group.read('east', 1)),
                b'east-phase1-' + b'E' * 8192)
            # phase 0 bytes remain accurate
            self.assertEqual(b''.join(group.read('west', 0)), expected_west0)


if __name__ == '__main__':
    unittest.main(verbosity=2)
