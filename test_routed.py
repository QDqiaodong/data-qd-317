"""Regression tests for the online volume-swap (routed) results entry point.

The headline test drives the deployment narrative from the task: >=96 MiB of
published history, a parked historical read, a parked non-replayable upload,
a failed first target, generation handoff from another OS process, a paused
progress callback, a bounded-write takeover, source-directory removal and
finally resumption of the parked upload and read stream.
"""
import os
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
    MOVED,
    NOT_PREPARED,
    NOT_PUBLISHED,
    PREPARED,
    RELEASED,
    STALE,
    TARGET_UNAVAILABLE,
    TOTAL_LIMIT,
    WAITING,
    Rendezvous,
)

PROJECT = Path(__file__).resolve().parent
PY = sys.executable
KIB = 1024
MIB = 1024 * 1024


def run_child(code, *args, timeout=120):
    return subprocess.run(
        [PY, '-B', '-c', code, *args], cwd=PROJECT,
        text=True, capture_output=True, timeout=timeout)


def wait_file(path, timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if Path(path).exists():
            return Path(path).read_text()
        time.sleep(0.02)
    raise AssertionError('timed out waiting for %s' % path)


# A separate process reopens through the stable entry, bumps east's
# generation and records the new generation it observed.
EAST_TAKEOVER_CODE = r'''
import sys
from rendezvous import Rendezvous
ctrl, out = sys.argv[1], sys.argv[2]
g = Rendezvous.routed(ctrl, ['east', 'west'])
before = g.active_path()
new_gen = g.replace('east', 0)
with open(out, 'w') as fh:
    fh.write('%s|%s' % (before, new_gen))
'''

# A separate process performs the takeover and reports its own wchar delta.
ACTIVATE_CODE = r'''
import sys
from rendezvous import Rendezvous
ctrl, target, out = sys.argv[1], sys.argv[2], sys.argv[3]

def wchar():
    with open('/proc/self/io') as fh:
        for line in fh:
            key, val = line.split(':')
            if key.strip() == 'wchar':
                return int(val.strip())
    raise RuntimeError('wchar missing')

g = Rendezvous.routed(ctrl, ['east', 'west'])
before = wchar()
rc = g.activate_move(target)
after = wchar()
with open(out, 'w') as fh:
    fh.write('%s|%d' % (rc, after - before))
'''


class RoutedBindingTests(unittest.TestCase):
    def setUp(self):
        self._temp = tempfile.TemporaryDirectory()
        self.d = Path(self._temp.name)
        self.addCleanup(self._temp.cleanup)
        self.ctrl = self.d / 'ctrl' / 'control.db'
        self.src = self.d / 'vol1' / 'group.db'
        self.ctrl.parent.mkdir(parents=True)
        self.src.parent.mkdir(parents=True)

    def test_first_binding_requires_results_source(self):
        with self.assertRaises(ValueError):
            Rendezvous.routed(self.ctrl, ['east', 'west'])
        # A legacy (non-results) database is not an acceptable source.
        legacy = self.d / 'legacy.db'
        Rendezvous(legacy, ['east', 'west'])
        with self.assertRaises(ValueError):
            Rendezvous.routed(self.ctrl, ['east', 'west'], source=legacy)

    def test_bind_reopen_and_pointer_rules(self):
        Rendezvous(self.src, ['east', 'west'], results=True)
        g = Rendezvous.routed(self.ctrl, ['east', 'west'], source=self.src)
        self.assertEqual(g.active_path(), str(self.src.resolve()))

        # Reopen without source works; supplying the same source is fine.
        r1 = Rendezvous.routed(self.ctrl, ['east', 'west'])
        r2 = Rendezvous.routed(self.ctrl, ['east', 'west'], source=self.src)
        self.assertEqual(r1.active_path(), r2.active_path())

        # A different source on reopen is rejected.
        other = self.d / 'other.db'
        Rendezvous(other, ['east', 'west'], results=True)
        with self.assertRaises(ValueError):
            Rendezvous.routed(self.ctrl, ['east', 'west'], source=other)
        # Seat mismatch is rejected both ways.
        with self.assertRaises(ValueError):
            Rendezvous.routed(self.ctrl, ['east'])
        with self.assertRaises(ValueError):
            Rendezvous.routed(self.ctrl, ['east', 'west', 'north'])

    def test_direct_constructor_contract_unchanged(self):
        # The routed layer never alters the directly opened source's mode.
        Rendezvous(self.src, ['east', 'west'], results=True)
        Rendezvous.routed(self.ctrl, ['east', 'west'], source=self.src)
        raw = sqlite3.connect(self.src)
        self.assertEqual(
            raw.execute("SELECT value FROM meta WHERE key='mode'").fetchone()[0],
            'results')
        raw.close()
        legacy = self.d / 'legacy.db'
        Rendezvous(legacy, ['a', 'b'])  # default mode still constructible
        with self.assertRaises(ValueError):
            Rendezvous(legacy, ['a', 'b'], results=True)


class RoutedMoveTests(unittest.TestCase):
    def setUp(self):
        self._temp = tempfile.TemporaryDirectory()
        self.d = Path(self._temp.name)
        self.addCleanup(self._temp.cleanup)
        self.ctrl = self.d / 'control.db'
        self.src = self.d / 'vol1' / 'group.db'
        self.src.parent.mkdir(parents=True)
        Rendezvous(self.src, ['east', 'west'], results=True)
        self.g = Rendezvous.routed(
            self.ctrl, ['east', 'west'], source=self.src)

    def test_invalid_targets_raise_value_error(self):
        with self.assertRaises(ValueError):
            self.g.prepare_move(self.src)
        with self.assertRaises(ValueError):
            self.g.prepare_move(self.ctrl)
        directory = self.d / 'adir'
        directory.mkdir()
        with self.assertRaises(ValueError):
            self.g.prepare_move(directory)

    def test_activate_without_prepare_is_not_prepared(self):
        self.assertEqual(
            self.g.activate_move(self.d / 'ghost.db'), NOT_PREPARED)

    def test_successful_swap_preserves_everything_and_is_idempotent(self):
        # Build a published phase with distinct chunk boundaries.
        self.assertEqual(self.g.arrive('west', 0, 0), WAITING)
        self.assertEqual(self.g.arrive('east', 0, 0), RELEASED)
        east_chunks = [bytes([0xE0 + i]) * 4096 for i in range(4)]
        west_chunks = [bytes([0x50 + i]) * 4096 for i in range(4)]
        self.assertEqual(
            self.g.finish('east', 0, 0, iter(east_chunks)), COMMITTED)
        self.assertEqual(
            self.g.finish('west', 0, 0, iter(west_chunks)), COMMITTED)
        self.assertEqual(self.g.state()[0], 1)

        target = self.d / 'vol2' / 'group.db'
        target.parent.mkdir()
        self.assertEqual(self.g.prepare_move(target), PREPARED)
        self.assertEqual(self.g.activate_move(target), MOVED)
        # Idempotent takeover of the live target.
        self.assertEqual(self.g.activate_move(target), MOVED)
        self.assertEqual(self.g.active_path(), str(target.resolve()))

        reopened = Rendezvous.routed(self.ctrl, ['east', 'west'])
        self.assertEqual(reopened.active_path(), str(target.resolve()))
        self.assertEqual(reopened.state()[0], 1)
        # Bytes, chunk boundaries and order preserved.
        self.assertEqual(b''.join(reopened.read('east', 0)),
                         b''.join(east_chunks))
        self.assertEqual(b''.join(reopened.read('west', 0)),
                         b''.join(west_chunks))
        self.assertEqual(
            [len(c) for c in reopened.read('east', 0)],
            [len(c) for c in east_chunks])
        # The old file no longer receives writes from routed handles.
        self.g.arrive('west', 1, 0)
        self.g.arrive('east', 1, 0)
        self.g.finish('east', 1, 0, [b'new'])
        raw = sqlite3.connect(self.src)
        self.assertEqual(
            raw.execute("SELECT COUNT(*) FROM results WHERE phase=1")
            .fetchone()[0], 0)
        raw.close()

    def test_unavailable_target_keeps_source_authoritative(self):
        target = self.d / 'vol2' / 'group.db'
        target.parent.mkdir()
        self.assertEqual(self.g.prepare_move(target), PREPARED)
        # Make the prepared target inaccessible.
        os.rename(target.parent, self.d / 'vol2_gone')
        self.assertEqual(self.g.activate_move(target), TARGET_UNAVAILABLE)
        os.rename(self.d / 'vol2_gone', target.parent)

        # Source remains the sole authority; business continues.
        self.assertEqual(self.g.active_path(), str(self.src.resolve()))
        reopened = Rendezvous.routed(self.ctrl, ['east', 'west'])
        self.assertEqual(reopened.active_path(), str(self.src.resolve()))
        self.assertEqual(reopened.arrive('west', 0, 0), WAITING)
        self.assertEqual(replaced_arrive := reopened.arrive('east', 0, 0),
                         RELEASED)

        # A fresh, empty target can then be prepared and taken over.
        second = self.d / 'vol3' / 'group.db'
        second.parent.mkdir()
        self.assertEqual(self.g.prepare_move(second), PREPARED)
        self.assertEqual(self.g.activate_move(second), MOVED)
        self.assertEqual(self.g.active_path(), str(second.resolve()))

    def test_progress_pause_allows_concurrent_commit_and_error_aborts(self):
        # 50 MiB of published history across two seats in one phase.
        self.g.arrive('west', 0, 0)
        self.g.arrive('east', 0, 0)
        big_e = [b'E' * 256 * KIB for _ in range(100)]
        big_w = [b'W' * 256 * KIB for _ in range(100)]
        self.g.finish('east', 0, 0, iter(big_e))
        self.g.finish('west', 0, 0, iter(big_w))
        total = 50 * MIB

        target = self.d / 'vol2' / 'group.db'
        target.parent.mkdir()
        seen = []
        gate = threading.Event()
        resume = threading.Event()

        def on_progress(copied):
            seen.append(copied)
            if not gate.is_set() and copied > 32 * MIB:
                gate.set()
                self.assertTrue(resume.wait(60))

        worker = threading.Thread(
            target=lambda: self.assertEqual(
                self.g.prepare_move(target, on_progress=on_progress), PREPARED))
        worker.start()
        self.assertTrue(gate.wait(30))
        # While the copy is paused mid-history, another handle performs a
        # business write against the authoritative volume.
        other = Rendezvous.routed(self.ctrl, ['east', 'west'])
        self.assertEqual(other.replace('east', 0), 1)
        resume.set()
        worker.join(60)
        self.assertFalse(worker.is_alive())
        self.assertTrue(any(0 < c < total for c in seen))
        self.assertEqual(seen[-1], total)

        # A callback that raises aborts the preparation and leaves no target.
        # Use a fresh binding because the successful target above is still the
        # single pending prepared target for this control.
        boom_src = self.d / 'boom1' / 'group.db'
        boom_ctrl = self.d / 'boom.db'
        boom_target = self.d / 'boom2' / 'group.db'
        boom_src.parent.mkdir()
        boom_target.parent.mkdir()
        Rendezvous(boom_src, ['east', 'west'], results=True)
        boom_g = Rendezvous.routed(
            boom_ctrl, ['east', 'west'], source=boom_src)

        class Boom(Exception):
            pass

        def failing(_copied):
            raise Boom('stop')

        with self.assertRaises(Boom):
            boom_g.prepare_move(boom_target, on_progress=failing)
        self.assertEqual(boom_g.activate_move(boom_target), NOT_PREPARED)

    def test_sixteen_seat_limit_and_concurrent_finishes(self):
        seats = ['m%02d' % i for i in range(16)]
        ctrl = self.d / 'ctrl16.db'
        src = self.d / 'v16' / 'group.db'
        src.parent.mkdir()
        Rendezvous(src, seats, results=True)
        g = Rendezvous.routed(ctrl, seats, source=src)
        for seat in seats:
            g.arrive(seat, 0, 0)
        payloads = {seat: [seat.encode() * 1024] for seat in seats}

        def submit(seat):
            return g.finish(seat, 0, 0, iter(payloads[seat]))

        with ThreadPoolExecutor(max_workers=16) as pool:
            results = list(pool.map(submit, seats))
        self.assertEqual(results, [COMMITTED] * 16)
        self.assertEqual(g.state()[0], 1)

        # Sixteen concurrent streaming reads of the published phase.
        def consume(seat):
            return b''.join(g.read(seat, 0))

        with ThreadPoolExecutor(max_workers=16) as pool:
            bodies = list(pool.map(consume, seats))
        self.assertEqual(bodies, [b''.join(payloads[s]) for s in seats])


class RoutedInflightScenarioTests(unittest.TestCase):
    """The full narrative self-test, including real child processes."""

    def test_online_swap_narrative(self):
        with tempfile.TemporaryDirectory() as temp:
            d = Path(temp)
            ctrl = d / 'ctrl' / 'control.db'
            src = d / 'vol1' / 'group.db'
            t1 = d / 'vol2' / 'group.db'
            t2 = d / 'vol3' / 'group.db'
            ctrl.parent.mkdir(parents=True)
            src.parent.mkdir(parents=True)
            t1.parent.mkdir(parents=True)
            t2.parent.mkdir(parents=True)

            Rendezvous(src, ['east', 'west'], results=True)
            g = Rendezvous.routed(ctrl, ['east', 'west'], source=src)

            # --- >=96 MiB of published history (4 phases x 2 x 13 MiB). ---
            hist = {}
            chunk = 256 * KIB
            per_seat = 13 * MIB // chunk  # 52 chunks, 13 MiB per seat
            for phase in range(4):
                g.arrive('west', phase, 0)
                g.arrive('east', phase, 0)
                for seat, base in (('east', 0xE0), ('west', 0x50)):
                    parts = [bytes([(base + phase + i) & 0xFF]) * chunk
                             for i in range(per_seat)]
                    hist[(seat, phase)] = parts
                    self.assertEqual(
                        g.finish(seat, phase, 0, iter(parts)), COMMITTED)
                self.assertEqual(g.state()[0], phase + 1)
            self.assertGreaterEqual(
                sum(len(b''.join(v)) for v in hist.values()), 96 * MIB)

            # --- Current phase: both seats arrive. ---
            cur = 4
            self.assertEqual(g.arrive('west', cur, 0), WAITING)
            self.assertEqual(g.arrive('east', cur, 0), RELEASED)

            # --- Parked historical read (east, phase 0), one block first. ---
            east_hist = hist[('east', 0)]
            reader = g.read('east', 0)
            first_block = next(reader)
            self.assertEqual(first_block, east_hist[0])

            # --- West uploads 28 MiB then parks inside one finish(). ---
            west_parts = [bytes([0x70 + (i % 16)]) * chunk
                          for i in range(112)]  # 112 * 256 KiB = 28 MiB
            self.assertEqual(sum(map(len, west_parts)), 28 * MIB)
            west_paused = threading.Event()
            west_resume = threading.Event()
            west_box = {}

            def west_upload():
                def stream():
                    for i, part in enumerate(west_parts):
                        yield part
                        if i == 47:  # 12 MiB prefix, then it goes quiet
                            west_paused.set()
                            west_resume.wait(180)
                try:
                    west_box['result'] = g.finish('west', cur, 0, stream())
                except BaseException as exc:  # noqa: BLE001
                    west_box['error'] = repr(exc)

            west_thread = threading.Thread(target=west_upload, daemon=True)
            west_thread.start()
            self.assertTrue(west_paused.wait(60))
            # No readable prefix while the upload is incomplete.
            self.assertEqual(g.read('west', cur), NOT_PUBLISHED)

            # --- First target prepared, then made unavailable. ---
            self.assertEqual(g.prepare_move(t1), PREPARED)
            os.rename(t1.parent, d / 'vol2_gone')
            self.assertEqual(g.activate_move(t1), TARGET_UNAVAILABLE)
            os.rename(d / 'vol2_gone', t1.parent)
            # Reopen still points at the original volume.
            self.assertEqual(
                Rendezvous.routed(ctrl, ['east', 'west']).active_path(),
                str(src.resolve()))

            # --- Another process takes over east, sees gen increase. ---
            takeover_out = d / 'takeover.out'
            child = run_child(EAST_TAKEOVER_CODE, str(ctrl), str(takeover_out))
            self.assertEqual(child.returncode, 0, child.stderr)
            active_seen, new_gen = wait_file(takeover_out).split('|')
            self.assertEqual(active_seen, str(src.resolve()))
            self.assertEqual(new_gen, '1')

            # --- Second target: pause inside the progress callback, then
            # east re-arrives with the new generation while paused. ---
            seen = []
            progress_gate = threading.Event()
            progress_resume = threading.Event()

            def on_progress(copied):
                seen.append(copied)
                if not progress_gate.is_set() and copied > 32 * MIB:
                    progress_gate.set()
                    progress_resume.wait(180)

            prep_box = {}

            def run_prepare():
                prep_box['rc'] = g.prepare_move(t2, on_progress=on_progress)

            prep_thread = threading.Thread(target=run_prepare, daemon=True)
            prep_thread.start()
            self.assertTrue(progress_gate.wait(60))
            self.assertEqual(g.arrive('east', cur, 1), RELEASED)
            progress_resume.set()
            prep_thread.join(120)
            self.assertFalse(prep_thread.is_alive())
            self.assertEqual(prep_box['rc'], PREPARED)
            self.assertTrue(any(0 < c < 96 * MIB for c in seen))

            # --- After preparation: east commits a small result, then its
            # generation is bumped once more. ---
            small = [b'east-small-%d' % i for i in range(8)]
            self.assertEqual(
                g.finish('east', cur, 1, iter(small)), COMMITTED)
            self.assertEqual(g.replace('east', 1), 2)

            # --- Takeover from a separate process, bounded write volume. ---
            activate_out = d / 'activate.out'
            child = run_child(ACTIVATE_CODE, str(ctrl), str(t2),
                              str(activate_out))
            self.assertEqual(child.returncode, 0, child.stderr)
            rc, delta = wait_file(activate_out).split('|')
            self.assertEqual(rc, MOVED)
            self.assertLessEqual(int(delta), 24 * MIB)
            self.assertEqual(g.active_path(), str(t2.resolve()))

            # --- Move the old volume directory away. ---
            shutil_rmtree(src.parent)

            # New calls follow the target; east's old generation is stale.
            g_new = Rendezvous.routed(ctrl, ['east', 'west'])
            self.assertEqual(g_new.active_path(), str(t2.resolve()))
            self.assertEqual(g_new.arrive('east', cur, 1), STALE)
            # The current phase is still unpublished (west not finished).
            self.assertEqual(g_new.state()[0], cur)
            self.assertEqual(g_new.read('west', cur), NOT_PUBLISHED)

            # The parked historical read still drains the exact remaining
            # blocks even though its directory was removed.
            remaining = b''.join(reader)
            self.assertEqual(first_block + remaining, b''.join(east_hist))

            # --- Resume west's original, non-replayable upload. ---
            west_resume.set()
            west_thread.join(120)
            self.assertFalse(west_thread.is_alive())
            self.assertNotIn('error', west_box)
            self.assertEqual(west_box['result'], COMMITTED)

            # Phase advanced exactly once and is now fully published.
            self.assertEqual(g_new.state()[0], cur + 1)
            self.assertEqual(
                b''.join(g_new.read('west', cur)), b''.join(west_parts))
            self.assertEqual(
                b''.join(g_new.read('east', cur)), b''.join(small))
            # West kept its original chunk boundaries and 28 MiB size.
            self.assertEqual(
                [len(c) for c in g_new.read('west', cur)],
                [len(c) for c in west_parts])

            # --- A final reopen reads both results from the new volume. ---
            final = Rendezvous.routed(ctrl, ['east', 'west'])
            self.assertEqual(final.active_path(), str(t2.resolve()))
            self.assertEqual(
                b''.join(final.read('west', cur)), b''.join(west_parts))
            self.assertEqual(
                b''.join(final.read('east', cur)), b''.join(small))
            # All historical phases survived byte-for-byte.
            for (seat, phase), parts in hist.items():
                self.assertEqual(
                    b''.join(final.read(seat, phase)), b''.join(parts))


def shutil_rmtree(path):
    import shutil
    shutil.rmtree(path)


if __name__ == '__main__':
    unittest.main(verbosity=2)
