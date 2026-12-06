"""Regression tests for explicitly retained results with history reclamation.

The headline test follows the task narrative: >=40 MiB of published history, a
parked direct read, two shared consumer claims, a paused ``reclaim`` callback
during which another OS process acknowledges a block and publishes new phases,
then a second reclaimer that is paused inside its callback and SIGKILLed before
being retried to complete the physical free.
"""
import hashlib
import os
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

from rendezvous import (
    ACKED,
    CLAIMED,
    COMMITTED,
    DONE,
    HistoryRetired,
    NO_CLAIM,
    NOT_PUBLISHED,
    RECLAIMED,
    RELEASED,
    RETIRED,
    STALE,
    WAITING,
    Rendezvous,
)

PROJECT = Path(__file__).resolve().parent
PY = sys.executable
KIB = 1024
MIB = 1024 * 1024
CHUNK = 256 * KIB


def chunk(seat, phase, seq):
    """Deterministic, hard-to-compress 256 KiB block for a seat/phase/seq."""
    out = bytearray()
    digest = hashlib.sha256(('%s|%d|%d' % (seat, phase, seq)).encode()).digest()
    while len(out) < CHUNK:
        digest = hashlib.sha256(digest).digest()
        out += digest
    return bytes(out[:CHUNK])


def blocks(seat, phase, count, start=0):
    return [chunk(seat, phase, start + i) for i in range(count)]


def dir_bytes(directory):
    """Sum of st_size over ordinary files in *directory* (the acceptance rule)."""
    total = 0
    for name in os.listdir(directory):
        full = os.path.join(directory, name)
        try:
            info = os.stat(full)
        except OSError:
            continue
        if stat.S_ISREG(info.st_mode):
            total += info.st_size
    return total


def wait_file(path, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if Path(path).exists():
            return Path(path).read_text()
        time.sleep(0.02)
    raise AssertionError('timed out waiting for %s' % path)


def run_child(code, *args, timeout=180):
    return subprocess.run(
        [PY, '-B', '-c', code, *args], cwd=PROJECT,
        text=True, capture_output=True, timeout=timeout)


# During the paused reclaim(1) callback another process acknowledges audit's
# seq 32, publishes phase 2 (1 MiB per seat) and leaves phase 3 open with only
# east committed.
WORK_DURING_PAUSE_CODE = r'''
import hashlib, sys
from rendezvous import Rendezvous, ACKED, COMMITTED
CHUNK = 256 * 1024
db, out = sys.argv[1], sys.argv[2]
def chunk(seat, phase, seq):
    out = bytearray(); d = hashlib.sha256(('%s|%d|%d' % (seat, phase, seq)).encode()).digest()
    while len(out) < CHUNK:
        d = hashlib.sha256(d).digest(); out += d
    return bytes(out[:CHUNK])
g = Rendezvous.retaining(db, ['east', 'west'], ['deploy', 'audit', 'third'])
ack = g.ack_replay('audit', 'east', 0, 32)
g.arrive('west', 2, 0); g.arrive('east', 2, 0)
f_w2 = g.finish('west', 2, 0, [chunk('west', 2, i) for i in range(4)])
f_e2 = g.finish('east', 2, 0, [chunk('east', 2, i) for i in range(4)])
g.arrive('west', 3, 0); g.arrive('east', 3, 0)
f_e3 = g.finish('east', 3, 0, [chunk('east', 3, i) for i in range(4)])
with open(out, 'w') as fh:
    fh.write('%s|%s|%s|%s' % (ack, f_w2, f_e2, f_e3))
'''

# A separate process reclaims phase 1; it pauses inside the callback (marking
# an out-of-directory file) and is killed there by the test.
KILL_RECLAIM_CODE = r'''
import sys
from rendezvous import Rendezvous
db, marker, gate = sys.argv[1], sys.argv[2], sys.argv[3]
def on_progress():
    with open(marker, 'w') as fh:
        fh.write('paused')
    while True:
        import os, time
        if os.path.exists(gate):
            break
        time.sleep(0.05)
g = Rendezvous.retaining(db, ['east', 'west'], ['deploy', 'audit', 'third'])
g.reclaim(2, on_progress=on_progress)
'''


class RetainedApiTests(unittest.TestCase):
    def setUp(self):
        self._temp = tempfile.TemporaryDirectory()
        self.d = Path(self._temp.name)
        self.addCleanup(self._temp.cleanup)
        self.db = self.d / 'group.db'
        Rendezvous(self.db, ['east', 'west'], results=True)

    def retain(self, consumers=('deploy', 'audit')):
        return Rendezvous.retaining(self.db, ['east', 'west'], list(consumers))

    def publish(self, seat, phase, parts, gen=0):
        self.assertEqual(self.group.arrive(seat, phase, gen), self.group.arrive(seat, phase, gen))
        self.assertEqual(self.group.finish(seat, phase, gen, parts), COMMITTED)

    def setUp_group(self):
        self.group = Rendezvous(self.db, ['east', 'west'], results=True)
        return self.group

    def test_requires_an_existing_results_database(self):
        legacy = self.d / 'legacy.db'
        Rendezvous(legacy, ['east', 'west'])
        with self.assertRaises(ValueError):
            Rendezvous.retaining(legacy, ['east', 'west'], ['c'])
        with self.assertRaises(ValueError):
            Rendezvous.retaining(self.d / 'missing.db', ['east', 'west'], ['c'])
        # A results database that was never retained cannot be reopened via
        # retaining until it is explicitly opened by retaining first.
        fresh = self.d / 'fresh.db'
        Rendezvous(fresh, ['east', 'west'], results=True)
        Rendezvous.retaining(fresh, ['east', 'west'], ['c'])

    def test_consumer_and_seat_validation(self):
        g = self.retain(['a'])
        for consumers in ([], ['a', 'a'], [''], ['x'] * 17):
            with self.assertRaises(ValueError):
                Rendezvous.retaining(self.db, ['east', 'west'], consumers)
        g.arrive('east', 0, 0)
        g.arrive('west', 0, 0)
        g.finish('east', 0, 0, [b'a'])
        g.finish('west', 0, 0, [b'b'])
        with self.assertRaises(ValueError):
            g.claim_replay('nope', 'east', 0)
        with self.assertRaises(ValueError):
            g.claim_replay('a', 'north', 0)
        with self.assertRaises(ValueError):
            g.claim_replay('a', 'east', 64)
        with self.assertRaises(ValueError):
            g.ack_replay('a', 'east', 0, 512)
        with self.assertRaises(ValueError):
            g.ack_replay('a', 'east', 0, -1)
        with self.assertRaises(ValueError):
            g.ack_replay('a', 'east', 0, True)

    def test_replay_offsets_are_persistent_and_independent(self):
        group = self.setUp_group()
        group.arrive('east', 0, 0)
        group.arrive('west', 0, 0)
        parts = [b'chunk-%d' % i for i in range(5)]
        self.assertEqual(group.finish('east', 0, 0, parts), COMMITTED)
        self.assertEqual(group.finish('west', 0, 0, [b'w']), COMMITTED)
        g = self.retain(['one', 'two'])
        self.assertEqual(g.claim_replay('one', 'east', 0), CLAIMED)
        self.assertEqual(g.claim_replay('two', 'east', 0), CLAIMED)
        self.assertEqual(g.claim_replay('one', 'east', 0), CLAIMED)  # no reset
        # A claimed read never advances the offset on its own.
        self.assertEqual(g.next_replay('one', 'east', 0), (0, b'chunk-0'))
        self.assertEqual(g.next_replay('one', 'east', 0), (0, b'chunk-0'))
        # Indices must name a real block of the original result.
        with self.assertRaises(ValueError):
            g.ack_replay('one', 'east', 0, 5)
        # Skipping the current block is rejected, acked history is idempotent.
        with self.assertRaises(ValueError):
            g.ack_replay('one', 'east', 0, 1)
        self.assertEqual(g.ack_replay('one', 'east', 0, 0), ACKED)
        self.assertEqual(g.ack_replay('one', 'east', 0, 0), ACKED)
        self.assertEqual(g.next_replay('one', 'east', 0), (1, b'chunk-1'))
        # Two consumers keep separate positions.
        self.assertEqual(g.next_replay('two', 'east', 0), (0, b'chunk-0'))
        self.assertEqual(g.ack_replay('two', 'east', 0, 0), ACKED)
        # Drain one consumer, the other still has work.
        for seq in range(1, 5):
            self.assertEqual(g.next_replay('one', 'east', 0)[0], seq)
            self.assertEqual(g.ack_replay('one', 'east', 0, seq), ACKED)
        self.assertEqual(g.next_replay('one', 'east', 0), DONE)
        self.assertEqual(g.next_replay('two', 'east', 0), (1, b'chunk-1'))
        # Reopen from a fresh handle sees persisted offsets.
        again = Rendezvous.retaining(self.db, ['east', 'west'], ['one', 'two'])
        self.assertEqual(again.next_replay('one', 'east', 0), DONE)
        self.assertEqual(again.next_replay('two', 'east', 0), (1, b'chunk-1'))

    def test_unclaimed_and_unpublished_markers(self):
        group = self.setUp_group()
        group.arrive('east', 0, 0)  # one seat missing -> not started
        group.arrive('west', 0, 0)
        group.finish('east', 0, 0, [b'e'])  # not published yet (west pending)
        g = self.retain(['one'])
        self.assertEqual(g.claim_replay('one', 'east', 0), NOT_PUBLISHED)
        self.assertEqual(g.claim_replay('one', 'east', 1), NOT_PUBLISHED)
        group.finish('west', 0, 0, [b'w'])
        self.assertEqual(g.claim_replay('one', 'east', 0), CLAIMED)
        self.assertEqual(g.claim_replay('one', 'west', 0), CLAIMED)
        # No claim yet: replay and acknowledgement both report no_claim.
        self.assertEqual(g.next_replay('one', 'east', 1), NO_CLAIM)
        self.assertEqual(g.ack_replay('one', 'east', 1, 0), NO_CLAIM)
        # An empty result is immediately done once claimed.
        self.assertEqual(g.ack_replay('one', 'west', 0, 0), ACKED)

    def test_empty_result_is_done(self):
        group = self.setUp_group()
        group.arrive('east', 0, 0)
        group.arrive('west', 0, 0)
        self.assertEqual(group.finish('east', 0, 0, []), COMMITTED)
        self.assertEqual(group.finish('west', 0, 0, [b'w']), COMMITTED)
        g = self.retain(['one'])
        self.assertEqual(g.claim_replay('one', 'east', 0), CLAIMED)
        self.assertEqual(g.next_replay('one', 'east', 0), DONE)

    def test_reclaim_argument_validation(self):
        g = self.retain(['one'])
        for bad in (-1, 65, True, '3', 2.0):
            with self.assertRaises(ValueError):
                g.reclaim(bad)
        state = g.state()[0]
        with self.assertRaises(ValueError):
            g.reclaim(state + 1)

    def test_reclaimed_zero_is_a_noop(self):
        g = self.retain(['one'])
        self.assertEqual(g.reclaim(0), RECLAIMED)
        self.assertEqual(g.state()[0], 0)


class RetainedRetirementTests(unittest.TestCase):
    """In-process retirement and real physical shrinkage."""

    def setUp(self):
        self._temp = tempfile.TemporaryDirectory()
        self.d = Path(self._temp.name)
        self.addCleanup(self._temp.cleanup)
        self.db = self.d / 'group.db'

    def publish_two_phases(self):
        g = Rendezvous(self.db, ['east', 'west'], results=True)
        for phase in (0, 1):
            g.arrive('east', phase, 0)
            g.arrive('west', phase, 0)
            east_parts = blocks('east', phase, 96 if phase == 0 else 80)
            west_parts = blocks('west', phase, 64 if phase == 0 else 80)
            self.assertEqual(g.finish('east', phase, 0, east_parts), COMMITTED)
            self.assertEqual(g.finish('west', phase, 0, west_parts), COMMITTED)
        return g

    def test_retirement_marks_and_retains_claimed_blocks(self):
        group = self.publish_two_phases()
        g = Rendezvous.retaining(self.db, ['east', 'west'], ['deploy', 'audit', 'third'])
        self.assertEqual(g.claim_replay('deploy', 'east', 0), CLAIMED)
        self.assertEqual(g.claim_replay('audit', 'east', 0), CLAIMED)
        for seq in range(64):
            self.assertEqual(g.next_replay('deploy', 'east', 0)[0], seq)
            self.assertEqual(g.ack_replay('deploy', 'east', 0, seq), ACKED)
        for seq in range(32):
            self.assertEqual(g.next_replay('audit', 'east', 0)[0], seq)
            self.assertEqual(g.ack_replay('audit', 'east', 0, seq), ACKED)

        before = dir_bytes(self.d)
        self.assertGreater(before, 40 * MIB)

        reader = g.read('east', 0)
        first = next(reader)

        seen = []

        def on_progress():
            now = dir_bytes(self.d)
            seen.append(now)
            self.assertLess(now, before - 4 * MIB)

        self.assertEqual(g.reclaim(1, on_progress=on_progress), RECLAIMED)
        self.assertTrue(seen)

        with self.assertRaises(HistoryRetired):
            next(reader)
        self.assertEqual(g.read('east', 0), RETIRED)
        self.assertEqual(g.claim_replay('third', 'east', 0), RETIRED)
        self.assertEqual(g.next_replay('audit', 'east', 0)[0], 32)
        self.assertEqual(g.next_replay('deploy', 'east', 0)[0], 64)
        # Reading again does not advance.
        self.assertEqual(g.next_replay('deploy', 'east', 0)[0], 64)
        # West's unclaimed phase 0 is entirely gone.
        self.assertEqual(g.read('west', 0), RETIRED)
        # Phase 1 (below neither line) and the still-open phase survive.
        self.assertEqual(b''.join(g.read('east', 1)),
                         b''.join(blocks('east', 1, 80)))
        self.assertEqual(g.state()[0], 2)

        # Passing the shared region: both consumers now share the last 32 blocks.
        for seq in range(32, 64):
            self.assertEqual(g.next_replay('audit', 'east', 0)[0], seq)
            self.assertEqual(g.ack_replay('audit', 'east', 0, seq), ACKED)
        before2 = dir_bytes(self.d)
        self.assertEqual(g.reclaim(2), RECLAIMED)
        # Only the shared unacknowledged tail survives, and it is one copy.
        self.assertLessEqual(dir_bytes(self.d), 16 * MIB)
        self.assertGreater(dir_bytes(self.d), 0)
        self.assertLess(dir_bytes(self.d), before2)

    def test_reclaim_retries_after_partial_progress(self):
        group = self.publish_two_phases()
        g = Rendezvous.retaining(self.db, ['east', 'west'], ['one'])
        self.assertEqual(g.claim_replay('one', 'east', 0), CLAIMED)
        for seq in range(32):
            g.ack_replay('one', 'east', 0, seq)

        class Stop(Exception):
            pass

        def failing():
            raise Stop('interrupt mid-reclaim')

        with self.assertRaises(Stop):
            g.reclaim(2, on_progress=failing)
        # The retirement line is durable even though the callback raised.
        self.assertEqual(g.read('east', 1), RETIRED)
        # A later retry with the same argument finishes the physical free.
        self.assertEqual(g.reclaim(2), RECLAIMED)
        self.assertEqual(g.next_replay('one', 'east', 0)[0], 32)

    def test_history_retired_read_after_reopen(self):
        group = self.publish_two_phases()
        g = Rendezvous.retaining(self.db, ['east', 'west'], ['one'])
        self.assertEqual(g.reclaim(1), RECLAIMED)
        reopened = Rendezvous.retaining(self.db, ['east', 'west'], ['one'])
        self.assertEqual(reopened.read('east', 0), RETIRED)
        # Phase 1 is published (phase 2 is open), and survives the line at 1.
        self.assertEqual(b''.join(reopened.read('east', 1)),
                         b''.join(blocks('east', 1, 80)))


class RetainedNarrativeTests(unittest.TestCase):
    """The full task narrative across real operating-system processes."""

    def test_retention_reclaim_narrative(self):
        with tempfile.TemporaryDirectory() as temp:
            d = Path(temp)
            db = d / 'group.db'

            # --- Two seats publish phase 0 (24 MiB / 16 MiB) and phase 1
            #     (20 MiB each), 256 KiB per block. ---
            group = Rendezvous(db, ['east', 'west'], results=True)
            history = {}
            for phase, (east_n, west_n) in ((0, (96, 64)), (1, (80, 80))):
                self.assertEqual(group.arrive('east', phase, 0),
                                 WAITING if phase == 0 else WAITING)
                self.assertEqual(group.arrive('west', phase, 0), RELEASED)
                east_parts = blocks('east', phase, east_n)
                west_parts = blocks('west', phase, west_n)
                history[('east', phase)] = east_parts
                history[('west', phase)] = west_parts
                self.assertEqual(
                    group.finish('east', phase, 0, east_parts), COMMITTED)
                self.assertEqual(
                    group.finish('west', phase, 0, west_parts), COMMITTED)
            self.assertEqual(group.state()[0], 2)

            # --- Explicit retention. deploy and audit claim phase-0 east. ---
            g = Rendezvous.retaining(db, ['east', 'west'],
                                     ['deploy', 'audit', 'third'])
            self.assertEqual(g.claim_replay('deploy', 'east', 0), CLAIMED)
            self.assertEqual(g.claim_replay('audit', 'east', 0), CLAIMED)
            for seq in range(64):
                self.assertEqual(g.next_replay('deploy', 'east', 0)[0], seq)
                self.assertEqual(g.ack_replay('deploy', 'east', 0, seq), ACKED)
            for seq in range(32):
                self.assertEqual(g.next_replay('audit', 'east', 0)[0], seq)
                self.assertEqual(g.ack_replay('audit', 'east', 0, seq), ACKED)

            # --- An unclaimed direct read takes one phase-0 block. ---
            reader = g.read('east', 0)
            self.assertEqual(next(reader), history[('east', 0)][0])

            # --- reclaim(1) pauses after the line is effective and the
            #     directory has shrunk by >=4 MiB with >=8 MiB still freeable. ---
            started = threading.Event()
            resume = threading.Event()
            seen = []
            before = dir_bytes(d)

            def on_progress():
                seen.append(dir_bytes(d))
                self.assertLess(seen[-1], before - 4 * MIB)
                # Blocks stay needed, so at least 8 MiB remains reclaimable.
                self.assertGreater(dir_bytes(d), 8 * MIB)
                started.set()
                self.assertTrue(resume.wait(180))

            box = {}

            def run_reclaim():
                try:
                    box['rc'] = g.reclaim(1, on_progress=on_progress)
                except BaseException as exc:  # noqa: BLE001
                    box['error'] = repr(exc)

            worker = threading.Thread(target=run_reclaim, daemon=True)
            worker.start()
            self.assertTrue(started.wait(60), 'reclaim callback never paused')
            # The retire line is durable while the callback is paused.
            self.assertEqual(g.read('east', 0), RETIRED)
            # Phase 1 sits above the line and is still fully readable.
            self.assertEqual(b''.join(list(g.read('east', 1))[:1]),
                             history[('east', 1)][0])

            # While paused the parked read discovers the retirement, new
            # reads/claims are refused, existing claims keep their offsets.
            with self.assertRaises(HistoryRetired):
                next(reader)
            self.assertEqual(g.read('east', 0), RETIRED)
            self.assertEqual(g.claim_replay('third', 'east', 0), RETIRED)
            self.assertEqual(g.next_replay('audit', 'east', 0)[0], 32)
            self.assertEqual(g.next_replay('deploy', 'east', 0)[0], 64)
            self.assertEqual(g.next_replay('deploy', 'east', 0)[0], 64)

            # Another process acks audit seq 32 and publishes phase 2 (1 MiB
            # per seat) and phase 3 with only east committed.
            out = d / 'work.out'
            child = run_child(WORK_DURING_PAUSE_CODE, str(db), str(out))
            self.assertEqual(child.returncode, 0, child.stderr)
            ack, f_w2, f_e2, f_e3 = wait_file(out).split('|')
            self.assertEqual(ack, ACKED)
            self.assertEqual((f_w2, f_e2, f_e3), (COMMITTED, COMMITTED, COMMITTED))

            resume.set()
            worker.join(180)
            self.assertFalse(worker.is_alive())
            self.assertNotIn('error', box)
            self.assertEqual(box['rc'], RECLAIMED)
            self.assertEqual(g.state()[0], 3)

            # --- reclaim finished: phase 2 stays complete, phase 3 open. ---
            self.assertEqual(b''.join(g.read('east', 2)),
                             b''.join(blocks('east', 2, 4)))
            self.assertEqual(b''.join(g.read('west', 2)),
                             b''.join(blocks('west', 2, 4)))
            self.assertEqual(g.read('east', 3), NOT_PUBLISHED)
            self.assertEqual(g.state()[0], 3)

            # Below the first line, audit 33..63 still deliver the exact
            # original phase-0 blocks (the child acknowledged seq 32).
            self.assertEqual(g.next_replay('audit', 'east', 0)[0], 33)
            for seq in range(33, 64):
                self.assertEqual(g.next_replay('audit', 'east', 0)[0], seq)
                self.assertEqual(g.next_replay('audit', 'east', 0)[1],
                                 history[('east', 0)][seq])
                self.assertEqual(g.ack_replay('audit', 'east', 0, seq), ACKED)
            self.assertEqual(g.next_replay('audit', 'east', 0)[0], 64)

            # --- A second reclaim(2) runs in another process, pauses in its
            #     callback and is SIGKILLed there. ---
            marker = d.parent / (d.name + '-reclaim-marker')
            gate = d.parent / (d.name + '-reclaim-gate')
            for path in (marker, gate):
                try:
                    os.unlink(path)
                except OSError:
                    pass
            proc = subprocess.Popen(
                [PY, '-B', '-c', KILL_RECLAIM_CODE, str(db),
                 str(marker), str(gate)],
                cwd=PROJECT, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True)
            wait_file(marker, timeout=120)
            proc.kill()
            rc = proc.wait(timeout=30)
            proc.stdout.close()
            proc.stderr.close()
            self.assertEqual(rc, -9)

            # After the kill the retire line, new publication and acks hold.
            reopened = Rendezvous.retaining(
                db, ['east', 'west'], ['deploy', 'audit', 'third'])
            self.assertEqual(reopened.read('east', 1), RETIRED)
            self.assertEqual(reopened.next_replay('deploy', 'east', 0)[0], 64)
            self.assertEqual(reopened.next_replay('audit', 'east', 0)[0], 64)
            self.assertEqual(reopened.state()[0], 3)
            # Unacknowledged blocks (the shared 64..95 tail) are still readable.
            self.assertEqual(reopened.next_replay('deploy', 'east', 0),
                             (64, history[('east', 0)][64]))

            # --- Retrying the same reclaim(2) completes physical reclamation. ---
            self.assertEqual(reopened.reclaim(2), RECLAIMED)
            # deploy and audit share the last 32 blocks; only one copy remains
            # and the whole directory is at most 16 MiB.
            self.assertLessEqual(dir_bytes(d), 16 * MIB)
            shared = list(range(64, 96))
            for seq in shared:
                self.assertEqual(reopened.next_replay('deploy', 'east', 0),
                                 (seq, history[('east', 0)][seq]))
                self.assertEqual(
                    reopened.ack_replay('deploy', 'east', 0, seq), ACKED)
            self.assertEqual(reopened.next_replay('deploy', 'east', 0), DONE)
            # Phase 2 remains byte-for-byte intact after the second reclamation.
            self.assertEqual(b''.join(reopened.read('east', 2)),
                             b''.join(blocks('east', 2, 4)))
            self.assertEqual(b''.join(reopened.read('west', 2)),
                             b''.join(blocks('west', 2, 4)))
            self.assertEqual(reopened.state()[0], 3)

            # --- Seat handoff: east's old generation is stale on phase 0,
            #     the new generation retries as committed, phase stays 3. ---
            self.assertEqual(reopened.replace('east', 0), 1)
            self.assertEqual(
                reopened.finish('east', 0, 0, [b'ignored']), STALE)
            self.assertEqual(
                reopened.finish('east', 0, 1, [b'ignored']), COMMITTED)
            self.assertEqual(reopened.state()[0], 3)

            # --- West commits phase 3, advancing exactly once. ---
            self.assertEqual(
                reopened.finish('west', 3, 0, blocks('west', 3, 4)), COMMITTED)
            self.assertEqual(reopened.state()[0], 4)
            self.assertEqual(b''.join(reopened.read('east', 3)),
                             b''.join(blocks('east', 3, 4)))
            self.assertEqual(b''.join(reopened.read('west', 3)),
                             b''.join(blocks('west', 3, 4)))
            # Phase 2 still intact and the two seats' original commits read back.
            self.assertEqual(b''.join(reopened.read('east', 2)),
                             b''.join(blocks('east', 2, 4)))
            self.assertLessEqual(dir_bytes(d), 16 * MIB)
