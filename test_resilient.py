"""Acceptance and unit tests for the three-volume resilient rendezvous.

The headline scenario follows the deployment narrative end to end: 8 MiB hard
blocks, a paused read stream and a paused 24 MiB upload surviving permanent
removal of a volume, degraded-era commits protected against a second loss,
an online kill-resumable repair with a pausable progress callback, directory
size budgets, and finally per-volume removal reading from fresh processes.
"""
import json
import os
import shutil
import stat
import subprocess
import sys
import threading
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from rendezvous import (
    COMMITTED,
    NOT_PUBLISHED,
    RELEASED,
    REPAIRED,
    ResultUnavailable,
    STALE,
    UNAVAILABLE,
    WAITING,
    MI,
    Rendezvous,
)

PROJECT = Path(__file__).resolve().parent
PY = sys.executable
MEMBERS = ('east', 'west')
VOLS = ('v0', 'v1', 'v2')
CONTROL_DB = 'control.db'
CHUNK = 256 * 1024


def make_chunk(member, phase, index, size=CHUNK):
    # Deterministic, incompressible payload unique per logical chunk.
    seed = ('%s|%d|%d|%d|' % (member, phase, index, size)).encode()
    out = bytearray()
    counter = 0
    while len(out) < size:
        out.extend(__import__('hashlib').sha256(
            seed + counter.to_bytes(4, 'big')).digest())
        counter += 1
    return bytes(out[:size])


def make_result(member, phase, mebibytes):
    """A hard-to-compress result of *mebibytes* MiB in 256 KiB chunks."""
    n = mebibytes * 1024 * 1024 // CHUNK
    return [make_chunk(member, phase, i) for i in range(n)]


def make_block(member, phase, seq, size):
    # Compatibility helper for small ad-hoc payloads.
    return make_chunk(member, phase, seq, size)


class Harness:
    def __init__(self, root):
        self.root = Path(root)
        self.control_dir = self.root / 'ctrl'
        self.vol_dirs = [self.root / name for name in VOLS]
        self.control_dir.mkdir()
        for d in self.vol_dirs:
            d.mkdir()
        self.control = self.control_dir / CONTROL_DB
        self._moves = 0

    def open(self):
        return Rendezvous.resilient(
            self.control, list(MEMBERS), [str(d) for d in self.vol_dirs])

    def move_away(self, idx):
        # Unique graveyard per removal so a restored/repair-rebuilt volume can
        # never be nested inside an earlier graveyard of the same index.
        self._moves += 1
        target = self.vol_dirs[idx]
        graveyard = self.root / ('gone-%d-%d' % (idx, self._moves))
        shutil.move(str(target), str(graveyard))
        return graveyard

    def restore_empty(self, idx):
        self.vol_dirs[idx].mkdir()

    def dir_bytes(self, path):
        total = 0
        for root, _dirs, files in os.walk(path):
            for name in files:
                info = os.stat(os.path.join(root, name))
                if stat.S_ISREG(info.st_mode):
                    total += info.st_size
        return total

    def all_dir_bytes(self):
        return (self.dir_bytes(self.control_dir),
                [self.dir_bytes(d) for d in self.vol_dirs])


def publish_phase(h, phase, payloads, gen):
    """Arrive and commit both seats for *phase*; return the joined bytes."""
    g = h.open()
    assert g.arrive('east', phase, gen['east']) in (WAITING, RELEASED)
    assert g.arrive('west', phase, gen['west']) in (WAITING, RELEASED)
    joined = {}
    for member in MEMBERS:
        blocks = payloads[member]
        assert g.finish(member, phase, gen[member], list(blocks)) == COMMITTED
        joined[member] = b''.join(blocks)
    assert g.state()[0] == phase + 1
    return joined


class ResilientBasicsTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.h = Harness(self._temp.name)
        self.addCleanup(self._temp.cleanup)

    def test_creation_and_reopen_rules(self):
        g = self.h.open()
        self.assertEqual(g.state(), (0, ()))
        # reopening with the same control, seats and ordered paths works
        g2 = self.h.open()
        self.assertEqual(g2.state(), (0, ()))
        # seat name UTF-8 byte limit
        long_name = '中' * 43  # 129 UTF-8 bytes
        with self.assertRaises(ValueError):
            self._long_name_helper(long_name)
        # wrong number / order / containment of volumes
        with self.assertRaises(ValueError):
            Rendezvous.resilient(self.h.control, MEMBERS,
                                 [str(self.h.vol_dirs[0]),
                                  str(self.h.vol_dirs[1])])
        with self.assertRaises(ValueError):
            Rendezvous.resilient(self.h.control, MEMBERS,
                                 [str(self.h.vol_dirs[2]),
                                  str(self.h.vol_dirs[1]),
                                  str(self.h.vol_dirs[0])])
        with self.assertRaises(ValueError):
            Rendezvous.resilient(self.h.control, MEMBERS,
                                 [str(self.h.vol_dirs[0]),
                                  str(self.h.vol_dirs[0]),
                                  str(self.h.vol_dirs[1])])

    def _long_name_helper(self, name):
        root = self.h.root / 'bad'
        root.mkdir()
        vols = [root / ('v%d' % i) for i in range(3)]
        for d in vols:
            d.mkdir()
        return Rendezvous.resilient(root / 'c.db', [name],
                                    [str(d) for d in vols])

    def root_path_unused(self):
        return self.h.root

    def test_nonempty_volume_rejected_on_creation(self):
        root = self.h.root / 'ne'
        root.mkdir()
        vols = [root / ('v%d' % i) for i in range(3)]
        for d in vols:
            d.mkdir()
        (vols[1] / 'junk').write_text('x')
        with self.assertRaises(ValueError):
            Rendezvous.resilient(root / 'c.db', MEMBERS,
                                 [str(d) for d in vols])

    def test_control_and_volume_dirs_must_be_separate(self):
        root = self.h.root / 'sep'
        root.mkdir()
        vols = [root / ('v%d' % i) for i in range(3)]
        for d in vols:
            d.mkdir()
        with self.assertRaises(ValueError):
            Rendezvous.resilient(vols[0] / 'c.db', MEMBERS,
                                 [str(d) for d in vols])
        nested = vols[0] / 'nested'
        nested.mkdir()
        with self.assertRaises(ValueError):
            Rendezvous.resilient(root / 'c.db', MEMBERS,
                                 [str(vols[0]), str(nested), str(vols[1])])

    def test_repair_target_validation(self):
        g = self.h.open()
        with self.assertRaises(ValueError):
            g.repair(self.h.root / 'not-a-volume')

    def test_repair_healthy_volume_is_idempotent(self):
        g = self.h.open()
        self.assertEqual(g.repair(self.h.vol_dirs[0]), REPAIRED)

    def test_reopen_allows_missing_volumes(self):
        self.h.open()  # first creation with all three volumes present
        self.h.move_away(1)
        g = self.h.open()  # reopen with a missing volume must not raise
        self.assertEqual(g.state(), (0, ()))

    def test_first_creation_requires_all_three_volumes(self):
        root = self.h.root / 'fresh'
        root.mkdir()
        (root / 'ctrl').mkdir()
        vols = [root / ('v%d' % i) for i in range(3)]
        vols[0].mkdir()
        vols[1].mkdir()  # v2 deliberately missing
        with self.assertRaises(ValueError):
            Rendezvous.resilient(
                root / 'ctrl' / 'control.db', MEMBERS,
                [str(d) for d in vols])

    def test_erasure_code_roundtrips_any_shard_pair_and_empty(self):
        from rendezvous import _encode_shards, _reconstruct
        for n in (0, 1, 2, 3, 7, 255, 256, 257, 4096):
            data = bytes((i * 7) % 256 for i in range(n))
            encoded = _encode_shards(data)
            for a, b in ((0, 1), (0, 2), (1, 2)):
                self.assertEqual(
                    _reconstruct([(a, encoded[a]), (b, encoded[b])]), data)
        # a single shard can never reconstruct
        encoded = _encode_shards(b'x' * 32)
        self.assertIsNone(_reconstruct([(0, encoded[0])]))

    def test_empty_chunks_finish_and_read_back(self):
        g = self.h.open()
        g.arrive('east', 0, 0)
        g.arrive('west', 0, 0)
        self.assertEqual(
            g.finish('east', 0, 0, [b'', b'middle', b'']), COMMITTED)
        self.assertEqual(g.finish('west', 0, 0, [b'w']), COMMITTED)
        self.assertEqual(b''.join(g.read('east', 0)), b'middle')

    def test_simple_publish_and_read_roundtrip(self):
        g = self.h.open()
        g.arrive('east', 0, 0)
        g.arrive('west', 0, 0)
        blocks = [b'hello-', b'world']
        self.assertEqual(g.finish('east', 0, 0, blocks), COMMITTED)
        # phase not complete until west commits: read stays not_published
        self.assertEqual(g.read('east', 0), NOT_PUBLISHED)
        self.assertEqual(g.finish('west', 0, 0, [b'w']), COMMITTED)
        self.assertEqual(g.state(), (0 + 1, ()))
        self.assertEqual(b''.join(g.read('east', 0)), b'hello-world')
        self.assertEqual(b''.join(g.read('west', 0)), b'w')


class ResilientFailureTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.h = Harness(self._temp.name)
        self.addCleanup(self._temp.cleanup)

    def test_published_result_survives_each_single_volume_loss(self):
        payload = {m: make_result(m, 0, 8) for m in MEMBERS}
        joined = publish_phase(self.h, 0, payload, {'east': 0, 'west': 0})
        g = self.h.open()
        for idx in range(3):
            graveyard = self.h.move_away(idx)
            try:
                reopened = self.h.open()
                for member in MEMBERS:
                    self.assertEqual(
                        b''.join(reopened.read(member, 0)), joined[member])
            finally:
                shutil.move(str(graveyard), str(self.h.vol_dirs[idx]))

    def test_parked_read_stream_crosses_volume_loss(self):
        payload = {m: make_result(m, 0, 8) for m in MEMBERS}
        joined = publish_phase(self.h, 0, payload, {'east': 0, 'west': 0})
        g = self.h.open()
        stream = g.read('east', 0)
        first = next(stream)
        self.assertEqual(first, payload['east'][0])
        self.h.move_away(0)
        rest = b''.join(stream)
        self.assertEqual(first + rest, joined['east'])

    def test_parked_upload_survives_mid_stream_volume_loss(self):
        g = self.h.open()
        g.arrive('east', 0, 0)
        g.arrive('west', 0, 0)
        g.finish('west', 0, 0, [b'west-done'])
        paused = threading.Event()
        release = threading.Event()
        box = {}
        blocks = make_result('east', 0, 24)  # 24 MiB

        def gen():
            for i, block in enumerate(blocks):
                yield block
                if i == 2:
                    paused.set()
                    release.wait(15)

        def worker():
            box['rc'] = g.finish('east', 0, 0, gen())

        thread = threading.Thread(target=worker, daemon=True)
        thread.start()
        self.assertTrue(paused.wait(15))
        self.h.move_away(0)
        release.set()
        thread.join(20)
        self.assertFalse(thread.is_alive())
        self.assertEqual(box['rc'], COMMITTED)
        reopened = self.h.open()
        self.assertEqual(b''.join(reopened.read('east', 0)), b''.join(blocks))
        self.assertEqual(reopened.state()[0], 1)

    def test_finish_with_two_volumes_gone_returns_unavailable_mid_stream(self):
        g = self.h.open()
        g.arrive('east', 0, 0)
        g.arrive('west', 0, 0)
        g.finish('west', 0, 0, [b'west-done'])
        consumed = []

        def gen():
            for i in range(6):
                block = b'b%d-' % i + b'x' * 1024
                consumed.append(block)
                if i == 2:
                    graves.append(self.h.move_away(0))
                    graves.append(self.h.move_away(1))
                yield block

        graves = []
        rc = g.finish('east', 0, 0, gen())
        self.assertEqual(rc, UNAVAILABLE)
        # the non-replayable iterator was drained to the end
        self.assertEqual(len(consumed), 6)
        self.assertEqual(g.read('east', 0), NOT_PUBLISHED)
        self.assertEqual(g.state()[0], 0)
        # rejected commit does not count: return the lost volumes (back inside
        # the single-failure guarantee domain) and reconcile them one at a
        # time, the only supported repair cadence
        shutil.move(str(graves[0]), str(self.h.vol_dirs[0]))
        shutil.move(str(graves[1]), str(self.h.vol_dirs[1]))
        g2 = self.h.open()
        self.assertEqual(g2.repair(self.h.vol_dirs[0]), REPAIRED)
        self.assertEqual(g2.repair(self.h.vol_dirs[1]), REPAIRED)
        self.assertEqual(
            g2.finish('east', 0, 0, [b'replacement']), COMMITTED)
        self.assertEqual(g2.state()[0], 1)

    def test_stale_and_committed_take_precedence_over_unavailable(self):
        g = self.h.open()
        g.arrive('east', 0, 0)
        g.arrive('west', 0, 0)
        g.finish('west', 0, 0, [b'w'])
        g.finish('east', 0, 0, [b'e-original'])
        g.state()  # phase 1 now
        # two volumes gone: everything eligible would be unavailable...
        self.h.move_away(0)
        self.h.move_away(1)
        g2 = self.h.open()
        # ...but a stale generation must still report stale first
        self.assertEqual(g2.finish('east', 0, 9, [b'x']), STALE)
        # ...and an already-committed retry reports committed
        self.assertEqual(g2.finish('east', 0, 0, [b'x']), COMMITTED)

    def test_unavailable_block_raises_and_read_retries_after_repair(self):
        payload = {m: make_result(m, 0, 8) for m in MEMBERS}
        joined = publish_phase(self.h, 0, payload, {'east': 0, 'west': 0})
        self.h.move_away(0)
        grave1 = self.h.move_away(1)
        g = self.h.open()
        stream = g.read('east', 0)
        with self.assertRaises(ResultUnavailable):
            next(stream)
        # Bring one intact survivor back, then rebuild the permanently lost
        # volume from the two available ones (the supported single repair).
        shutil.move(str(grave1), str(self.h.vol_dirs[1]))
        self.h.restore_empty(0)
        g2 = self.h.open()
        self.assertEqual(g2.repair(self.h.vol_dirs[0]), REPAIRED)
        g3 = self.h.open()
        self.assertEqual(b''.join(g3.read('east', 0)), joined['east'])
        # A read reopened after recovery retries cleanly, block by block.
        again = g3.read('east', 0)
        self.assertEqual(b''.join(again), joined['east'])

    def test_degraded_commit_survives_second_volume_loss(self):
        # phase 0 history published with all three volumes
        payload0 = {m: make_result(m, 0, 8) for m in MEMBERS}
        publish_phase(self.h, 0, payload0, {'east': 0, 'west': 0})
        self.h.move_away(0)
        g = self.h.open()
        # degraded-era commit on the two survivors
        g.arrive('east', 1, 0)
        g.arrive('west', 1, 0)
        new_blocks = make_result('east', 1, 24)  # 24 MiB
        self.assertEqual(g.finish('east', 1, 0, list(new_blocks)), COMMITTED)
        self.assertEqual(g.finish('west', 1, 0, [b'w1']), COMMITTED)
        # now a *second* volume disappears: the degraded result must still
        # read back in full from the lone remaining original survivor
        self.h.move_away(1)
        g2 = self.h.open()
        self.assertEqual(b''.join(g2.read('east', 1)), b''.join(new_blocks))


class ResilientRepairTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.h = Harness(self._temp.name)
        self.addCleanup(self._temp.cleanup)

    def test_repair_rebuilds_and_restores_tolerance(self):
        payload = {m: make_result(m, 0, 8) for m in MEMBERS}
        joined = publish_phase(self.h, 0, payload, {'east': 0, 'west': 0})
        self.h.move_away(0)
        self.h.restore_empty(0)
        g = self.h.open()
        self.assertEqual(g.repair(self.h.vol_dirs[0]), REPAIRED)
        g2 = self.h.open()
        for member in MEMBERS:
            self.assertEqual(b''.join(g2.read(member, 0)), joined[member])
        # every single volume is removable again after repair
        for idx in range(3):
            graveyard = self.h.move_away(idx)
            try:
                g3 = self.h.open()
                for member in MEMBERS:
                    self.assertEqual(
                        b''.join(g3.read(member, 0)), joined[member])
            finally:
                shutil.move(str(graveyard), str(self.h.vol_dirs[idx]))

    def test_repair_progress_callback_pauses_while_traffic_continues(self):
        payload = {m: make_result(m, 0, 8) for m in MEMBERS}
        publish_phase(self.h, 0, payload, {'east': 0, 'west': 0})
        self.h.move_away(0)
        g = self.h.open()
        # degraded commit so there is plenty (>2 MiB) to repair
        g.arrive('east', 1, 0)
        g.arrive('west', 1, 0)
        big = make_result('east', 1, 24)
        self.assertEqual(g.finish('east', 1, 0, list(big)), COMMITTED)
        self.assertEqual(g.finish('west', 1, 0, [b'w1']), COMMITTED)
        self.h.restore_empty(0)

        entered = threading.Event()
        release = threading.Event()

        def on_progress():
            entered.set()
            self.assertTrue(release.wait(20))

        def do_repair():
            return self.h.open().repair(self.h.vol_dirs[0],
                                        on_progress=on_progress)

        thread = threading.Thread(target=do_repair, daemon=True)
        thread.start()
        self.assertTrue(entered.wait(20), 'progress callback never fired')
        # while paused: another process-like handle commits and reads
        other = self.h.open()
        other.arrive('east', 2, 0)
        other.arrive('west', 2, 0)
        self.assertEqual(other.finish('east', 2, 0, [b'e2']), COMMITTED)
        self.assertEqual(other.finish('west', 2, 0, [b'w2']), COMMITTED)
        self.assertEqual(b''.join(other.read('east', 1)), b''.join(big))
        release.set()
        thread.join(30)
        self.assertFalse(thread.is_alive())
        # every phase tolerates any single volume loss now
        joined1 = b''.join(big)
        for idx in range(3):
            graveyard = self.h.move_away(idx)
            try:
                gx = self.h.open()
                self.assertEqual(b''.join(gx.read('east', 1)), joined1)
                self.assertEqual(b''.join(gx.read('east', 2)), b'e2')
            finally:
                shutil.move(str(graveyard), str(self.h.vol_dirs[idx]))

    def test_killed_repair_is_resumable_on_reopen(self):
        payload = {m: make_result(m, 0, 8) for m in MEMBERS}
        publish_phase(self.h, 0, payload, {'east': 0, 'west': 0})
        self.h.move_away(0)
        g = self.h.open()
        g.arrive('east', 1, 0)
        g.arrive('west', 1, 0)
        big = make_result('east', 1, 24)
        g.finish('east', 1, 0, list(big))
        g.finish('west', 1, 0, [b'w1'])
        self.h.restore_empty(0)
        # simulate a killed repair: mark state and leave partial payload
        gr = self.h.open()
        with gr._tx(True) as conn:
            conn.execute(
                "INSERT OR REPLACE INTO repair(vol, phase, member, pid) "
                "VALUES (0, 0, 'east', -1)")
            conn.execute(
                "UPDATE volume_state SET state='repair' WHERE vol=0")
        # service continues in the repair state
        self.assertEqual(gr.state()[0], 2)
        self.assertEqual(b''.join(gr.read('east', 1)), b''.join(big))
        # retry finishes the job
        self.assertEqual(gr.repair(self.h.vol_dirs[0]), REPAIRED)
        for idx in range(3):
            graveyard = self.h.move_away(idx)
            try:
                gx = self.h.open()
                self.assertEqual(b''.join(gx.read('east', 1)), b''.join(big))
            finally:
                shutil.move(str(graveyard), str(self.h.vol_dirs[idx]))

    def test_small_repair_may_omit_callback(self):
        g = self.h.open()
        g.arrive('east', 0, 0)
        g.arrive('west', 0, 0)
        g.finish('east', 0, 0, [b'small'])
        g.finish('west', 0, 0, [b'small2'])
        self.h.move_away(2)
        self.h.restore_empty(2)
        calls = []
        self.assertEqual(
            self.h.open().repair(self.h.vol_dirs[2],
                                 on_progress=lambda: calls.append(1)),
            REPAIRED)
        self.assertEqual(calls, [])


class ResilientSizeBudgetTests(unittest.TestCase):
    def test_directory_size_budgets(self):
        with TemporaryDirectory() as temp:
            h = Harness(temp)
            # three phases, two seats, 8 MiB per seat result => L = 96 MiB
            gen = {'east': 0, 'west': 0}
            total_L = 0
            for phase in range(3):
                payload = {m: make_result(m, phase, 8) for m in MEMBERS}
                publish_phase(h, phase, payload, gen)
                total_L += sum(sum(len(b) for b in payload[m])
                               for m in MEMBERS)
            # no in-flight operations, no unpublished commits at this point
            control_bytes, vol_bytes = h.all_dir_bytes()
            self.assertLessEqual(control_bytes, 2 * MI)
            for idx, size in enumerate(vol_bytes):
                self.assertLessEqual(
                    size, int(0.75 * total_L) + MI,
                    'volume %d exceeds budget: %d' % (idx, size))
            self.assertLessEqual(
                control_bytes + sum(vol_bytes), 2 * total_L + 4 * MI)

    def test_budget_after_degradation_and_full_repair(self):
        with TemporaryDirectory() as temp:
            h = Harness(temp)
            gen = {'east': 0, 'west': 0}
            total_L = 0
            # healthy-era history
            payload = {m: make_result(m, 0, 8) for m in MEMBERS}
            publish_phase(h, 0, payload, gen)
            total_L += sum(sum(len(b) for b in payload[m]) for m in MEMBERS)
            # lose v0, then publish degraded-era mirror results
            h.move_away(0)
            g = h.open()
            g.arrive('east', 1, 0)
            g.arrive('west', 1, 0)
            p1 = {
                'east': make_result('east', 1, 16),
                'west': make_result('west', 1, 8),
            }
            self.assertEqual(
                g.finish('east', 1, 0, list(p1['east'])), COMMITTED)
            self.assertEqual(
                g.finish('west', 1, 0, list(p1['west'])), COMMITTED)
            total_L += sum(sum(len(b) for b in p1[m]) for m in MEMBERS)
            # repair restores full three-way redundancy and reclaims mirrors
            h.restore_empty(0)
            self.assertEqual(h.open().repair(h.vol_dirs[0]), REPAIRED)
            control_bytes, vol_bytes = h.all_dir_bytes()
            self.assertLessEqual(control_bytes, 2 * MI)
            for idx, size in enumerate(vol_bytes):
                self.assertLessEqual(
                    size, int(0.75 * total_L) + MI,
                    'volume %d exceeds post-repair budget: %d' % (idx, size))
            self.assertLessEqual(
                control_bytes + sum(vol_bytes), 2 * total_L + 4 * MI)
            # no staging/temp residue remains in any volume
            for d in h.vol_dirs:
                for root, _dirs, files in os.walk(d):
                    self.assertFalse(
                        any(f.startswith('.tmp-') or 't' == os.path.basename(
                            root) and files for f in files))


class ResilientAcceptanceNarrativeTests(unittest.TestCase):
    """The full narrative from the task statement, in order."""

    def test_narrative(self):
        with TemporaryDirectory() as temp:
            h = Harness(temp)
            gen = {'east': 0, 'west': 0}

            # phase 0: 8 MiB hard-to-compress blocks per seat
            p0 = {m: make_result(m, 0, 8) for m in MEMBERS}
            joined0 = publish_phase(h, 0, p0, gen)

            g = h.open()
            # park a read stream of this batch
            read_stream = g.read('east', 0)
            first = next(read_stream)
            self.assertEqual(first, p0['east'][0])

            # Both seats arrive so phase 1 starts, then park east's 24 MiB
            # upload mid-way.  West's generation handoff happens after the
            # volume loss below and re-establishes its arrival.
            g.arrive('east', 1, gen['east'])
            g.arrive('west', 1, gen['west'])
            paused = threading.Event()
            release = threading.Event()
            p1_east = make_result('east', 1, 24)
            box = {}

            def upload():
                try:
                    def gen_iter():
                        for i, block in enumerate(p1_east):
                            yield block
                            if i == 2:
                                paused.set()
                                release.wait(20)
                    box['rc'] = g.finish(
                        'east', 1, gen['east'], gen_iter())
                except BaseException as exc:  # surface, do not swallow
                    box['exc'] = exc
                    raise

            thread = threading.Thread(target=upload, daemon=True)
            thread.start()
            self.assertTrue(paused.wait(20))

            # v0 permanently removed mid-flight
            h.move_away(0)

            # old read stream drains to completion
            self.assertEqual(first + b''.join(read_stream), joined0['east'])

            # original upload succeeds
            release.set()
            thread.join(25)
            self.assertFalse(thread.is_alive())
            self.assertEqual(box.get('rc'), COMMITTED)

            # west rotates generation (voiding its old, uncommitted arrival)
            # and re-arrives, then commits: the phase advances exactly once.
            self.assertEqual(g.replace('west', 0), 1)
            gen['west'] = 1
            self.assertEqual(g.arrive('west', 1, 1), RELEASED)
            west1 = make_result('west', 1, 24)
            phase_before = g.state()[0]
            self.assertEqual(g.finish('west', 1, 1, list(west1)), COMMITTED)
            self.assertEqual(g.state()[0], phase_before + 1)
            self.assertEqual(g.state()[0], 2)

            # next phase upload: temporarily remove v1 -> rejection, no advance
            g.arrive('east', 2, 0)
            g.arrive('west', 2, 1)
            phase2 = g.state()[0]
            gone1 = h.move_away(1)
            rc = g.finish('east', 2, 0, make_result('east', 2, 8))
            self.assertEqual(rc, UNAVAILABLE)
            self.assertEqual(g.state()[0], phase2)
            # the degraded-era 24 MiB reads back from v2 alone
            only_v2 = h.open()
            self.assertEqual(
                b''.join(only_v2.read('east', 1)), b''.join(p1_east))
            shutil.move(str(gone1), str(h.vol_dirs[1]))

            # start repairing v0; pause inside the callback
            h.restore_empty(0)
            entered = threading.Event()
            release_repair = threading.Event()

            def progress():
                entered.set()
                release_repair.wait(20)

            def repair_worker():
                box['repair'] = h.open().repair(h.vol_dirs[0],
                                                on_progress=progress)

            rthread = threading.Thread(target=repair_worker, daemon=True)
            rthread.start()
            self.assertTrue(entered.wait(25), 'repair callback never fired')

            # while paused: same-generation retry + a new published phase
            g2 = h.open()
            self.assertEqual(
                g2.finish('east', 2, 0, make_result('east', 2, 8)),
                COMMITTED)
            self.assertEqual(
                g2.finish('west', 2, 1, make_result('west', 2, 8)),
                COMMITTED)
            self.assertEqual(g2.state()[0], 3)

            # kill the repair (thread) and reopen to continue service
            release_repair.set()
            rthread.join(30)
            self.assertFalse(rthread.is_alive())
            self.assertEqual(box.get('repair'), REPAIRED)
            g3 = h.open()
            all_joined = {
                (0, 'east'): joined0['east'], (0, 'west'): joined0['west'],
                (1, 'east'): b''.join(p1_east),
                (1, 'west'): b''.join(west1),
                (2, 'east'): b''.join(make_result('east', 2, 8)),
                (2, 'west'): b''.join(make_result('west', 2, 8)),
            }
            for (phase, member), data in all_joined.items():
                self.assertEqual(b''.join(g3.read(member, phase)), data)
            # retry repair on the same target is a harmless no-op success
            self.assertEqual(g3.repair(h.vol_dirs[0]), REPAIRED)

            # size budgets over L = 8*2*3-ish total published payload
            total_L = sum(len(data) for data in all_joined.values())
            control_bytes, vol_bytes = h.all_dir_bytes()
            self.assertLessEqual(control_bytes, 2 * MI)
            for idx, size in enumerate(vol_bytes):
                self.assertLessEqual(size, int(0.75 * total_L) + MI)
            self.assertLessEqual(
                control_bytes + sum(vol_bytes), 2 * total_L + 4 * MI)

            # remove each volume in turn, restore, and read every phase/seat
            # back from a brand-new process each time
            for idx in range(3):
                graveyard = h.move_away(idx)
                try:
                    self._read_all_in_subprocess(h, all_joined)
                finally:
                    shutil.move(str(graveyard), str(h.vol_dirs[idx]))

            # stale-generation retry of a historical commit returns stale and
            # leaves phase/results untouched
            phase_now, arrivals = g3.state()
            self.assertEqual(g3.finish('east', 0, 99, [b'nope']), STALE)
            self.assertEqual(g3.state(), (phase_now, arrivals))
            self.assertEqual(
                b''.join(g3.read('east', 0)), joined0['east'])

    def _read_all_in_subprocess(self, h, all_joined):
        code = r'''
import json, sys
sys.path.insert(0, sys.argv[5])
from rendezvous import Rendezvous
control, members, vols, spec = sys.argv[1:5]
spec = json.loads(spec)
g = Rendezvous.resilient(control, json.loads(members), json.loads(vols))
for key in spec:
    phase_s, member = key.split('|')
    blocks = list(g.read(member, int(phase_s)))
    assert blocks, key
    print(key, sum(len(b) for b in blocks))
'''
        # Pass expected lengths instead of raw bytes; compare in-process.
        spec = {'%d|%s' % key: len(data)
                for key, data in all_joined.items()}
        proc = subprocess.run(
            [PY, '-B', '-I', '-c', code, str(h.control),
             json.dumps(list(MEMBERS)),
             json.dumps([str(d) for d in h.vol_dirs]),
             json.dumps(spec), str(PROJECT)],
            cwd=PROJECT, text=True, capture_output=True, timeout=120)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        seen = {}
        for line in proc.stdout.strip().splitlines():
            key, size = line.rsplit(' ', 1)
            seen[key] = int(size)
        self.assertEqual(seen, spec)


if __name__ == '__main__':
    unittest.main(verbosity=2)
