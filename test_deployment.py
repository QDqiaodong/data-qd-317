"""Regression tests for patch synthesis and the deployment site mirror.

The headline scenario follows the task narrative: two seats disagree on one
page (``conflict``), a merged update carries a bad old digest (the target
rejects it and the image is unchanged), a ~20 MiB update merges duplicates and
lands in page order, an ``activate`` callback is paused while another process
reads the old image and the directory is size-checked, the activator is then
SIGKILLed.  The coordinator source is moved away, the target is reopened and
activated on its own, and a later phase rewrites the same page while an old
stream, two fresh reads and idempotent retries each see the right version.
"""
import hashlib
import json
import os
import stat
import struct
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from rendezvous import (
    BUSY,
    COMMITTED,
    CONFLICT,
    Deployment,
    INSTALLED,
    INVALID_PATCH,
    NOT_PREPARED,
    NOT_PUBLISHED,
    PAGE_SIZE,
    PREIMAGE_MISMATCH,
    PREPARED,
    Rendezvous,
    WRONG_BASE,
)

PROJECT = Path(__file__).resolve().parent
PY = sys.executable
PAGE = PAGE_SIZE
MIB = 1024 * 1024


def sha(data):
    return hashlib.sha256(data).digest()


def record(page, old, new):
    return struct.pack('>I', page) + old + new


def page_bytes(tag):
    """A deterministic full page whose content identifies *tag*."""
    filler = hashlib.sha256(b'page-%d' % tag).digest()
    return (filler * (PAGE // len(filler) + 1))[:PAGE]


def run_child(code, *args, timeout=120):
    return subprocess.run([PY, '-B', '-c', code, *args], cwd=PROJECT,
                          text=True, capture_output=True, timeout=timeout)


def wait_file(path, timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if Path(path).exists():
            return Path(path).read_text()
        time.sleep(0.02)
    raise AssertionError('timed out waiting for %s' % path)


def dir_bytes(directory):
    total = 0
    for root, _, names in os.walk(directory):
        for name in names:
            info = os.stat(os.path.join(root, name))
            if stat.S_ISREG(info.st_mode):
                total += info.st_size
    return total


READ_CHILD = r'''
import hashlib, json, os, stat, sys
root, directory, out = sys.argv[1], sys.argv[2], sys.argv[3]
sys.path.insert(0, root)
from rendezvous import Deployment
dep = Deployment(directory)
phase, pages = dep.active()
data = b''.join(pages)
size = 0
for name in os.listdir(directory):
    info = os.stat(os.path.join(directory, name))
    if stat.S_ISREG(info.st_mode):
        size += info.st_size
json.dump({'phase': phase, 'digest': hashlib.sha256(data).hexdigest(),
           'n': len(data) // 65536, 'size': size}, open(out, 'w'))
'''

ACTIVATE_PAUSED = r'''
import json, os, sys, time
root, directory, phase, ready, gate, out = (
    sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4], sys.argv[5], sys.argv[6])
sys.path.insert(0, root)
from rendezvous import Deployment
dep = Deployment(directory)
def cb():
    open(ready, 'w').write('ready')
    while not os.path.exists(gate):
        time.sleep(0.02)
json.dump({'result': dep.activate(phase, on_ready=cb)}, open(out, 'w'))
'''

ACTIVATE_PLAIN = r'''
import json, sys
root, directory, phase, out = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4]
sys.path.insert(0, root)
from rendezvous import Deployment
json.dump({'result': Deployment(directory).activate(phase)}, open(out, 'w'))
'''


class PatchSynthesisTests(unittest.TestCase):
    def setUp(self):
        self._temp = tempfile.TemporaryDirectory()
        self.temp = Path(self._temp.name)
        self.addCleanup(self._temp.cleanup)
        self.db = self.temp / 'coord.db'

    def group(self, members=('west', 'east')):
        return Rendezvous(self.db, list(members), results=True)

    def phase(self, group, members_blocks, phase):
        for member in members_blocks:
            self.assertEqual(group.arrive(member, phase, 0),
                             'released' if member == list(members_blocks)[-1]
                             else 'waiting')
        for member, blocks in members_blocks.items():
            self.assertEqual(group.finish(member, phase, 0, blocks), COMMITTED)
        self.assertEqual(group.state()[0], phase + 1)

    def test_not_published_and_empty_update(self):
        g = self.group()
        self.assertEqual(g.patches(0), NOT_PUBLISHED)
        self.g = g
        self.phase(g, {'west': [b'-1'], 'east': [b'-1']}, 0)
        base, pages = g.patches(0)
        self.assertEqual(base, -1)
        self.assertEqual(list(pages), [])
        self.assertEqual(g.patches(1), NOT_PUBLISHED)

    def test_invalid_first_block_and_records(self):
        g = self.group(('s',))
        g.arrive('s', 0, 0)
        g.finish('s', 0, 0, [b'01'])
        self.assertEqual(g.state()[0], 1)
        self.assertEqual(g.patches(0), INVALID_PATCH)

        cases = [
            [b'5'],                                   # base not < phase
            [b'-2'],                                  # below the seed marker
            [b'-1', b'short'],                        # malformed record
            [b'-1', record(8192, b'\0' * 32, page_bytes(1))],  # page too high
        ]
        for index, blocks in enumerate(cases):
            db = self.temp / ('bad%d.db' % index)
            group = Rendezvous(db, ['s'], results=True)
            group.arrive('s', 0, 0)
            group.finish('s', 0, 0, blocks)
            self.assertEqual(group.patches(0), INVALID_PATCH, index)

    def test_conflicting_pages_and_duplicate_merge(self):
        g = self.group()
        old = sha(page_bytes(3))
        self.phase(g, {'west': [b'-1', record(3, old, b'W' * PAGE)],
                       'east': [b'-1', record(3, old, b'E' * PAGE)]}, 0)
        self.assertEqual(g.patches(0), CONFLICT)

        g2 = Rendezvous(self.temp / 'dup.db', ['west', 'east'], results=True)
        shared = record(1, sha(page_bytes(1)), page_bytes(101))
        west = [b'-1', record(3, sha(page_bytes(3)), page_bytes(103)),
                shared, shared]
        east = [b'-1', shared, record(0, sha(page_bytes(0)), page_bytes(100))]
        self.phase(g2, {'west': west, 'east': east}, 0)
        base, pages = g2.patches(0)
        self.assertEqual(base, -1)
        seen = list(pages)
        self.assertEqual([p for p, _, _ in seen], [0, 1, 3])
        self.assertEqual(seen[1][2], page_bytes(101))

    def test_divergent_baselines_conflict(self):
        g = self.group()
        g = Rendezvous(self.temp / 'bases.db', ['west', 'east'], results=True)
        self.phase(g, {'west': [b'-1'], 'east': [b'-1']}, 0)
        # phase 1: one seat paginates from the seed, one from phase 0
        g.arrive('west', 1, 0)
        g.arrive('east', 1, 0)
        g.finish('west', 1, 0, [b'-1'])
        g.finish('east', 1, 0, [b'0'])
        self.assertEqual(g.state()[0], 2)
        self.assertEqual(g.patches(1), CONFLICT)

    def test_format_errors_checked_before_delivery(self):
        g = self.group()
        good = record(2, sha(page_bytes(2)), page_bytes(102))
        bad = record(2, sha(page_bytes(2)), page_bytes(102))[:-1]
        self.phase(g, {'west': [b'-1', good],
                       'east': [b'-1', bad]}, 0)
        self.assertEqual(g.patches(0), INVALID_PATCH)


class DeploymentTests(unittest.TestCase):
    def setUp(self):
        self._temp = tempfile.TemporaryDirectory()
        self.temp = Path(self._temp.name)
        self.addCleanup(self._temp.cleanup)
        self.deploy = self.temp / 'deploy'
        self.coord = self.temp / 'coord.db'

    def seed(self, npages=8):
        return [page_bytes(i) for i in range(npages)]

    def image(self, deployment):
        phase, pages = deployment.active()
        return phase, list(pages)

    def test_stage_outcomes_and_input_discipline(self):
        seed = self.seed()
        dep = Deployment(self.deploy, seed)
        self.assertEqual(self.image(dep), (-1, seed))

        class Explode:
            def __iter__(self):
                raise AssertionError('unconsumed input must not be read')

        self.assertEqual(dep.stage(1, 0, Explode()), WRONG_BASE)
        self.assertEqual(dep.stage(0, -1, []), PREPARED)
        self.assertEqual(dep.stage(0, -1, Explode()), PREPARED)
        self.assertEqual(dep.stage(1, 0, Explode()), BUSY)
        self.assertEqual(dep.activate(0), INSTALLED)
        self.assertEqual(dep.stage(0, -1, Explode()), INSTALLED)
        self.assertEqual(dep.stage(1, -1, Explode()), WRONG_BASE)
        self.assertEqual(dep.activate(1), NOT_PREPARED)

    def test_invalid_input_and_exceptions_leave_nothing(self):
        seed = self.seed()
        dep = Deployment(self.deploy, seed)
        for bad in ([ (8, sha(page_bytes(8)), page_bytes(8)) ],
                    [ (1, sha(seed[1]), page_bytes(9)),
                      (1, sha(seed[1]), page_bytes(9)) ],
                    [ (2, sha(seed[2]), page_bytes(9)),
                      (1, sha(seed[1]), page_bytes(9)) ],
                    [ (1, b'short', page_bytes(9)) ],
                    [ (1, sha(seed[1]), b'tiny') ]):
            with self.assertRaises(ValueError):
                dep.stage(0, -1, bad)
            self.assertEqual(dep.activate(0), NOT_PREPARED)
            self.assertEqual(self.image(dep), (-1, seed))

        class Boom(Exception):
            pass

        def failing():
            yield (1, sha(seed[1]), page_bytes(9))
            raise Boom()

        with self.assertRaises(Boom):
            dep.stage(0, -1, failing())
        self.assertEqual(dep.activate(0), NOT_PREPARED)
        self.assertEqual(self.image(dep), (-1, seed))
        self.assertEqual(dep.stage(0, -1, [(1, sha(seed[1]), page_bytes(9))]),
                         PREPARED)

    def test_preimage_mismatch_leaves_image_unchanged(self):
        seed = self.seed()
        dep = Deployment(self.deploy, seed)
        self.assertEqual(
            dep.stage(0, -1, [(1, b'\0' * 32, page_bytes(9))]), PREIMAGE_MISMATCH)
        self.assertEqual(self.image(dep), (-1, seed))
        self.assertEqual(dep.activate(0), NOT_PREPARED)

    def test_chained_preimages_see_prepared_data(self):
        seed = self.seed()
        dep = Deployment(self.deploy, seed)
        self.assertEqual(dep.stage(0, -1, [(1, sha(seed[1]), page_bytes(10))]),
                         PREPARED)
        self.assertEqual(dep.activate(0), INSTALLED)
        # base 0 resolves page 1 to the phase 0 bytes, not the seed
        self.assertEqual(dep.stage(1, 0, [(1, sha(page_bytes(10)), page_bytes(11))]),
                         PREPARED)
        self.assertEqual(dep.activate(1), INSTALLED)
        self.assertEqual(self.image(dep)[1][1], page_bytes(11))
        self.assertEqual(dep.stage(2, 1, [(1, sha(page_bytes(10)), page_bytes(12))]),
                         PREIMAGE_MISMATCH)
        # a phase prepared before activation also verifies against the active
        # phase's own bytes for pages it rewrote
        # (seed page 2 verify against phase 1 active image)
        self.assertEqual(dep.stage(2, 1, [(2, sha(seed[2]), page_bytes(12))]),
                         PREPARED)

    def test_reopen_without_seed_and_seed_file(self):
        seed = self.seed()
        seedfile = self.temp / 'seed.bin'
        seedfile.write_bytes(b''.join(seed))
        Deployment(self.deploy, str(seedfile))
        seedfile.unlink()
        dep = Deployment(self.deploy)
        self.assertEqual(self.image(dep), (-1, seed))
        dep.stage(0, -1, [(0, sha(seed[0]), page_bytes(30))])
        self.assertEqual(dep.activate(0), INSTALLED)
        self.assertEqual(self.image(dep)[1][0], page_bytes(30))

    def test_bad_arguments(self):
        Deployment(self.deploy, self.seed(2))
        with self.assertRaises(ValueError):
            Deployment(self.deploy, self.seed(2))   # not empty
        with self.assertRaises(ValueError):
            Deployment(self.temp / 'nope')
        with self.assertRaises(ValueError):
            Deployment(self.temp / 'empty-seed', [])
        with self.assertRaises(ValueError):
            Deployment(self.temp / 'part-page', [b'x' * (PAGE - 1)])
        with self.assertRaises(ValueError):
            Deployment(self.temp / 'too-many', [b'x' * PAGE] * 8193)
        dep = Deployment(self.deploy)
        with self.assertRaises(ValueError):
            dep.stage(64, -1, [])
        with self.assertRaises(ValueError):
            dep.stage(0, 0, [])


class DeploymentNarrativeTests(unittest.TestCase):
    """The end-to-end acceptance scenario with real OS processes."""

    def test_full_deployment_narrative(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            npages = 1536                  # 96 MiB seed
            seed = [page_bytes(10_000 + p) for p in range(npages)]
            seed_hash = hashlib.sha256(b''.join(seed)).hexdigest()
            dep = Deployment(root / 'deploy', seed)
            coord = Rendezvous(root / 'coord.db', ['west', 'east'], results=True)

            def both(phase):
                self.assertEqual(coord.arrive('west', phase, 0), 'waiting')
                self.assertEqual(coord.arrive('east', phase, 0), 'released')

            # ---- phase 0: contradictory bytes for one page
            both(0)
            old = sha(seed[1])
            coord.finish('west', 0, 0, [b'-1', record(1, old, b'W' * PAGE)])
            coord.finish('east', 0, 0, [b'-1', record(1, old, b'E' * PAGE)])
            self.assertEqual(coord.state()[0], 1)
            self.assertEqual(coord.patches(0), CONFLICT)

            # ---- phase 1: merge succeeds but one old hash is wrong
            both(1)
            coord.finish('west', 1, 0,
                         [b'-1', record(7, sha(seed[7]), page_bytes(107))])
            coord.finish('east', 1, 0,
                         [b'-1', record(8, b'\0' * 32, page_bytes(108))])
            self.assertEqual(coord.state()[0], 2)
            base, pages = coord.patches(1)
            self.assertEqual(dep.stage(1, base, pages), PREIMAGE_MISMATCH)
            self.assertEqual(dep.activate(1), NOT_PREPARED)
            self.assertEqual(b''.join(dep.active()[1]), b''.join(seed))

            # ---- phase 2: ~20 MiB of merged updates with shared duplicates
            union = list(range(310))
            shared = list(range(300, 310))
            west_pages = sorted([p for p in union if p % 2 == 0] + shared)
            east_pages = sorted([p for p in union if p % 2 == 1] + shared)
            replacement = {p: page_bytes(20_000 + p) for p in union}
            west = [b'-1'] + [record(p, sha(seed[p]), replacement[p])
                              for p in west_pages]
            east = [b'-1'] + [record(p, sha(seed[p]), replacement[p])
                              for p in east_pages]
            both(2)
            coord.finish('west', 2, 0, west)
            coord.finish('east', 2, 0, east)
            self.assertEqual(coord.state()[0], 3)
            base2, stream2 = coord.patches(2)
            delivered = list(stream2)
            self.assertEqual([p for p, _, _ in delivered], union)
            for p, old_digest, new in delivered:
                self.assertEqual(old_digest, sha(seed[p]))
                self.assertEqual(new, replacement[p])
            self.assertEqual(sum(len(n) for _, _, n in delivered), 310 * PAGE)
            self.assertEqual(dep.stage(2, base2, coord.patches(2)[1]), PREPARED)

            # ---- paused activate callback: read old image elsewhere, then kill
            ready = root / 'ready'
            gate = root / 'gate'
            out = root / 'activate.json'
            child = subprocess.Popen(
                [PY, '-B', '-c', ACTIVATE_PAUSED, str(PROJECT),
                 str(root / 'deploy'), '2', str(ready), str(gate), str(out)],
                cwd=PROJECT, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True)
            wait_file(ready)
            report = root / 'read.json'
            child_read = run_child(READ_CHILD, str(PROJECT), str(root / 'deploy'),
                                   str(report))
            self.assertEqual(child_read.returncode, 0, child_read.stderr)
            info = json.loads(report.read_text())
            self.assertEqual(info['phase'], -1)
            self.assertEqual(info['digest'], seed_hash)
            self.assertEqual(info['n'], npages)
            update_bytes = 310 * PAGE
            self.assertLessEqual(
                dir_bytes(root / 'deploy'),
                npages * PAGE + 2 * update_bytes + 2 * MIB)
            child.kill()
            self.assertEqual(child.wait(timeout=15), -9)
            child.stdout.close()
            child.stderr.close()
            dep = Deployment(root / 'deploy')
            self.assertEqual(dep.active()[0], -1)
            self.assertEqual(b''.join(dep.active()[1]), b''.join(seed))

            # ---- move the coordinator source, reopen target alone, activate
            moved = root / 'moved.db'
            for suffix in ('', '-wal', '-shm'):
                source = Path(str(root / 'coord.db') + suffix)
                if source.exists():
                    os.rename(source, str(moved) + suffix)
            out = root / 'activate2.json'
            result = run_child(ACTIVATE_PLAIN, str(PROJECT),
                               str(root / 'deploy'), '2', str(out))
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(out.read_text())['result'], INSTALLED)
            phase, image = (lambda p: (p[0], list(p[1])))(dep.active())
            self.assertEqual(phase, 2)
            for p in union:
                self.assertEqual(image[p], replacement[p])
            self.assertEqual(dep.activate(2), INSTALLED)

            # ---- phase 3: rewrite a page again; old stream vs fresh reads
            coord = Rendezvous(moved, ['west', 'east'], results=True)
            both(3)
            target = 100
            old_digest = sha(replacement[target])
            newest = page_bytes(30_000)
            coord.finish('west', 3, 0,
                         [b'2', record(target, old_digest, newest)])
            coord.finish('east', 3, 0,
                         [b'2', record(target, old_digest, newest)])
            self.assertEqual(coord.state()[0], 4)
            patch = coord.patches(3)
            self.assertEqual(patch[0], 2)
            self.assertEqual(dep.stage(3, patch[0], patch[1]), PREPARED)

            old_phase, old_stream = dep.active()
            self.assertEqual(old_phase, 2)
            head = next(old_stream)
            self.assertEqual(dep.activate(3), INSTALLED)
            old_image = [head] + list(old_stream)
            self.assertEqual(old_image[target], replacement[target])

            for _ in range(2):
                phase, fresh = (lambda p: (p[0], list(p[1])))(dep.active())
                self.assertEqual(phase, 3)
                for p in union:
                    self.assertEqual(
                        fresh[p], newest if p == target else replacement[p])

            class Explode:
                def __iter__(self):
                    raise AssertionError('input must not be read')

            self.assertEqual(dep.stage(2, 1, Explode()), WRONG_BASE)
            self.assertEqual(dep.stage(3, 2, Explode()), INSTALLED)
            self.assertEqual(dep.activate(3), INSTALLED)


if __name__ == '__main__':
    unittest.main(verbosity=2)
