import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier

from demo import exercise
from rendezvous import Rendezvous


class RendezvousTests(unittest.TestCase):
    def test_duplicate_and_future_phase_do_not_release(self):
        with TemporaryDirectory() as temp:
            self.assertEqual(exercise(Path(temp) / 'group.db'), ('released', (1, ())))

    def test_last_concurrent_arrival_advances_only_once(self):
        with TemporaryDirectory() as temp, ThreadPoolExecutor(max_workers=2) as workers:
            group = Rendezvous(Path(temp) / 'group.db', ['a', 'b'])
            start = Barrier(2, timeout=2)

            def arrive(member):
                start.wait()
                return group.arrive(member, 0)

            self.assertCountEqual(workers.map(arrive, ['a', 'b']), ['released', 'waiting'])
            self.assertEqual(group.state(), (1, ()))
