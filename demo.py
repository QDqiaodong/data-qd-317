import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from rendezvous import Rendezvous


def exercise(path):
    group = Rendezvous(path, ['west', 'east'])
    assert group.arrive('west', 0) == group.arrive('west', 0) == 'waiting'
    try:
        group.arrive('east', 1)
    except ValueError:
        assert group.state() == (0, ('west',))
    else:
        raise AssertionError('the next phase was open early')
    code = "import sys; from rendezvous import Rendezvous; print(Rendezvous(sys.argv[1], ['west','east']).arrive('east',0))"
    result = subprocess.check_output([sys.executable, '-B', '-c', code, str(path)],
                                     cwd=Path(__file__).resolve().parent, text=True, timeout=5).strip()
    reopened = Rendezvous(path, ['west', 'east'])
    assert reopened.arrive('west', 0) == 'released'
    return result, reopened.state()


if __name__ == '__main__':
    with TemporaryDirectory() as temp:
        assert exercise(Path(temp) / 'group.db') == ('released', (1, ()))
        print('duplicate=waiting future_phase=rejected child=released next_phase=1')
