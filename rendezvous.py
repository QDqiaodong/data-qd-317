"""Persist arrivals for a fixed cohort and release phases only when all are ready."""
import sqlite3
from contextlib import closing, contextmanager


class Rendezvous:
    def __init__(self, path, members):
        self.path = path
        members = tuple(members)
        if (not members or any(not isinstance(member, str) or not member for member in members)
                or len(set(members)) != len(members)):
            raise ValueError('expected distinct nonempty member names')
        self.members = frozenset(members)
        with self._db(True) as db:
            db.execute('CREATE TABLE IF NOT EXISTS members (name TEXT PRIMARY KEY)')
            db.execute('CREATE TABLE IF NOT EXISTS rounds (id INTEGER PRIMARY KEY CHECK(id=1), phase INTEGER)')
            db.execute('CREATE TABLE IF NOT EXISTS arrived (phase INTEGER, member TEXT, PRIMARY KEY(phase,member))')
            old = frozenset(name for name, in db.execute('SELECT name FROM members'))
            if old and old != self.members:
                raise ValueError('membership differs from the stored cohort')
            db.executemany('INSERT OR IGNORE INTO members VALUES (?)', ((m,) for m in members))
            db.execute('INSERT OR IGNORE INTO rounds VALUES (1,0)')

    @contextmanager
    def _db(self, write=False):
        with closing(sqlite3.connect(self.path, timeout=3)) as db, db:
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db

    def arrive(self, member, phase):
        if type(phase) is not int or not 0 <= phase < 2**63 - 1 or member not in self.members:
            raise ValueError('invalid member or phase')
        with self._db(True) as db:
            current = db.execute('SELECT phase FROM rounds').fetchone()[0]
            if phase < current:
                return 'released'
            if phase > current:
                raise ValueError('phase is not open')
            db.execute('INSERT OR IGNORE INTO arrived VALUES (?,?)', (phase, member))
            if db.execute('SELECT COUNT(*) FROM arrived WHERE phase=?', (phase,)).fetchone()[0] < len(self.members):
                return 'waiting'
            db.execute('UPDATE rounds SET phase=? WHERE id=1', (phase + 1,))
            return 'released'

    def state(self):
        with self._db() as db:
            phase = db.execute('SELECT phase FROM rounds').fetchone()[0]
            arrived = tuple(m for m, in db.execute('SELECT member FROM arrived WHERE phase=? ORDER BY member', (phase,)))
            return phase, arrived
