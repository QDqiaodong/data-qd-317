"""Persistent phase rendezvous for a fixed cohort.

Default mode keeps the original arrival-only protocol and its on-disk format.
Pass ``results=True`` to create a results database: fixed seats (1..16),
per-seat generations, pausable byte-chunk submissions, atomic per-phase
publication and streaming reads.  The two on-disk modes are incompatible and
opening a database created in one mode from the other raises ``ValueError``.
"""
import sqlite3
from contextlib import closing, contextmanager

MAX_SEATS = 16
MAX_PHASE = 63
MAX_GENERATION = 2**63 - 1
MAX_CHUNKS = 512
CHUNK_LIMIT = 256 * 1024
TOTAL_LIMIT = 32 * 1024 * 1024

STALE = 'stale'
WAITING = 'waiting'
RELEASED = 'released'
COMMITTED = 'committed'
NOT_READY = 'not_ready'
NOT_PUBLISHED = 'not_published'

_RESULTS_DDL = (
    'CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)',
    'CREATE TABLE IF NOT EXISTS seats (name TEXT PRIMARY KEY)',
    'CREATE TABLE IF NOT EXISTS generations ('
    '  member TEXT PRIMARY KEY REFERENCES seats(name),'
    '  gen INTEGER NOT NULL DEFAULT 0 CHECK (gen BETWEEN 0 AND 9223372036854775807))',
    'CREATE TABLE IF NOT EXISTS rounds ('
    '  id INTEGER PRIMARY KEY CHECK (id=1),'
    '  phase INTEGER NOT NULL CHECK (phase BETWEEN 0 AND 64),'
    '  started INTEGER NOT NULL DEFAULT 0 CHECK (started IN (0,1)))',
    'CREATE TABLE IF NOT EXISTS arrivals ('
    '  phase INTEGER NOT NULL, member TEXT NOT NULL, gen INTEGER NOT NULL,'
    '  PRIMARY KEY (phase, member))',
    'CREATE TABLE IF NOT EXISTS chunks ('
    '  phase INTEGER NOT NULL, member TEXT NOT NULL, seq INTEGER NOT NULL,'
    '  data BLOB NOT NULL, PRIMARY KEY (phase, member, seq))',
    'CREATE TABLE IF NOT EXISTS results ('
    '  phase INTEGER NOT NULL, member TEXT NOT NULL,'
    '  gen INTEGER NOT NULL, nchunks INTEGER NOT NULL, nbytes INTEGER NOT NULL,'
    '  PRIMARY KEY (phase, member))',
    # Per-attempt staging: a paused/killed upload only ever lands here.  The
    # canonical chunks table is populated atomically with the committed marker.
    'CREATE TABLE IF NOT EXISTS uploads ('
    '  id INTEGER PRIMARY KEY AUTOINCREMENT,'
    '  phase INTEGER NOT NULL, member TEXT NOT NULL)',
    'CREATE TABLE IF NOT EXISTS staging ('
    '  upload_id INTEGER NOT NULL, seq INTEGER NOT NULL, data BLOB NOT NULL,'
    '  PRIMARY KEY (upload_id, seq))',
)


def _is_real_int(value):
    return type(value) is int


class Rendezvous:
    def __init__(self, path, members, results=False):
        self.path = path
        members = tuple(members)
        if (not members or any(not isinstance(member, str) or not member for member in members)
                or len(set(members)) != len(members)):
            raise ValueError('expected distinct nonempty member names')
        self.results_mode = bool(results)
        if self.results_mode and not 1 <= len(members) <= MAX_SEATS:
            raise ValueError('results mode supports between 1 and 16 seats')
        self.members = frozenset(members)
        with self._db(True) as db:
            tables = {row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            if self.results_mode:
                self._init_results(db, tables, members)
            else:
                self._init_legacy(db, tables, members)

    # ------------------------------------------------------------------ setup
    def _init_legacy(self, db, tables, members):
        if 'meta' in tables:
            mode = db.execute("SELECT value FROM meta WHERE key='mode'").fetchone()
            if mode is not None and mode[0] == 'results':
                raise ValueError('database was created with results=True; '
                                 'reopen it with results=True')
        db.execute('CREATE TABLE IF NOT EXISTS members (name TEXT PRIMARY KEY)')
        db.execute('CREATE TABLE IF NOT EXISTS rounds (id INTEGER PRIMARY KEY CHECK(id=1), phase INTEGER)')
        db.execute('CREATE TABLE IF NOT EXISTS arrived (phase INTEGER, member TEXT, PRIMARY KEY(phase,member))')
        old = frozenset(name for name, in db.execute('SELECT name FROM members'))
        if old and old != self.members:
            raise ValueError('membership differs from the stored cohort')
        db.executemany('INSERT OR IGNORE INTO members VALUES (?)', ((m,) for m in members))
        db.execute('INSERT OR IGNORE INTO rounds VALUES (1,0)')

    def _init_results(self, db, tables, members):
        if 'meta' in tables:
            row = db.execute("SELECT value FROM meta WHERE key='mode'").fetchone()
            if row is None or row[0] != 'results':
                raise ValueError('database mode mismatch')
        elif tables:
            raise ValueError('database already exists in default mode; '
                             'results=True cannot mix modes')
        for statement in _RESULTS_DDL:
            db.execute(statement)
        db.execute("INSERT OR IGNORE INTO meta(key, value) VALUES ('mode', 'results')")
        old = frozenset(name for name, in db.execute('SELECT name FROM seats'))
        if old and old != self.members:
            raise ValueError('membership differs from the stored cohort')
        db.executemany('INSERT OR IGNORE INTO seats VALUES (?)', ((m,) for m in members))
        db.executemany(
            'INSERT OR IGNORE INTO generations(member, gen) VALUES (?, 0)',
            ((m,) for m in members))
        db.execute('INSERT OR IGNORE INTO rounds(id, phase, started) VALUES (1, 0, 0)')

    @contextmanager
    def _db(self, write=False):
        with closing(sqlite3.connect(self.path, timeout=3)) as db, db:
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db

    def _stream_conn(self):
        conn = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        conn.execute('PRAGMA busy_timeout = 10000')
        return conn

    # ------------------------------------------------------------- validation
    def _check_member(self, member):
        if not isinstance(member, str) or not member or member not in self.members:
            raise ValueError('invalid member')

    @staticmethod
    def _check_phase(phase):
        if not _is_real_int(phase) or not 0 <= phase <= MAX_PHASE:
            raise ValueError('phase must be an integer in 0..63')

    @staticmethod
    def _check_generation(gen):
        if not _is_real_int(gen) or not 0 <= gen <= MAX_GENERATION:
            raise ValueError('generation must be an integer in 0..2^63-1')

    # ----------------------------------------------------------- legacy API
    def arrive(self, member, phase, gen=None):
        if self.results_mode:
            return self._arrive_results(member, phase, gen)
        if gen is not None:
            raise ValueError('generation argument requires results=True')
        if type(phase) is not int or not 0 <= phase < 2**63 - 1 or member not in self.members:
            raise ValueError('invalid member or phase')
        with self._db(True) as db:
            current = db.execute('SELECT phase FROM rounds').fetchone()[0]
            if phase < current:
                return RELEASED
            if phase > current:
                raise ValueError('phase is not open')
            db.execute('INSERT OR IGNORE INTO arrived VALUES (?,?)', (phase, member))
            if db.execute('SELECT COUNT(*) FROM arrived WHERE phase=?', (phase,)).fetchone()[0] < len(self.members):
                return WAITING
            db.execute('UPDATE rounds SET phase=? WHERE id=1', (phase + 1,))
            return RELEASED

    def state(self):
        if self.results_mode:
            return self._state_results()
        with self._db() as db:
            phase = db.execute('SELECT phase FROM rounds').fetchone()[0]
            arrived = tuple(m for m, in db.execute('SELECT member FROM arrived WHERE phase=? ORDER BY member', (phase,)))
            return phase, arrived

    # --------------------------------------------------------- results API
    def replace(self, member, gen):
        """Compare ``gen`` with the member's current generation, bump and return it."""
        if not self.results_mode:
            raise ValueError('replace requires results=True')
        self._check_member(member)
        self._check_generation(gen)
        with self._db(True) as db:
            current = db.execute(
                'SELECT gen FROM generations WHERE member=?', (member,)).fetchone()[0]
            if gen != current:
                return STALE
            if current >= MAX_GENERATION:
                raise ValueError('generation range exhausted')
            new_gen = current + 1
            db.execute('UPDATE generations SET gen=? WHERE member=?', (new_gen, member))
            current_phase = db.execute(
                'SELECT phase FROM rounds WHERE id=1').fetchone()[0]
            committed = db.execute(
                'SELECT 1 FROM results WHERE phase=? AND member=?',
                (current_phase, member)).fetchone()
            if not committed:
                # The lost seat's old arrival and any partial upload are void.
                db.execute(
                    'DELETE FROM arrivals WHERE phase=? AND member=?',
                    (current_phase, member))
                db.execute(
                    'DELETE FROM chunks WHERE phase=? AND member=?',
                    (current_phase, member))
                db.execute(
                    'DELETE FROM staging WHERE upload_id IN ('
                    '  SELECT id FROM uploads WHERE phase=? AND member=?)',
                    (current_phase, member))
                db.execute(
                    'DELETE FROM uploads WHERE phase=? AND member=?',
                    (current_phase, member))
            return new_gen

    def _arrive_results(self, member, phase, gen):
        self._check_member(member)
        self._check_phase(phase)
        self._check_generation(gen)
        with self._db(True) as db:
            current_phase, started = db.execute(
                'SELECT phase, started FROM rounds WHERE id=1').fetchone()
            current_gen = db.execute(
                'SELECT gen FROM generations WHERE member=?', (member,)).fetchone()[0]
            # Stale generations win over every phase rule, including replays
            # of phases that have already ended.
            if gen != current_gen:
                return STALE
            if phase < current_phase:
                return RELEASED
            if phase > current_phase:
                raise ValueError('phase is not open')
            db.execute(
                'INSERT INTO arrivals(phase, member, gen) VALUES (?, ?, ?) '
                'ON CONFLICT(phase, member) DO UPDATE SET gen=excluded.gen',
                (phase, member, gen))
            count = db.execute(
                'SELECT COUNT(*) FROM arrivals WHERE phase=?', (phase,)).fetchone()[0]
            if count >= len(self.members):
                # Once a phase has started it never withdraws; a replacement
                # seat filling the gap makes the rendezvous release again.
                db.execute('UPDATE rounds SET started=1 WHERE id=1')
                return RELEASED
            return WAITING

    def _state_results(self):
        with self._db() as db:
            phase = db.execute('SELECT phase FROM rounds WHERE id=1').fetchone()[0]
            arrived = tuple(
                m for m, in db.execute(
                    'SELECT member FROM arrivals WHERE phase=? ORDER BY member', (phase,)))
            return phase, arrived

    def _discard_attempt(self, stream, upload_id):
        if upload_id is None:
            return
        stream.execute('DELETE FROM staging WHERE upload_id=?', (upload_id,))
        stream.execute('DELETE FROM uploads WHERE id=?', (upload_id,))

    def finish(self, member, phase, gen, chunks):
        """Stream a pausable byte-chunk iterator and commit the seat's result."""
        if not self.results_mode:
            raise ValueError('finish requires results=True')
        self._check_member(member)
        self._check_phase(phase)
        self._check_generation(gen)
        try:
            iterator = iter(chunks)
        except TypeError as exc:
            raise ValueError('chunks must be an iterable of bytes') from exc

        decision = self._finish_precheck(member, phase, gen)
        if decision != 'open':
            return decision

        # Stream into per-attempt staging in autocommit statements: while the
        # caller's generator is paused no write transaction (and thus no lock)
        # is held, so another process can replace/arrive in the meantime.
        stream = self._stream_conn()
        upload_id = None
        try:
            # Remove staging left by earlier killed/abandoned attempts for this
            # seat/phase.  A committed result returns early in the precheck.
            stream.execute(
                'DELETE FROM staging WHERE upload_id IN ('
                '  SELECT id FROM uploads WHERE phase=? AND member=?)',
                (phase, member))
            stream.execute('DELETE FROM uploads WHERE phase=? AND member=?',
                           (phase, member))
            upload_id = stream.execute(
                'INSERT INTO uploads(phase, member) VALUES (?, ?)',
                (phase, member)).lastrowid
            count = 0
            total = 0
            for chunk in iterator:
                if not isinstance(chunk, (bytes, bytearray, memoryview)):
                    raise ValueError('every chunk must be bytes-like')
                if len(chunk) > CHUNK_LIMIT:
                    raise ValueError('each chunk is at most 256 KiB')
                count += 1
                if count > MAX_CHUNKS:
                    raise ValueError('at most 512 chunks per seat')
                data = bytes(chunk)
                total += len(data)
                if total > TOTAL_LIMIT:
                    raise ValueError('result exceeds the 32 MiB total limit')
                stream.execute(
                    'INSERT INTO staging(upload_id, seq, data) VALUES (?, ?, ?)',
                    (upload_id, count - 1, data))
        except BaseException:
            # Validation/generator failure or kill-safe cleanup: nothing reaches
            # the canonical chunks table; generator exceptions propagate.
            self._discard_attempt(stream, upload_id)
            stream.close()
            raise

        # Atomic finalize on the same connection: re-check the generation and
        # eligibility, publish the chunks and the committed marker together,
        # and advance the phase at most once.
        try:
            stream.execute('BEGIN IMMEDIATE')
            current_phase, started = stream.execute(
                'SELECT phase, started FROM rounds WHERE id=1').fetchone()
            current_gen = stream.execute(
                'SELECT gen FROM generations WHERE member=?', (member,)).fetchone()[0]
            if gen != current_gen:
                stream.execute('ROLLBACK')
                self._discard_attempt(stream, upload_id)
                return STALE
            existing = stream.execute(
                'SELECT 1 FROM results WHERE phase=? AND member=?',
                (phase, member)).fetchone()
            if existing is not None:
                # Same seat/phase retry keeps the original committed result.
                stream.execute('ROLLBACK')
                self._discard_attempt(stream, upload_id)
                return COMMITTED
            arrival = stream.execute(
                'SELECT 1 FROM arrivals WHERE phase=? AND member=?',
                (phase, member)).fetchone()
            if phase != current_phase or not started or arrival is None:
                stream.execute('ROLLBACK')
                self._discard_attempt(stream, upload_id)
                return NOT_READY
            stream.execute(
                'INSERT INTO results(phase, member, gen, nchunks, nbytes) '
                'VALUES (?, ?, ?, ?, ?)',
                (phase, member, gen, count, total))
            stream.execute(
                'DELETE FROM chunks WHERE phase=? AND member=?', (phase, member))
            stream.execute(
                'INSERT INTO chunks(phase, member, seq, data) '
                'SELECT ?, ?, seq, data FROM staging WHERE upload_id=? ORDER BY seq',
                (phase, member, upload_id))
            self._discard_attempt(stream, upload_id)
            committed_count = stream.execute(
                'SELECT COUNT(*) FROM results WHERE phase=?', (phase,)).fetchone()[0]
            if committed_count >= len(self.members):
                stream.execute(
                    'UPDATE rounds SET phase=phase+1, started=0 '
                    'WHERE id=1 AND phase=?', (phase,))
            stream.execute('COMMIT')
            return COMMITTED
        except BaseException:
            try:
                stream.execute('ROLLBACK')
            except sqlite3.Error:
                pass
            raise
        finally:
            stream.close()

    def _finish_precheck(self, member, phase, gen):
        with self._db() as db:
            current_phase, started = db.execute(
                'SELECT phase, started FROM rounds WHERE id=1').fetchone()
            current_gen = db.execute(
                'SELECT gen FROM generations WHERE member=?', (member,)).fetchone()[0]
            if gen != current_gen:
                return STALE
            if phase > current_phase:
                raise ValueError('phase is not open')
            existing = db.execute(
                'SELECT 1 FROM results WHERE phase=? AND member=?',
                (phase, member)).fetchone()
            if existing is not None:
                return COMMITTED
            if phase < current_phase:
                # A phase only advances once every seat has committed.
                return NOT_READY
            arrival = db.execute(
                'SELECT 1 FROM arrivals WHERE phase=? AND member=?',
                (phase, member)).fetchone()
            if not started or arrival is None:
                return NOT_READY
            return 'open'

    def read(self, member, phase):
        """Return a streaming chunk iterator for a published seat result.

        Returns ``not_published`` when the phase has not completed yet.
        """
        if not self.results_mode:
            raise ValueError('read requires results=True')
        self._check_member(member)
        self._check_phase(phase)
        with self._db() as db:
            current_phase = db.execute(
                'SELECT phase FROM rounds WHERE id=1').fetchone()[0]
            published = db.execute(
                'SELECT 1 FROM results WHERE phase=? AND member=?',
                (phase, member)).fetchone()
        if published is None or phase >= current_phase:
            return NOT_PUBLISHED
        return self._iter_chunks(member, phase)

    def _iter_chunks(self, member, phase):
        conn = sqlite3.connect(self.path, timeout=10)
        try:
            conn.execute('PRAGMA busy_timeout = 10000')
            cursor = conn.execute(
                'SELECT data FROM chunks WHERE phase=? AND member=? ORDER BY seq',
                (phase, member))
            while True:
                row = cursor.fetchone()
                if row is None:
                    break
                yield row[0]
        finally:
            conn.close()
