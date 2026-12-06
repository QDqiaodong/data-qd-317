"""Persistent phase rendezvous for a fixed cohort.

Default mode keeps the original arrival-only protocol and its on-disk format.
Pass ``results=True`` to create a results database: fixed seats (1..16),
per-seat generations, pausable byte-chunk submissions, atomic per-phase
publication and streaming reads.  The two on-disk modes are incompatible and
opening a database created in one mode from the other raises ``ValueError``.
"""
import json
import os
import sqlite3
import stat
import threading
from contextlib import closing, contextmanager

MAX_SEATS = 16
MAX_CONSUMERS = 16
MAX_PHASE = 63
MAX_GENERATION = 2**63 - 1
MAX_CHUNKS = 512
CHUNK_LIMIT = 256 * 1024
TOTAL_LIMIT = 32 * 1024 * 1024

# Physical reclaim: delete at most this many chunk rows per committed batch so
# the progress callback always observes a durable, lock-free database.
_RECLAIM_BATCH_ROWS = 8
_RECLAIM_MIN_NEW = 16 * 1024 * 1024   # newly retired bytes needed for a pause
_RECLAIM_SHRINK = 4 * 1024 * 1024     # directory must shrink this much
_RECLAIM_HEADROOM = 8 * 1024 * 1024   # ... while this much is still reclaimable

STALE = 'stale'
WAITING = 'waiting'
RELEASED = 'released'
COMMITTED = 'committed'
NOT_READY = 'not_ready'
NOT_PUBLISHED = 'not_published'

# Retained-history return markers.
CLAIMED = 'claimed'
RETIRED = 'retired'
DONE = 'done'
ACKED = 'acked'
NO_CLAIM = 'no_claim'
RECLAIMED = 'reclaimed'


class HistoryRetired(Exception):
    """Raised when an unclaimed direct read walks into retired history."""

# Volume swap return markers.
PREPARED = 'prepared'
MOVED = 'moved'
NOT_PREPARED = 'not_prepared'
TARGET_UNAVAILABLE = 'target_unavailable'

_COPY_BATCH = 8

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

# Extra tables added when a results database is explicitly retained.  They are
# absent from ordinary results databases, which keeps the original format and
# behaviour untouched until ``Rendezvous.retaining`` is used.
_RETENTION_DDL = (
    'CREATE TABLE IF NOT EXISTS claims ('
    '  consumer TEXT NOT NULL, phase INTEGER NOT NULL, member TEXT NOT NULL,'
    '  acked INTEGER NOT NULL DEFAULT 0 CHECK (acked >= 0),'
    '  PRIMARY KEY (consumer, phase, member))',
)

# A chunk row is deletable once its phase is retired and no surviving claim
# still needs it (i.e. its seq is at or beyond the claim's next block).
_DELETABLE_CHUNK = (
    'SELECT c.rowid, length(c.data) FROM chunks c WHERE c.phase < ? AND NOT EXISTS ('
    '  SELECT 1 FROM claims cl'
    '  JOIN results r ON r.phase=cl.phase AND r.member=cl.member'
    '  WHERE cl.phase=c.phase AND cl.member=c.member'
    '    AND c.seq >= cl.acked AND c.seq < r.nchunks)'
    ' LIMIT ?')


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

    def _bind_upload(self, stream, upload_id):
        # Base connections need no binding; routed streams remember the attempt
        # so they can salvage its staging rows after a volume swap.
        return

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
            self._bind_upload(stream, upload_id)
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

    @classmethod
    def routed(cls, control, members, source=None):
        """Bind (or reopen) the stable entry point backed by *control*.

        First binding needs an existing results-mode database at *source*.
        Later processes reopen with the same *control* and fixed seats and may
        omit *source*; a supplied *source* must equal the originally bound
        volume.  Returns a handle whose authoritative file follows the
        control pointer across volume swaps.
        """
        return _routed_factory(control, members, source)

    @classmethod
    def retaining(cls, path, members, consumers):
        """Explicitly retain a results database for multi-process replay.

        Returns a handle whose chunk storage may be reclaimed after history
        retirement while already-claimed readers continue from their own
        acknowledgement offsets.  The original results database format is
        unchanged for every database that is never passed here.
        """
        return _retaining_factory(path, members, consumers)


class RetainedRendezvous(Rendezvous):
    """Results rendezvous with explicit consumer claims and history reclamation."""

    def __init__(self, path, members, consumers):
        self.path = os.fspath(path)
        members = tuple(members)
        if (not members or any(not isinstance(member, str) or not member for member in members)
                or len(set(members)) != len(members)):
            raise ValueError('expected distinct nonempty member names')
        if not 1 <= len(members) <= MAX_SEATS:
            raise ValueError('results mode supports between 1 and 16 seats')
        consumers = tuple(consumers)
        if (not consumers
                or any(not isinstance(consumer, str) or not consumer for consumer in consumers)
                or len(set(consumers)) != len(consumers)):
            raise ValueError('expected 1..16 distinct nonempty consumer names')
        if not 1 <= len(consumers) <= MAX_CONSUMERS:
            raise ValueError('expected 1..16 distinct nonempty consumer names')
        self.results_mode = True
        self.members = frozenset(members)
        self.consumers = frozenset(consumers)
        self._dir = os.path.dirname(os.path.abspath(self.path))
        stored_members = frozenset(members)
        with self._db(True) as db:
            tables = {row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            if 'meta' not in tables:
                raise ValueError('database is not an existing results-mode database')
            row = db.execute("SELECT value FROM meta WHERE key='mode'").fetchone()
            if row is None or row[0] != 'results':
                raise ValueError('database is not an existing results-mode database')
            seats = frozenset(name for name, in db.execute('SELECT name FROM seats'))
            if seats != stored_members:
                raise ValueError('membership differs from the stored cohort')
            consumers_row = db.execute(
                "SELECT value FROM meta WHERE key='consumers'").fetchone()
            if consumers_row is None:
                # First retention records the roster for every later reopen.
                db.execute(
                    "INSERT INTO meta(key, value) VALUES ('consumers', ?)",
                    (json.dumps(sorted(consumers)),))
            elif frozenset(json.loads(consumers_row[0])) != self.consumers:
                raise ValueError('consumer list differs from the retained cohort')
            for statement in _RESULTS_DDL:
                db.execute(statement)
            for statement in _RETENTION_DDL:
                db.execute(statement)
        self._configure_vacuum()
        # Publish a durable retirement floor on first retention.
        with self._db(True) as db:
            db.execute(
                "INSERT OR IGNORE INTO meta(key, value) VALUES ('retired', '0')")

    def _configure_vacuum(self):
        """Make chunk deletes truncate the database file (real reclamation)."""
        try:
            conn = sqlite3.connect(self.path, timeout=30, isolation_level=None)
            try:
                conn.execute('PRAGMA busy_timeout = 30000')
                mode = conn.execute('PRAGMA auto_vacuum').fetchone()[0]
                # DELETE journaling keeps a parked read cursor from pinning
                # pages; it is idempotent when already in effect.  FULL
                # auto-vacuum truncates committed frees immediately.
                conn.execute('PRAGMA journal_mode=DELETE')
                if mode != 1:
                    conn.execute('PRAGMA auto_vacuum=FULL')
                    conn.execute('VACUUM')
            finally:
                conn.close()
        except sqlite3.Error:
            raise ValueError('database cannot be retained for reclamation')

    # --------------------------------------------------------- retention data
    def _retired_floor(self, db):
        row = db.execute("SELECT value FROM meta WHERE key='retired'").fetchone()
        return int(row[0]) if row is not None else 0

    def _check_consumer(self, consumer):
        if (not isinstance(consumer, str) or not consumer
                or consumer not in self.consumers):
            raise ValueError('invalid consumer')

    @staticmethod
    def _check_seq(seq):
        if not _is_real_int(seq) or not 0 <= seq < MAX_CHUNKS:
            raise ValueError('seq must be an integer in 0..511')

    @staticmethod
    def _deletable(db, floor, start=0):
        """Sum of deletable chunk bytes at or above *start* and below *floor*."""
        return int(db.execute(
            'SELECT COALESCE(SUM(length(c.data)), 0) FROM chunks c '
            'WHERE c.phase >= ? AND c.phase < ? AND NOT EXISTS ('
            '  SELECT 1 FROM claims cl'
            '  JOIN results r ON r.phase=cl.phase AND r.member=cl.member'
            '  WHERE cl.phase=c.phase AND cl.member=c.member'
            '    AND c.seq >= cl.acked AND c.seq < r.nchunks)',
            (start, floor)).fetchone()[0])

    # ---------------------------------------------------------- replay API
    def claim_replay(self, consumer, member, phase):
        """Take (or reconfirm) this consumer's persistent claim on a result."""
        self._check_member(member)
        self._check_phase(phase)
        self._check_consumer(consumer)
        with self._db(True) as db:
            current_phase = db.execute(
                'SELECT phase FROM rounds WHERE id=1').fetchone()[0]
            result = db.execute(
                'SELECT 1 FROM results WHERE phase=? AND member=?',
                (phase, member)).fetchone()
            if result is None or phase >= current_phase:
                return NOT_PUBLISHED
            claimed = db.execute(
                'SELECT 1 FROM claims WHERE consumer=? AND phase=? AND member=?',
                (consumer, phase, member)).fetchone()
            if claimed is not None:
                # A replayed claim never resets the acknowledgement offset.
                return CLAIMED
            if phase < self._retired_floor(db):
                return RETIRED
            db.execute(
                'INSERT INTO claims(consumer, phase, member, acked) '
                'VALUES (?, ?, ?, 0)', (consumer, phase, member))
            return CLAIMED

    def next_replay(self, consumer, member, phase):
        """Return ``(seq, data)`` for the claim's next unacknowledged block."""
        self._check_member(member)
        self._check_phase(phase)
        self._check_consumer(consumer)
        with self._db() as db:
            claimed = db.execute(
                'SELECT acked FROM claims WHERE consumer=? AND phase=? AND member=?',
                (consumer, phase, member)).fetchone()
            if claimed is None:
                return NO_CLAIM
            result = db.execute(
                'SELECT nchunks FROM results WHERE phase=? AND member=?',
                (phase, member)).fetchone()
            if result is None:
                return NO_CLAIM
            seq = claimed[0]
            if seq >= result[0]:
                return DONE
            row = db.execute(
                'SELECT data FROM chunks WHERE phase=? AND member=? AND seq=?',
                (phase, member, seq)).fetchone()
        if row is None:
            return DONE
        return seq, bytes(row[0])

    def ack_replay(self, consumer, member, phase, seq):
        """Acknowledge a claimed block; already-passed blocks are idempotent."""
        self._check_member(member)
        self._check_phase(phase)
        self._check_consumer(consumer)
        self._check_seq(seq)
        with self._db(True) as db:
            claimed = db.execute(
                'SELECT acked FROM claims WHERE consumer=? AND phase=? AND member=?',
                (consumer, phase, member)).fetchone()
            if claimed is None:
                return NO_CLAIM
            result = db.execute(
                'SELECT nchunks FROM results WHERE phase=? AND member=?',
                (phase, member)).fetchone()
            if result is None:
                return NO_CLAIM
            if seq >= result[0] or seq > claimed[0]:
                raise ValueError('seq does not name an unprocessed block')
            acked = max(claimed[0], seq + 1)
            db.execute(
                'UPDATE claims SET acked=? '
                'WHERE consumer=? AND phase=? AND member=?',
                (acked, consumer, phase, member))
            return ACKED

    # --------------------------------------------------------- direct read
    def read(self, member, phase):
        self._check_member(member)
        self._check_phase(phase)
        with self._db() as db:
            current_phase = db.execute(
                'SELECT phase FROM rounds WHERE id=1').fetchone()[0]
            result = db.execute(
                'SELECT nchunks FROM results WHERE phase=? AND member=?',
                (phase, member)).fetchone()
            floor = self._retired_floor(db)
        if result is None or phase >= current_phase:
            return NOT_PUBLISHED
        if phase < floor:
            return RETIRED
        return self._iter_retained(member, phase, result[0])

    def _iter_retained(self, member, phase, nchunks):
        conn = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        try:
            conn.execute('PRAGMA busy_timeout = 10000')
            if self._retired_floor(conn) > phase:
                raise HistoryRetired('phase %d has been retired' % phase)
            for seq in range(nchunks):
                # Checked before every block: a read opened before the
                # retirement must discover it on the next unread block.
                if self._retired_floor(conn) > phase:
                    raise HistoryRetired('phase %d has been retired' % phase)
                row = conn.execute(
                    'SELECT data FROM chunks WHERE phase=? AND member=? AND seq=?',
                    (phase, member, seq)).fetchone()
                if row is None:
                    break
                yield row[0]
        finally:
            conn.close()

    # ----------------------------------------------------------- reclamation
    def _dir_bytes(self):
        """Sum of ``st_size`` for ordinary files in this database's directory."""
        try:
            names = os.listdir(self._dir)
        except OSError:
            return 0
        total = 0
        for name in names:
            full = os.path.join(self._dir, name)
            try:
                info = os.stat(full)
            except OSError:
                continue
            if stat.S_ISREG(info.st_mode):
                total += info.st_size
        return total

    def reclaim(self, before, *, on_progress=None):
        """Retire published phases below *before* and physically free space."""
        if not _is_real_int(before) or not 0 <= before <= 64:
            raise ValueError('before must be an integer in 0..64')
        with self._db() as db:
            current_phase = db.execute(
                'SELECT phase FROM rounds WHERE id=1').fetchone()[0]
            old_floor = self._retired_floor(db)
        if before > current_phase:
            raise ValueError('before must not exceed the open phase')
        new_floor = max(old_floor, before)

        newly_retired = 0
        if new_floor > old_floor:
            with self._db(True) as db:
                newly_retired = self._deletable(db, new_floor, old_floor)
                db.execute(
                    "UPDATE meta SET value=? WHERE key='retired'",
                    (str(new_floor),))
        # A repeat/older call continues whatever a killed reclaim left behind.
        start_bytes = self._dir_bytes()
        pending = 0
        with self._db() as db:
            pending = self._deletable(db, new_floor)
        notified = False

        while True:
            if (on_progress is not None and not notified
                    and newly_retired >= _RECLAIM_MIN_NEW
                    and pending >= _RECLAIM_HEADROOM
                    and start_bytes - self._dir_bytes() >= _RECLAIM_SHRINK):
                notified = True
                on_progress()
            with self._db(True) as db:
                rows = db.execute(
                    _DELETABLE_CHUNK, (new_floor, _RECLAIM_BATCH_ROWS)).fetchall()
                if not rows:
                    break
                freed = sum(length for _, length in rows)
                db.executemany(
                    'DELETE FROM chunks WHERE rowid=?',
                    ((rowid,) for rowid, _ in rows))
                pending -= freed
        return RECLAIMED


def _retaining_factory(path, members, consumers):
    """Implementation behind :meth:`Rendezvous.retaining`."""
    path = os.fspath(path)
    directory = os.path.dirname(os.path.abspath(path))
    if not os.path.isdir(directory):
        raise ValueError('database directory does not exist')
    return RetainedRendezvous(path, members, consumers)


# ---------------------------------------------------------------- volume swap
_CONTROL_DDL = (
    'CREATE TABLE IF NOT EXISTS binding ('
    '  id INTEGER PRIMARY KEY CHECK (id=1), active_path TEXT NOT NULL,'
    '  members TEXT NOT NULL)',
    'CREATE TABLE IF NOT EXISTS moves ('
    '  target TEXT PRIMARY KEY, state TEXT NOT NULL)',
)


class _TargetUnavailable(Exception):
    """Raised inside a copy worker when the target cannot be written."""


def _open_results_db(path, members):
    """Open (creating) a results database and return its seat list."""
    probe = Rendezvous(path, list(members), results=True)
    return probe


def _validate_results(path, expected_members=None):
    """Confirm *path* is an accessible results database; return its seats."""
    try:
        conn = sqlite3.connect(str(path), timeout=10)
        try:
            conn.execute('PRAGMA busy_timeout = 10000')
            row = conn.execute(
                "SELECT value FROM meta WHERE key='mode'").fetchone()
            if row is None or row[0] != 'results':
                raise ValueError(
                    'source is not a results-mode database')
            seats = tuple(name for name, in conn.execute(
                'SELECT name FROM seats ORDER BY name'))
        finally:
            conn.close()
    except sqlite3.Error as exc:
        raise ValueError(
            'source is not an accessible results-mode database: %s' % exc)
    if not seats or (expected_members is not None
                     and frozenset(seats) != frozenset(expected_members)):
        raise ValueError('membership differs from the stored cohort')
    return seats


def _enable_wal(path):
    """Put a routed volume in WAL so parked readers never block writers."""
    conn = sqlite3.connect(str(path), timeout=30)
    try:
        conn.execute('PRAGMA busy_timeout = 30000')
        conn.execute('PRAGMA journal_mode=WAL')
        conn.execute('PRAGMA synchronous=NORMAL')
    except sqlite3.Error:
        pass
    finally:
        conn.close()


class _RoutedStream:
    """Autocommit staging connection that follows the active volume.

    A parked upload holds no transaction and no lock while its caller pauses.
    Each statement re-resolves the active database; when a swap happens the
    connection is replaced.  Staging rows already copied to the new volume keep
    their original ``upload_id``, so the resumed stream stays continuous.
    """

    def __init__(self, routed):
        self._routed = routed
        self._path = routed.active_path()
        self._conn = self._connect(self._path)
        self._in_tx = False
        self.upload_id = None

    @staticmethod
    def _connect(path):
        conn = sqlite3.connect(path, timeout=10, isolation_level=None)
        conn.execute('PRAGMA busy_timeout = 10000')
        return conn

    def _salvage(self, old_path):
        """Copy this attempt's staged rows left on the abandoned volume."""
        if self.upload_id is None:
            return
        try:
            self._conn.execute('ATTACH DATABASE ? AS oldvol', (old_path,))
            try:
                self._conn.execute(
                    'INSERT OR IGNORE INTO uploads(id, phase, member) '
                    'SELECT id, phase, member FROM oldvol.uploads WHERE id=?',
                    (self.upload_id,))
                self._conn.execute(
                    'INSERT OR REPLACE INTO staging(upload_id, seq, data) '
                    'SELECT upload_id, seq, data FROM oldvol.staging '
                    'WHERE upload_id=?', (self.upload_id,))
            finally:
                self._conn.execute('DETACH DATABASE oldvol')
        except sqlite3.Error:
            # The old volume may already be detached from the directory tree;
            # preparation already copied its staging rows before the swap.
            pass

    def _follow(self):
        current = self._routed.active_path()
        if current != self._path:
            old_path = self._path
            self._conn.close()
            self._path = current
            self._conn = self._connect(current)
            self._salvage(old_path)
        return self._conn

    def execute(self, sql, params=()):
        head = sql[:6].upper()
        if head == 'BEGIN ':
            # Resolve first, then stay pinned for the finalize transaction.
            self._follow()
            self._in_tx = True
            return self._conn.execute(sql, params)
        if head in ('COMMIT', 'ROLLBA'):
            self._in_tx = False
            return self._conn.execute(sql, params)
        if self._in_tx:
            return self._conn.execute(sql, params)
        return self._follow().execute(sql, params)

    def close(self):
        self._conn.close()


class RoutedRendezvous(Rendezvous):
    """Results rendezvous whose authoritative file follows a control pointer."""

    def __init__(self, control, members):
        self.results_mode = True
        self.control_path = os.path.realpath(os.fspath(control))
        members = tuple(members)
        if (not members or any(not isinstance(member, str) or not member for member in members)
                or len(set(members)) != len(members)):
            raise ValueError('expected distinct nonempty member names')
        if not 1 <= len(members) <= MAX_SEATS:
            raise ValueError('results mode supports between 1 and 16 seats')
        self.members = frozenset(members)
        self._local = threading.local()
        self._move_lock = threading.Lock()
        stored = self._control().execute(
            'SELECT members FROM binding WHERE id=1').fetchone()
        if stored is None:
            raise ValueError('control database is not bound; pass source on '
                             'first use of Rendezvous.routed')
        bound = tuple(json.loads(stored[0]))
        if frozenset(bound) != self.members:
            raise ValueError('membership differs from the stored cohort')
        self.path = self.active_path()

    # ------------------------------------------------------------- control DB
    def _control(self):
        conn = getattr(self._local, 'control', None)
        if conn is None:
            conn = sqlite3.connect(self.control_path, timeout=30,
                                   isolation_level=None)
            conn.execute('PRAGMA busy_timeout = 30000')
            self._local.control = conn
        return conn

    def active_path(self):
        """Absolute path string of the currently authoritative volume."""
        row = self._control().execute(
            'SELECT active_path FROM binding WHERE id=1').fetchone()
        if row is None:
            raise ValueError('control database is not bound')
        return row[0]

    # ------------------------------------------------------- connection hooks
    @contextmanager
    def _db(self, write=False):
        # Resolve first, and re-resolve after acquiring the lock: a swap may
        # have flipped the pointer while we waited on the old volume.  Swaps
        # are serialized, so a bounded re-resolve settles on the authority.
        db = None
        try:
            for _ in range(4):
                path = self.active_path()
                db = sqlite3.connect(path, timeout=30)
                db.execute('PRAGMA busy_timeout = 30000')
                db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
                if self.active_path() == path:
                    break
                db.execute('ROLLBACK')
                db.close()
                db = None
            if db is None:
                raise sqlite3.OperationalError('active volume is moving; retry')
            with db:
                yield db
        finally:
            if db is not None:
                db.close()

    def _stream_conn(self):
        return _RoutedStream(self)

    def _bind_upload(self, stream, upload_id):
        if isinstance(stream, _RoutedStream):
            stream.upload_id = upload_id

    def read(self, member, phase):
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
        # Pin the volume at open time.  An open SQLite file keeps working on
        # Linux even after its directory entry is moved away, so a stream
        # started before the swap finishes against the old, frozen bytes.
        pinned = self.active_path()
        return self._iter_chunks_at(pinned, member, phase)

    def _iter_chunks_at(self, path, member, phase):
        conn = sqlite3.connect(path, timeout=10)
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

    # --------------------------------------------------------------- move ops
    def prepare_move(self, target, *, on_progress=None):
        """Online pre-copy of the authoritative volume into an empty target."""
        target = os.path.realpath(os.fspath(target))
        active = self.active_path()
        if target in (active, self.control_path):
            raise ValueError('target must differ from the active volume and '
                             'the control path')
        with self._move_lock:
            control = self._control()
            control.execute('BEGIN IMMEDIATE')
            try:
                for state, in control.execute('SELECT state FROM moves'):
                    if state == 'prepared':
                        raise ValueError('another target is already prepared '
                                         'for takeover')
                row = control.execute(
                    'SELECT state FROM moves WHERE target=?', (target,)).fetchone()
                if row is not None and row[0] == 'prepared':
                    raise ValueError('target is already prepared')
                if os.path.exists(target):
                    if os.path.isdir(target):
                        raise ValueError('target must be an empty file location')
                    if os.path.getsize(target) > 0:
                        raise ValueError('target already exists and is not empty')
                parent = os.path.dirname(target)
                if not os.path.isdir(parent) or not os.access(parent, os.W_OK):
                    control.execute(
                        'INSERT OR REPLACE INTO moves(target, state) '
                        "VALUES (?, 'failed')", (target,))
                    control.execute('COMMIT')
                    return TARGET_UNAVAILABLE
                control.execute(
                    'INSERT OR REPLACE INTO moves(target, state) '
                    "VALUES (?, 'preparing')", (target,))
                control.execute('COMMIT')
            except Exception:
                control.execute('ROLLBACK')
                raise

            unavailable = False
            try:
                self._copy_volume(active, target, on_progress)
            except _TargetUnavailable:
                unavailable = True
            except BaseException:
                # A failing progress callback (or any other failure) aborts the
                # preparation; it must never remain a takeable target.
                unavailable = True
                raise
            finally:
                control.execute('BEGIN IMMEDIATE')
                control.execute(
                    "UPDATE moves SET state='failed' WHERE target=?",
                    (target,))
                control.execute('COMMIT')
                if unavailable:
                    self._remove_quiet(target)
            if unavailable:
                return TARGET_UNAVAILABLE
            # Atomic uniqueness check at the transition: at most one target may
            # ever become the pending takeover, even across processes.
            control.execute('BEGIN IMMEDIATE')
            try:
                rival = control.execute(
                    "SELECT target FROM moves WHERE state='prepared' "
                    'AND target != ? LIMIT 1', (target,)).fetchone()
                if rival is not None:
                    control.execute('ROLLBACK')
                    self._remove_quiet(target)
                    raise ValueError(
                        'another target is already prepared for takeover')
                control.execute(
                    "UPDATE moves SET state='prepared' WHERE target=?",
                    (target,))
                control.execute('COMMIT')
            except Exception:
                try:
                    control.execute('ROLLBACK')
                except sqlite3.Error:
                    pass
                raise
            return PREPARED

    @staticmethod
    def _remove_quiet(path):
        for suffix in ('', '-wal', '-shm', '-journal'):
            try:
                os.unlink(path + suffix)
            except OSError:
                pass

    def _copy_volume(self, source, target, on_progress):
        """Full logical online copy; may run while business traffic continues."""
        try:
            _open_results_db(target, sorted(self.members))  # create schema
            _enable_wal(target)
        except (sqlite3.Error, OSError) as exc:
            raise _TargetUnavailable(str(exc))
        try:
            src = sqlite3.connect(source, timeout=30, isolation_level=None)
            dst = sqlite3.connect(target, timeout=30, isolation_level=None)
            src.execute('PRAGMA busy_timeout = 30000')
            dst.execute('PRAGMA busy_timeout = 30000')
            try:
                for table in ('meta', 'seats', 'generations', 'rounds',
                              'arrivals', 'results'):
                    self._copy_table(src, dst, table)
                # Historical published bytes: the only large table.  Every
                # batch is a separate, committed read on the source, so while
                # the progress callback pauses the copy no read lock is held
                # and other processes keep committing business operations.
                last_phase, last_member, last_seq = -1, '', -1
                copied = 0
                while True:
                    src.execute('BEGIN')
                    batch = src.execute(
                        'SELECT phase, member, seq, data FROM chunks '
                        'WHERE phase > ? OR (phase = ? AND member > ?) '
                        'OR (phase = ? AND member = ? AND seq > ?) '
                        'ORDER BY phase, member, seq LIMIT ?',
                        (last_phase, last_phase, last_member,
                         last_phase, last_member, last_seq,
                         _COPY_BATCH)).fetchall()
                    src.execute('COMMIT')
                    if not batch:
                        break
                    dst.execute('BEGIN IMMEDIATE')
                    try:
                        for phase, member, seq, data in batch:
                            copied += len(data)
                            dst.execute(
                                'INSERT OR REPLACE INTO chunks'
                                '(phase, member, seq, data) VALUES (?,?,?,?)',
                                (phase, member, seq, data))
                        dst.execute('COMMIT')
                    except Exception:
                        dst.execute('ROLLBACK')
                        raise
                    last_phase, last_member, last_seq = batch[-1][:3]
                    if on_progress is not None:
                        on_progress(copied)
                # In-flight attempts: paginated the same way so no read lock
                # survives across a progress pause.
                self._copy_keyed(
                    src, dst, 'uploads',
                    'SELECT id, phase, member FROM uploads '
                    'WHERE id > ? ORDER BY id LIMIT ?', 1)
                self._copy_keyed(
                    src, dst, 'staging',
                    'SELECT upload_id, seq, data FROM staging '
                    'WHERE upload_id > ? OR (upload_id = ? AND seq > ?) '
                    'ORDER BY upload_id, seq LIMIT ?', 3)
                if on_progress is not None:
                    on_progress(copied)
            finally:
                src.close()
                dst.close()
        except (sqlite3.Error, OSError) as exc:
            raise _TargetUnavailable(str(exc))

    @staticmethod
    def _copy_keyed(src, dst, table, query, n_keys):
        params = [-1] * n_keys
        while True:
            src.execute('BEGIN')
            rows = src.execute(query, (*params, _COPY_BATCH * 4)).fetchall()
            src.execute('COMMIT')
            if not rows:
                break
            cols = [r[1] for r in dst.execute(
                'PRAGMA table_info(%s)' % table).fetchall()]
            placeholders = ','.join('?' for _ in cols)
            dst.executemany(
                'INSERT OR REPLACE INTO %s(%s) VALUES (%s)'
                % (table, ','.join(cols), placeholders), rows)
            params = list(rows[-1][:n_keys])

    @staticmethod
    def _copy_table(src, dst, table):
        cols = [r[1] for r in dst.execute(
            'PRAGMA table_info(%s)' % table).fetchall()]
        placeholders = ','.join('?' for _ in cols)
        collist = ','.join(cols)
        rows = src.execute('SELECT %s FROM %s' % (collist, table)).fetchall()
        if rows:
            dst.executemany(
                'INSERT OR REPLACE INTO %s(%s) VALUES (%s)'
                % (table, collist, placeholders), rows)

    def activate_move(self, target):
        """Freeze the source, apply the delta and flip the active pointer."""
        target = os.path.realpath(os.fspath(target))
        with self._move_lock:
            control = self._control()
            control.execute('BEGIN IMMEDIATE')
            try:
                active = control.execute(
                    'SELECT active_path FROM binding WHERE id=1').fetchone()[0]
                if target == active:
                    row = control.execute(
                        'SELECT state FROM moves WHERE target=?',
                        (target,)).fetchone()
                    control.execute('COMMIT')
                    if row is not None and row[0] in ('prepared', 'active'):
                        return MOVED
                    return NOT_PREPARED
                row = control.execute(
                    'SELECT state FROM moves WHERE target=?', (target,)).fetchone()
                if row is None or row[0] != 'prepared':
                    control.execute('COMMIT')
                    return NOT_PREPARED
                if not os.path.isfile(target):
                    control.execute(
                        "UPDATE moves SET state='failed' WHERE target=?",
                        (target,))
                    control.execute('COMMIT')
                    return TARGET_UNAVAILABLE
                try:
                    seats = _validate_results(target)
                    if frozenset(seats) != self.members:
                        raise ValueError('target schema or seats mismatch')
                except ValueError:
                    # Schema/seat mismatch is an invalid-argument error.
                    raise
                except sqlite3.Error:
                    control.execute(
                        "UPDATE moves SET state='failed' WHERE target=?",
                        (target,))
                    control.execute('COMMIT')
                    return TARGET_UNAVAILABLE
                source = active
                frozen = None
                try:
                    frozen = sqlite3.connect(source, timeout=30,
                                             isolation_level=None)
                    frozen.execute('PRAGMA busy_timeout = 30000')
                    # Exclusive write lock: business traffic on the old volume
                    # blocks here until the pointer has flipped.
                    frozen.execute('BEGIN IMMEDIATE')
                    tconn = None
                    try:
                        tconn = sqlite3.connect(target, timeout=30,
                                                isolation_level=None)
                        tconn.execute('PRAGMA busy_timeout = 30000')
                        tconn.execute('PRAGMA foreign_keys = OFF')
                        tconn.execute('ATTACH DATABASE ? AS old', (source,))
                        self._apply_delta(frozen, tconn)
                        self._sanity_check(frozen, tconn)
                        control.execute(
                            'UPDATE binding SET active_path=? WHERE id=1',
                            (target,))
                        control.execute(
                            "UPDATE moves SET state='active' "
                            'WHERE target=?', (target,))
                        tconn.execute('DETACH DATABASE old')
                    finally:
                        if tconn is not None:
                            tconn.close()
                except (sqlite3.Error, OSError):
                    if frozen is not None:
                        try:
                            frozen.close()
                        except sqlite3.Error:
                            pass
                    control.execute(
                        "UPDATE moves SET state='failed' WHERE target=?",
                        (target,))
                    control.execute('COMMIT')
                    return TARGET_UNAVAILABLE
                else:
                    frozen.execute('COMMIT')
                    frozen.close()
                control.execute('COMMIT')
                return MOVED
            except Exception:
                try:
                    control.execute('ROLLBACK')
                except sqlite3.Error:
                    pass
                raise

    def _apply_delta(self, frozen, tconn):
        # Small tables are fully resynchronized.  Delete children before
        # parents; foreign_keys are off, but this order is also FK-safe if a
        # connection has them enabled.
        for table in ('meta', 'rounds', 'arrivals', 'results',
                      'generations', 'seats'):
            cols = [r[1] for r in tconn.execute(
                'PRAGMA table_info(%s)' % table).fetchall()]
            collist = ','.join(cols)
            placeholders = ','.join('?' for _ in cols)
            tconn.execute('DELETE FROM main.%s' % table)
            rows = frozen.execute(
                'SELECT %s FROM %s' % (collist, table)).fetchall()
            if rows:
                tconn.executemany(
                    'INSERT INTO main.%s(%s) VALUES (%s)'
                    % (table, collist, placeholders), rows)
        # Large append-only history: only chunks missing from the target.
        tconn.execute(
            'INSERT INTO main.chunks(phase, member, seq, data) '
            'SELECT o.phase, o.member, o.seq, o.data FROM old.chunks o '
            'WHERE NOT EXISTS (SELECT 1 FROM main.chunks c '
            'WHERE c.phase=o.phase AND c.member=o.member AND c.seq=o.seq)')
        # Staging state may have gained or lost attempts since preparation.
        tconn.execute(
            'DELETE FROM main.uploads WHERE id NOT IN '
            '(SELECT id FROM old.uploads)')
        tconn.execute(
            'DELETE FROM main.staging WHERE upload_id NOT IN '
            '(SELECT id FROM old.uploads)')
        tconn.execute(
            'INSERT INTO main.uploads(id, phase, member) '
            'SELECT o.id, o.phase, o.member FROM old.uploads o '
            'WHERE NOT EXISTS (SELECT 1 FROM main.uploads u WHERE u.id=o.id)')
        tconn.execute(
            'INSERT INTO main.staging(upload_id, seq, data) '
            'SELECT o.upload_id, o.seq, o.data FROM old.staging o '
            'WHERE NOT EXISTS (SELECT 1 FROM main.staging s '
            'WHERE s.upload_id=o.upload_id AND s.seq=o.seq)')

    @staticmethod
    def _sanity_check(frozen, tconn):
        for table in ('results', 'chunks', 'uploads', 'staging',
                      'arrivals', 'generations', 'seats', 'rounds'):
            old_n = frozen.execute(
                'SELECT COUNT(*) FROM %s' % table).fetchone()[0]
            new_n = tconn.execute(
                'SELECT COUNT(*) FROM main.%s' % table).fetchone()[0]
            if old_n != new_n:
                raise sqlite3.Error(
                    'target table %s inconsistent after delta (%d != %d)'
                    % (table, old_n, new_n))

    @classmethod
    def routed(cls, control, members, source=None):
        # Available on the base Rendezvous class as well.
        return _routed_factory(control, members, source)


def _routed_factory(control, members, source=None):
    """Implementation behind :meth:`Rendezvous.routed`."""
    control_path = os.path.realpath(os.fspath(control))
    members = tuple(members)
    if (not members or any(not isinstance(member, str) or not member for member in members)
            or len(set(members)) != len(members)):
        raise ValueError('expected distinct nonempty member names')
    if not 1 <= len(members) <= MAX_SEATS:
        raise ValueError('results mode supports between 1 and 16 seats')
    directory = os.path.dirname(control_path)
    if directory and not os.path.isdir(directory):
        raise ValueError('control directory does not exist')
    cdb = sqlite3.connect(control_path, timeout=30, isolation_level=None)
    try:
        cdb.execute('PRAGMA busy_timeout = 30000')
        for statement in _CONTROL_DDL:
            cdb.execute(statement)
        cdb.execute('PRAGMA journal_mode=WAL')
        cdb.execute('BEGIN IMMEDIATE')
        row = cdb.execute(
            'SELECT active_path, members FROM binding WHERE id=1'
        ).fetchone()
        if row is None:
            if source is None:
                raise ValueError(
                    'first binding requires an existing results source')
            source_path = os.path.realpath(os.fspath(source))
            if source_path == control_path:
                raise ValueError(
                    'source must differ from the control path')
            seats = _validate_results(source_path)
            if frozenset(seats) != frozenset(members):
                raise ValueError(
                    'membership differs from the stored cohort')
            cdb.execute(
                'INSERT INTO binding(id, active_path, members) '
                'VALUES (1, ?, ?)',
                (source_path, json.dumps(sorted(members))))
            active_path = source_path
        else:
            bound_path, bound_members = row
            if source is not None:
                source_path = os.path.realpath(os.fspath(source))
                if source_path != bound_path:
                    raise ValueError(
                        'source does not match the bound active volume')
            if frozenset(json.loads(bound_members)) != frozenset(members):
                raise ValueError(
                    'membership differs from the stored cohort')
            # Reopen still validates the live authoritative schema/seats.
            _validate_results(bound_path, members)
            active_path = bound_path
        cdb.execute('COMMIT')
    except Exception:
        try:
            cdb.execute('ROLLBACK')
        except sqlite3.Error:
            pass
        raise
    finally:
        cdb.close()
    # WAL lets a parked read/upload stream coexist with concurrent writers.
    _enable_wal(active_path)
    return RoutedRendezvous(control_path, members)
