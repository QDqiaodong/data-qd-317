"""Persistent phase rendezvous for a fixed cohort.

Default mode keeps the original arrival-only protocol and its on-disk format.
Pass ``results=True`` to create a results database: fixed seats (1..16),
per-seat generations, pausable byte-chunk submissions, atomic per-phase
publication and streaming reads.  The two on-disk modes are incompatible and
opening a database created in one mode from the other raises ``ValueError``.

``Rendezvous.resilient(control, members, volumes)`` is a separate three-volume
fault-tolerant results store: a SQLite control database in its own directory
coordinates three dedicated payload directories.  Bodies are erasure-coded
(any two volumes reassemble a block), a single vanished volume never blocks
published reads or new commits, and an online, kill-resumable ``repair``
rebuilds a replaced empty volume.  It does not use the single-file on-disk
format and is reached only through the :meth:`Rendezvous.resilient` factory.

``Rendezvous.patches(phase)`` synthesizes a phase's paginating update from the
seats' published results, and :class:`Deployment` installs such updates into a
self-contained site mirror that can be reopened and activated without the
coordinator.  Both use only the standard library and leave the ordinary
``results=True`` arrival, submission and raw-read contracts unchanged.
"""
import fcntl
import hashlib
import json
import os
import sqlite3
import stat
import struct
import tempfile
import threading
from array import array
from collections.abc import Mapping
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

# Three-volume resilient mode.
REPAIRED = 'repaired'
UNAVAILABLE = 'unavailable'
MAX_SEAT_BYTES = 128
MI = 1024 * 1024

# Coordinator patch synthesis (Rendezvous.patches) and deployment installs.
MAX_PAGES = 8192
PAGE_SIZE = 64 * 1024
MAX_SEED_PAGES = 8192
MAX_TARGET_PHASE = 63
INVALID_PATCH = 'invalid_patch'
CONFLICT = 'conflict'
WRONG_BASE = 'wrong_base'
PREIMAGE_MISMATCH = 'preimage_mismatch'
INSTALLED = 'installed'
BUSY = 'busy'


class ResultUnavailable(Exception):
    """A published block cannot currently be reassembled from the volumes."""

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

    # -------------------------------------------------- patch synthesis
    @staticmethod
    def _parse_patch_base(data):
        """Decode a canonical ASCII decimal baseline phase, else ``None``."""
        if not isinstance(data, (bytes, bytearray, memoryview)):
            return None
        try:
            text = bytes(data).decode('ascii')
        except UnicodeDecodeError:
            return None
        digits = text[1:] if text[:1] == '-' else text
        if not digits or not all('0' <= ch <= '9' for ch in digits):
            return None
        if len(digits) > 1 and digits[0] == '0':
            return None
        if text[:1] == '-' and digits != '1':
            return None
        return int(text)

    @staticmethod
    def _parse_patch_record(data):
        """Decode one 4+32+64KiB page record, else ``None``."""
        if not isinstance(data, (bytes, bytearray, memoryview)):
            return None
        data = bytes(data)
        if len(data) != 4 + 32 + PAGE_SIZE:
            return None
        page = struct.unpack('>I', data[:4])[0]
        if page >= MAX_PAGES:
            return None
        return page, data[4:36], data[36:]

    def _iter_pages(self, phase, page_list, merged):
        conn = sqlite3.connect(self.path, timeout=10)
        try:
            conn.execute('PRAGMA busy_timeout = 10000')
            for page in page_list:
                _, member, seq = merged[page]
                row = conn.execute(
                    'SELECT data FROM chunks WHERE phase=? AND member=? AND seq=?',
                    (phase, member, seq)).fetchone()
                if row is None:
                    raise ResultUnavailable('page %d disappeared' % page)
                _, old, new = self._parse_patch_record(row[0])
                yield page, old, new
        finally:
            conn.close()

    def patches(self, phase):
        """Synthesize one phase's paginating update from each seat's result.

        Each seat publishes a canonical ASCII decimal baseline phase ``base``
        (``-1 <= base < phase``, ``-1`` for the seed) as its first block, then
        zero or more page records: 4-byte big-endian unsigned page number,
        32-byte old-page SHA-256 and the 64 KiB replacement page.  Pages may
        arrive out of order within a seat.  Whenever two seats supply the same
        page with different old hashes or different new bytes the phase is a
        ``conflict``; a malformed record makes it ``invalid_patch`` and a phase
        that has not completed reads back as ``not_published``.

        The format of the whole phase is settled before delivery, so a stream
        is only handed out once it is known to be free of format errors and
        conflicts.  It yields ``(page, old_digest, new_bytes)`` tuples ordered
        by page number with cross-seat duplicates removed: equal duplicate
        records are folded away while even one differing copy is a conflict,
        which also collapses equal updates of the same page within one seat.
        Since only digests/references are retained, the streaming delivery
        stays within the small-memory budget even for large updates.
        """
        if not self.results_mode:
            raise ValueError('patches requires results=True')
        self._check_phase(phase)
        with self._db() as db:
            current_phase = db.execute(
                'SELECT phase FROM rounds WHERE id=1').fetchone()[0]
            rows = db.execute(
                'SELECT member FROM results WHERE phase=? ORDER BY member',
                (phase,)).fetchall()
        if phase >= current_phase or not rows:
            return NOT_PUBLISHED
        bases = {}
        merged = {}
        for (member,) in rows:
            conn = sqlite3.connect(self.path, timeout=10)
            try:
                conn.execute('PRAGMA busy_timeout = 10000')
                cursor = conn.execute(
                    'SELECT seq, data FROM chunks WHERE phase=? AND member=? '
                    'ORDER BY seq', (phase, member))
                first = cursor.fetchone()
                if first is None or first[0] != 0:
                    return INVALID_PATCH
                base = self._parse_patch_base(first[1])
                if base is None or not -1 <= base < phase:
                    return INVALID_PATCH
                bases[member] = base
                while True:
                    row = cursor.fetchone()
                    if row is None:
                        break
                    record = self._parse_patch_record(row[1])
                    if record is None:
                        return INVALID_PATCH
                    page, old, new = record
                    digest = hashlib.sha256(bytes(old) + bytes(new)).digest()
                    prior = merged.get(page)
                    if prior is not None and prior[0] != digest:
                        return CONFLICT
                    merged[page] = (digest, member, row[0])
            finally:
                conn.close()

        if len(set(bases.values())) != 1:
            # A merged update applies to one baseline only; seats that paginate
            # from different baselines cannot be combined safely.
            return CONFLICT
        return bases.popitem()[1], self._iter_pages(
            phase, sorted(merged), merged)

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

    @classmethod
    def resilient(cls, control, members, volumes):
        """Open (or reopen) the three-volume fault-tolerant results store.

        *control* is the SQLite control database inside its own dedicated
        directory.  *volumes* are three dedicated, mutually non-containing
        payload directories in a fixed order.  The first creation requires
        all three volumes to be empty; later reopenings use the same control
        database, the same seats and the same ordered volume paths, and the
        volume directories may be missing.
        """
        return _resilient_factory(control, members, volumes)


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


# ------------------------------------------------------------- resilient mode
_RESILIENT_DDL = (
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
    'CREATE TABLE IF NOT EXISTS results ('
    '  phase INTEGER NOT NULL, member TEXT NOT NULL,'
    '  gen INTEGER NOT NULL, nchunks INTEGER NOT NULL, nbytes INTEGER NOT NULL,'
    "  layout TEXT NOT NULL DEFAULT 'split', PRIMARY KEY (phase, member))",
    'CREATE TABLE IF NOT EXISTS uploads ('
    '  id INTEGER PRIMARY KEY AUTOINCREMENT,'
    '  phase INTEGER NOT NULL, member TEXT NOT NULL)',
    'CREATE TABLE IF NOT EXISTS volume_state ('
    '  vol INTEGER PRIMARY KEY CHECK (vol BETWEEN 0 AND 2), state TEXT NOT NULL)',
    'CREATE TABLE IF NOT EXISTS repair ('
    '  vol INTEGER PRIMARY KEY, phase INTEGER NOT NULL,'
    '  member TEXT NOT NULL, pid INTEGER NOT NULL)',
)

_SPLIT = 'split'
_REPAIR_STATE = 'repair'
_HEALTHY_STATE = 'healthy'
_DEAD_STATE = 'dead'
_SHARD_HEADER = 4          # big-endian original chunk length
_FINALIZE_TRIES = 4


def _encode_shards(chunk):
    """Split one chunk into two equal shards plus their XOR parity shard."""
    n = len(chunk)
    half = (n + 1) // 2
    s0 = chunk[:half]
    s1 = chunk[half:]
    if len(s1) < half:                      # odd length: pad the second shard
        s1 = s1 + b'\x00'
    parity = bytes(a ^ b for a, b in zip(s0, s1))
    header = n.to_bytes(_SHARD_HEADER, 'big')
    return header + s0, header + s1, header + parity


def _reconstruct(available):
    """Reassemble a chunk from any two of the three header-prefixed shards."""
    by_index = {}
    for index, blob in available:
        # A valid shard is at least the header itself (an empty chunk yields
        # header-only shards), so reject only strictly shorter blobs.
        if (blob is None or len(blob) < _SHARD_HEADER
                or index not in (0, 1, 2) or index in by_index):
            continue
        by_index[index] = blob
    if len(by_index) < 2:
        return None
    n = int.from_bytes(by_index[next(iter(by_index))][:_SHARD_HEADER], 'big')
    if n == 0:
        return b''
    half = (n + 1) // 2
    try:
        if 0 in by_index and 1 in by_index:
            s0 = by_index[0][_SHARD_HEADER:]
            s1 = by_index[1][_SHARD_HEADER:]
        elif 0 in by_index and 2 in by_index:
            s0 = by_index[0][_SHARD_HEADER:]
            p = by_index[2][_SHARD_HEADER:]
            if len(s0) != len(p):
                return None
            s1 = bytes(a ^ b for a, b in zip(s0, p))
        else:
            s1 = by_index[1][_SHARD_HEADER:]
            p = by_index[2][_SHARD_HEADER:]
            if len(s1) != len(p):
                return None
            s0 = bytes(a ^ b for a, b in zip(s1, p))
        if len(s0) != half or len(s1) < n - half:
            return None
        return s0 + s1[:n - half]
    except (ValueError, IndexError):
        return None


def _is_within(child, parent):
    try:
        return os.path.commonpath([child, parent]) == parent
    except ValueError:
        return False


def _fsync_dir(path):
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _rmtree_quiet(path):
    import shutil
    try:
        shutil.rmtree(path)
    except OSError:
        pass


def _unlink_quiet(path):
    try:
        os.unlink(path)
    except OSError:
        pass


class ResilientRendezvous:
    """Three-volume results rendezvous tolerating any single volume loss.

    Payload layout per result row: ``split`` keeps one header-prefixed shard
    per volume (two data shards plus XOR parity, any two reassemble the block);
    ``mirror:a:b`` rows, written while a volume is missing, keep a verbatim
    copy on each of the two survivors.  The control database holds all
    coordination and location metadata; payload files live only in the three
    dedicated volume directories.
    """

    def __init__(self, control_path, members, volume_paths, creating):
        self.results_mode = True
        self.control_path = control_path
        self.volume_paths = tuple(volume_paths)
        members = tuple(members)
        if (not members or any(not isinstance(member, str) or not member
                               for member in members)
                or len(set(members)) != len(members)):
            raise ValueError('expected distinct nonempty member names')
        if not 1 <= len(members) <= MAX_SEATS:
            raise ValueError('results mode supports between 1 and 16 seats')
        if any(len(member.encode('utf-8')) > MAX_SEAT_BYTES for member in members):
            raise ValueError('seat names are at most 128 UTF-8 bytes')
        self.members = frozenset(members)
        self._local = threading.local()
        self._tag = os.getpid()
        conn = self._new_control()
        try:
            for statement in _RESILIENT_DDL:
                conn.execute(statement)
            if creating:
                conn.execute('BEGIN IMMEDIATE')
                try:
                    if conn.execute("SELECT 1 FROM meta WHERE key='mode'").fetchone():
                        raise ValueError('control database already exists')
                    conn.execute(
                        "INSERT INTO meta(key, value) VALUES ('mode', 'resilient')")
                    conn.execute(
                        "INSERT INTO meta(key, value) VALUES ('members', ?)",
                        (json.dumps(sorted(members)),))
                    conn.execute(
                        "INSERT INTO meta(key, value) VALUES ('volumes', ?)",
                        (json.dumps(self.volume_paths),))
                    conn.executemany(
                        'INSERT INTO seats(name) VALUES (?)', ((m,) for m in members))
                    conn.executemany(
                        'INSERT INTO generations(member, gen) VALUES (?, 0)',
                        ((m,) for m in members))
                    conn.execute(
                        'INSERT INTO rounds(id, phase, started) VALUES (1, 0, 0)')
                    conn.executemany(
                        'INSERT INTO volume_state(vol, state) VALUES (?, ?)',
                        ((i, _HEALTHY_STATE) for i in range(3)))
                    conn.execute('COMMIT')
                except Exception:
                    conn.execute('ROLLBACK')
                    raise
            else:
                row = conn.execute(
                    "SELECT value FROM meta WHERE key='mode'").fetchone()
                if row is None or row[0] != 'resilient':
                    raise ValueError('control database is not a resilient store')
                stored_members = conn.execute(
                    "SELECT value FROM meta WHERE key='members'").fetchone()
                if stored_members is None or frozenset(
                        json.loads(stored_members[0])) != self.members:
                    raise ValueError('membership differs from the stored cohort')
                stored_volumes = conn.execute(
                    "SELECT value FROM meta WHERE key='volumes'").fetchone()
                if (stored_volumes is None
                        or tuple(json.loads(stored_volumes[0]))
                        != self.volume_paths):
                    raise ValueError(
                        'volume paths must match the stored ordered set on reopen')
                seats = frozenset(name for name, in conn.execute(
                    'SELECT name FROM seats'))
                if seats != self.members:
                    raise ValueError('membership differs from the stored cohort')
                for i in range(3):
                    conn.execute(
                        'INSERT OR IGNORE INTO volume_state(vol, state) '
                        'VALUES (?, ?)', (i, _HEALTHY_STATE))
                # Reconcile stored state with the filesystem on every open.
                for i in range(3):
                    row = conn.execute(
                        'SELECT state FROM volume_state WHERE vol=?',
                        (i,)).fetchone()
                    current = row[0] if row is not None else _HEALTHY_STATE
                    if not os.path.isdir(self.volume_paths[i]):
                        # A healthy entry whose directory vanished is dead
                        # until an explicit repair rebuilds it.
                        if current == _HEALTHY_STATE:
                            conn.execute(
                                "UPDATE volume_state SET state=? WHERE vol=?",
                                (_DEAD_STATE, i))
                    elif current != _HEALTHY_STATE:
                        # A temporarily detached volume whose full payload has
                        # returned is healthy again.  An empty replacement
                        # directory (permanent loss awaiting repair) has no
                        # payload and stays non-healthy.
                        if self._volume_is_complete(conn, i):
                            conn.execute(
                                "UPDATE volume_state SET state=? WHERE vol=?",
                                (_HEALTHY_STATE, i))
                            conn.execute('DELETE FROM repair WHERE vol=?', (i,))
        finally:
            conn.close()

    # ------------------------------------------------------------ connections
    def _new_control(self):
        # Rollback journaling (no WAL): an idle control directory holds only
        # the single database file, and synchronous=FULL makes every metadata
        # commit durable before the matching payload writes are trusted.
        conn = sqlite3.connect(self.control_path, timeout=30,
                               isolation_level=None)
        conn.execute('PRAGMA busy_timeout = 30000')
        conn.execute('PRAGMA synchronous=FULL')
        return conn

    def _control(self):
        conn = getattr(self._local, 'control', None)
        if conn is None:
            conn = self._new_control()
            self._local.control = conn
        return conn

    @contextmanager
    def _tx(self, write=False):
        conn = self._control()
        conn.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
        try:
            yield conn
        except Exception:
            conn.execute('ROLLBACK')
            raise
        else:
            conn.execute('COMMIT')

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

    # ------------------------------------------------------------ volume state
    def _present_volumes(self):
        return tuple(i for i in range(3) if os.path.isdir(self.volume_paths[i]))

    def _dead_volumes(self, conn):
        return frozenset(vol for vol, state in conn.execute(
            'SELECT vol, state FROM volume_state '
            "WHERE state != '%s'" % _HEALTHY_STATE))

    def _sync_volume_states(self, conn):
        """Observe reality: a healthy entry whose directory vanished is dead."""
        for vol in range(3):
            if not os.path.isdir(self.volume_paths[vol]):
                self._mark_dead(conn, vol)

    def _alive_volumes(self, conn):
        self._sync_volume_states(conn)
        dead = self._dead_volumes(conn)
        return tuple(i for i in range(3)
                     if i not in dead and os.path.isdir(self.volume_paths[i]))

    def _mark_dead(self, conn, vol):
        conn.execute(
            "UPDATE volume_state SET state=? WHERE vol=? AND state=?",
            (_DEAD_STATE, vol, _HEALTHY_STATE))

    # --------------------------------------------------------------- file layout
    def _member_token(self, member):
        return 'm_' + member.encode('utf-8').hex()

    def _canon_dir(self, vol, member, phase):
        return os.path.join(self.volume_paths[vol], 'p',
                            self._member_token(member), str(phase))

    def _split_path(self, vol, member, phase, seq):
        return os.path.join(self._canon_dir(vol, member, phase),
                            's%d.split' % seq)

    def _full_path(self, vol, member, phase, seq):
        return os.path.join(self._canon_dir(vol, member, phase),
                            's%d.full' % seq)

    def _stage_dir(self, vol, upload_id):
        return os.path.join(self.volume_paths[vol], 't', 'u%d' % upload_id)

    def _stage_split_path(self, vol, upload_id, seq):
        return os.path.join(self._stage_dir(vol, upload_id),
                            's%d.v%d.split' % (seq, vol))

    def _stage_full_path(self, vol, upload_id, seq):
        return os.path.join(self._stage_dir(vol, upload_id),
                            's%d.v%d.full' % (seq, vol))

    def _atomic_write(self, path, data):
        directory = os.path.dirname(path)
        os.makedirs(directory, exist_ok=True)
        tmp = os.path.join(directory,
                           '.tmp-%d-%d' % (self._tag, threading.get_ident()))
        with open(tmp, 'wb') as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
        _fsync_dir(directory)

    def _write_volumes(self, writes):
        """Write every (vol, path, data) pair; return volumes that vanished."""
        lost = set()
        for vol, path, data in writes:
            try:
                self._atomic_write(path, data)
            except OSError:
                if not os.path.isdir(self.volume_paths[vol]):
                    lost.add(vol)
                else:
                    raise
        return lost

    def _purge_attempt_artifacts(self, conn, member, phase):
        """Remove staging and orphan canonical files for one seat/phase."""
        ids = [row[0] for row in conn.execute(
            'SELECT id FROM uploads WHERE phase=? AND member=?',
            (phase, member))]
        conn.execute('DELETE FROM uploads WHERE phase=? AND member=?',
                     (phase, member))
        for vol in self._present_volumes():
            for upload_id in ids:
                _rmtree_quiet(self._stage_dir(vol, upload_id))
            _rmtree_quiet(self._canon_dir(vol, member, phase))

    # ------------------------------------------------------------- coordinator
    def state(self):
        with self._tx() as conn:
            phase = conn.execute(
                'SELECT phase FROM rounds WHERE id=1').fetchone()[0]
            arrived = tuple(m for m, in conn.execute(
                'SELECT member FROM arrivals WHERE phase=? ORDER BY member',
                (phase,)))
            return phase, arrived

    def replace(self, member, gen):
        """Compare ``gen`` with the member's current generation, bump and return it."""
        self._check_member(member)
        self._check_generation(gen)
        with self._tx(True) as conn:
            current = conn.execute(
                'SELECT gen FROM generations WHERE member=?',
                (member,)).fetchone()[0]
            if gen != current:
                return STALE
            if current >= MAX_GENERATION:
                raise ValueError('generation range exhausted')
            new_gen = current + 1
            conn.execute('UPDATE generations SET gen=? WHERE member=?',
                         (new_gen, member))
            current_phase = conn.execute(
                'SELECT phase FROM rounds WHERE id=1').fetchone()[0]
            committed = conn.execute(
                'SELECT 1 FROM results WHERE phase=? AND member=?',
                (current_phase, member)).fetchone()
            if not committed:
                # The lost seat's old arrival and any partial upload are void.
                conn.execute(
                    'DELETE FROM arrivals WHERE phase=? AND member=?',
                    (current_phase, member))
                self._purge_attempt_artifacts(conn, member, current_phase)
            return new_gen

    def arrive(self, member, phase, gen):
        self._check_member(member)
        self._check_phase(phase)
        self._check_generation(gen)
        with self._tx(True) as conn:
            current_phase, started = conn.execute(
                'SELECT phase, started FROM rounds WHERE id=1').fetchone()
            current_gen = conn.execute(
                'SELECT gen FROM generations WHERE member=?',
                (member,)).fetchone()[0]
            # Stale generations win over every phase rule, including replays
            # of phases that have already ended.
            if gen != current_gen:
                return STALE
            if phase < current_phase:
                return RELEASED
            if phase > current_phase:
                raise ValueError('phase is not open')
            conn.execute(
                'INSERT INTO arrivals(phase, member, gen) VALUES (?, ?, ?) '
                'ON CONFLICT(phase, member) DO UPDATE SET gen=excluded.gen',
                (phase, member, gen))
            count = conn.execute(
                'SELECT COUNT(*) FROM arrivals WHERE phase=?',
                (phase,)).fetchone()[0]
            if count >= len(self.members):
                # Once a phase has started it never withdraws; a replacement
                # seat filling the gap makes the rendezvous release again.
                conn.execute('UPDATE rounds SET started=1 WHERE id=1')
                return RELEASED
            return WAITING

    def _precheck(self, conn, member, phase, gen):
        current_phase, started = conn.execute(
            'SELECT phase, started FROM rounds WHERE id=1').fetchone()
        current_gen = conn.execute(
            'SELECT gen FROM generations WHERE member=?', (member,)).fetchone()[0]
        if gen != current_gen:
            return STALE
        if phase > current_phase:
            raise ValueError('phase is not open')
        if conn.execute('SELECT 1 FROM results WHERE phase=? AND member=?',
                        (phase, member)).fetchone() is not None:
            # Same seat/phase retry keeps the original committed result.
            return COMMITTED
        if phase < current_phase:
            return NOT_READY
        if not started or conn.execute(
                'SELECT 1 FROM arrivals WHERE phase=? AND member=?',
                (phase, member)).fetchone() is None:
            return NOT_READY
        return 'open'

    # ------------------------------------------------------------------ finish
    def finish(self, member, phase, gen, chunks):
        """Stream a pausable byte-chunk iterator and commit the seat's result."""
        self._check_member(member)
        self._check_phase(phase)
        self._check_generation(gen)
        try:
            iterator = iter(chunks)
        except TypeError as exc:
            raise ValueError('chunks must be an iterable of bytes') from exc

        with self._tx() as conn:
            decision = self._precheck(conn, member, phase, gen)
        if decision != 'open':
            return decision
        with self._tx(True) as conn:
            if len(self._alive_volumes(conn)) < 2:
                return UNAVAILABLE
            self._purge_attempt_artifacts(conn, member, phase)
            upload_id = conn.execute(
                'INSERT INTO uploads(phase, member) VALUES (?, ?)',
                (phase, member)).lastrowid

        # Mirror mode once any single volume is gone: every degraded-era chunk
        # exists verbatim on both survivors, so losing another volume keeps
        # the new result fully readable from the lone remaining one.
        mirrored = False
        degraded_skip = False
        count = 0
        total = 0
        try:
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
                with self._tx(True) as conn:
                    alive = self._alive_volumes(conn)
                    if len(alive) < 2:
                        # Keep draining the non-replayable iterator; the
                        # finalize below returns unavailable without writing.
                        degraded_skip = True
                        continue
                    if not mirrored and len(alive) == 3:
                        shards = _encode_shards(data)
                        lost = self._write_volumes([
                            (vol, self._stage_split_path(vol, upload_id, count - 1),
                             shards[slot])
                            for slot, vol in enumerate(alive)])
                        if lost:
                            for vol in lost:
                                self._mark_dead(conn, vol)
                            mirrored = True
                    else:
                        mirrored = True
                        lost = self._write_volumes([
                            (vol, self._stage_full_path(vol, upload_id, count - 1),
                             data) for vol in alive])
                        if lost:
                            for vol in lost:
                                self._mark_dead(conn, vol)
        except BaseException:
            self._abort_attempt(upload_id)
            raise

        try:
            return self._finalize(member, phase, gen, upload_id, count, total,
                                  degraded_skip)
        finally:
            self._discard_staging(upload_id)

    def _abort_attempt(self, upload_id):
        try:
            with self._tx(True) as conn:
                conn.execute('DELETE FROM uploads WHERE id=?', (upload_id,))
        except sqlite3.Error:
            pass
        self._discard_staging(upload_id)

    def _discard_staging(self, upload_id):
        for vol in self._present_volumes():
            _rmtree_quiet(self._stage_dir(vol, upload_id))

    def _read_file(self, path):
        try:
            with open(path, 'rb') as handle:
                return handle.read()
        except OSError:
            return None

    def _load_chunk(self, upload_id, seq, alive):
        """Recover one streamed chunk from whatever staging survived."""
        fulls = []
        shards = []
        for vol in alive:
            blob = self._read_file(
                self._stage_full_path(vol, upload_id, seq))
            if blob is not None:
                fulls.append(blob)
                continue
            blob = self._read_file(
                self._stage_split_path(vol, upload_id, seq))
            if blob is not None:
                shards.append((vol, blob))
        if fulls:
            return fulls[0]
        return _reconstruct(shards)

    def _finalize(self, member, phase, gen, upload_id, count, total,
                  degraded_skip):
        if degraded_skip:
            with self._tx(True) as conn:
                conn.execute('DELETE FROM uploads WHERE id=?', (upload_id,))
            return UNAVAILABLE
        last_error = None
        for _ in range(_FINALIZE_TRIES):
            with self._tx(True) as conn:
                decision = self._precheck(conn, member, phase, gen)
                if decision != 'open':
                    conn.execute('DELETE FROM uploads WHERE id=?', (upload_id,))
                    return decision
                alive = self._alive_volumes(conn)
                if len(alive) < 2:
                    conn.execute('DELETE FROM uploads WHERE id=?', (upload_id,))
                    return UNAVAILABLE
                try:
                    if len(alive) == 3:
                        layout = _SPLIT
                        for seq in range(count):
                            chunk = self._load_chunk(upload_id, seq, alive)
                            if chunk is None:
                                raise OSError('staging shards missing')
                            shards = _encode_shards(chunk)
                            for slot, vol in enumerate(alive):
                                self._atomic_write(
                                    self._split_path(vol, member, phase, seq),
                                    shards[slot])
                    else:
                        layout = 'mirror:%d:%d' % (alive[0], alive[1])
                        for seq in range(count):
                            chunk = self._load_chunk(upload_id, seq, alive)
                            if chunk is None:
                                raise OSError('staging chunks missing')
                            for vol in alive:
                                self._atomic_write(
                                    self._full_path(vol, member, phase, seq),
                                    chunk)
                except OSError as exc:
                    last_error = exc
                    # A volume vanished between the liveness check and the
                    # writes: record it and retry the whole finalize while at
                    # least two volumes remain.
                    for vol in range(3):
                        if not os.path.isdir(self.volume_paths[vol]):
                            self._mark_dead(conn, vol)
                    continue
                conn.execute(
                    'INSERT INTO results(phase, member, gen, nchunks, nbytes, '
                    'layout) VALUES (?, ?, ?, ?, ?, ?)',
                    (phase, member, gen, count, total, layout))
                conn.execute('DELETE FROM uploads WHERE id=?', (upload_id,))
                committed_count = conn.execute(
                    'SELECT COUNT(*) FROM results WHERE phase=?',
                    (phase,)).fetchone()[0]
                if committed_count >= len(self.members):
                    conn.execute(
                        'UPDATE rounds SET phase=phase+1, started=0 '
                        'WHERE id=1 AND phase=?', (phase,))
                return COMMITTED
        raise ResultUnavailable('commit could not be placed on two volumes') \
            if last_error is not None else UNAVAILABLE

    # -------------------------------------------------------------------- read
    def read(self, member, phase):
        """Return a streaming chunk iterator for a published seat result.

        Returns ``not_published`` while the phase has not completed.  A block
        that the surviving volumes cannot reassemble raises
        :class:`ResultUnavailable`; reopening the read after repair retries.
        """
        self._check_member(member)
        self._check_phase(phase)
        with self._tx() as conn:
            current_phase = conn.execute(
                'SELECT phase FROM rounds WHERE id=1').fetchone()[0]
            row = conn.execute(
                'SELECT nchunks FROM results WHERE phase=? AND member=?',
                (phase, member)).fetchone()
        if row is None or phase >= current_phase:
            return NOT_PUBLISHED
        nchunks = row[0]
        return self._iter_result(member, phase, nchunks)

    def _iter_result(self, member, phase, nchunks):
        # A dedicated connection: the stream may park for a long time while
        # other processes keep writing, and it must survive volume failures
        # (or a repair flip) discovered block by block rather than up front.
        conn = self._new_control()
        try:
            for seq in range(nchunks):
                row = conn.execute(
                    'SELECT layout FROM results WHERE phase=? AND member=?',
                    (phase, member)).fetchone()
                layout = row[0] if row is not None else _SPLIT
                present = self._present_volumes()
                chunk = self._read_block(member, phase, seq, layout, present)
                if chunk is None:
                    # The layout may have flipped to split underneath a stream
                    # parked across a repair.
                    chunk = self._read_block(
                        member, phase, seq,
                        _SPLIT if layout != _SPLIT else 'mirror:0:1', present)
                if chunk is None:
                    raise ResultUnavailable(
                        'phase %d seat %r block %d is not recoverable'
                        % (phase, member, seq))
                yield chunk
        finally:
            conn.close()

    def _read_block(self, member, phase, seq, layout, present):
        if layout == _SPLIT:
            shards = []
            for vol in present:
                blob = self._read_file(
                    self._split_path(vol, member, phase, seq))
                if blob is not None:
                    shards.append((vol, blob))
            chunk = _reconstruct(shards)
            if chunk is not None:
                return chunk
            # Fall back to mirror copies not yet reclaimed by a repair.
            for vol in present:
                blob = self._read_file(
                    self._full_path(vol, member, phase, seq))
                if blob is not None:
                    return blob
            return None
        for vol in present:
            blob = self._read_file(
                self._full_path(vol, member, phase, seq))
            if blob is not None:
                return blob
        shards = []
        for vol in present:
            blob = self._read_file(
                self._split_path(vol, member, phase, seq))
            if blob is not None:
                shards.append((vol, blob))
        return _reconstruct(shards)

    # ------------------------------------------------------------------ repair
    def repair(self, volume, *, on_progress=None):
        """Rebuild one missing volume from the other two, online and resumably.

        Business reads and commits continue throughout.  A killed repair may
        be retried on the same target; progress is tracked in the control
        database.  Returns ``repaired`` once every committed result again
        tolerates the loss of any single volume.
        """
        target = os.path.realpath(os.fspath(volume))
        if target not in self.volume_paths:
            raise ValueError('repair target must be one of the configured volumes')
        idx = self.volume_paths.index(target)
        with self._tx(True) as conn:
            self._sync_volume_states(conn)
            state = conn.execute(
                'SELECT state FROM volume_state WHERE vol=?',
                (idx,)).fetchone()[0]
            result_count = conn.execute(
                'SELECT COUNT(*) FROM results').fetchone()[0]
            if not os.path.isdir(target):
                raise ValueError(
                    'repair target directory does not exist; create an empty '
                    'directory at the original path first')
            # A healthy marker is trusted only when the directory really
            # carries the published payload.  An empty replacement directory
            # at the same path is a rebuilt volume that still needs its bytes.
            has_payload = self._volume_has_payload(idx)
            if state == _HEALTHY_STATE and (has_payload or not result_count):
                return REPAIRED
            if state == _HEALTHY_STATE:
                # The marker was stale (no handle observed the disappearance);
                # treat the empty replacement as a dead volume to rebuild.
                state = _DEAD_STATE
            if state == _DEAD_STATE:
                # A dead volume that reappears is not trusted; only its staging
                # area is discarded.  Canonical payload files are reconciled by
                # the idempotent repair passes (existing correct shards are
                # kept, missing ones rebuilt from the other two volumes).
                _rmtree_quiet(os.path.join(target, 't'))
            conn.execute(
                'INSERT OR REPLACE INTO repair(vol, phase, member, pid) '
                'VALUES (?, -1, ?, ?)', (idx, '', os.getpid()))
            conn.execute(
                "UPDATE volume_state SET state=? WHERE vol=?",
                (_REPAIR_STATE, idx))
            estimated = conn.execute(
                "SELECT COALESCE(SUM(nbytes), 0) FROM results "
                "WHERE layout != ?", (_SPLIT,)).fetchone()[0]
        os.makedirs(os.path.join(target, 'p'), exist_ok=True)
        os.makedirs(os.path.join(target, 't'), exist_ok=True)
        self._cleanup_tempfiles(idx)

        # The callback may be omitted when the target needs less than 2 MiB.
        callback_allowed = estimated >= 2 * MI
        callback_fired = False
        written = 0
        while True:
            # Pass 1: degraded-era mirror rows -> split shards on the target,
            # one durable row flip at a time so a killed repair never loses
            # its place and concurrent commits keep landing meanwhile.
            with self._tx() as conn:
                mirror_rows = conn.execute(
                    'SELECT phase, member, nchunks FROM results '
                    "WHERE layout != ? ORDER BY phase, member",
                    (_SPLIT,)).fetchall()
            for phase, member, nchunks in mirror_rows:
                written += self._repair_mirror_row(idx, member, phase, nchunks)
                if (on_progress is not None and callback_allowed
                        and not callback_fired and written >= MI):
                    with self._tx() as conn:
                        more_mirror = conn.execute(
                            'SELECT COUNT(*) FROM results WHERE layout != ?',
                            (_SPLIT,)).fetchone()[0]
                    if more_mirror:
                        callback_fired = True
                        on_progress()

            # Pass 2: every published row must carry its target shard.  The
            # layout is re-read per row because a degraded commit landing while
            # this repair runs inserts a mirror row that still has to be
            # flipped; dispatch on the current layout rather than a snapshot.
            with self._tx() as conn:
                all_rows = conn.execute(
                    'SELECT phase, member, nchunks, layout FROM results '
                    'ORDER BY phase, member').fetchall()
            for phase, member, nchunks, layout in all_rows:
                if layout == _SPLIT:
                    written += self._repair_split_row(
                        idx, member, phase, nchunks)
                else:
                    written += self._repair_mirror_row(
                        idx, member, phase, nchunks)

            # Pass 3: the healthy flip shares one write transaction with the
            # final check, so no commit can slip in between the verification
            # and the state change.
            with self._tx(True) as conn:
                if not os.path.isdir(target):
                    raise ResultUnavailable(
                        'repair target vanished before completion')
                remaining = conn.execute(
                    'SELECT COUNT(*) FROM results WHERE layout != ?',
                    (_SPLIT,)).fetchone()[0]
                if remaining:
                    # New mirror rows arrived late (another volume failed);
                    # another repair pass is required first.
                    continue
                conn.execute(
                    "UPDATE volume_state SET state=? WHERE vol=?",
                    (_HEALTHY_STATE, idx))
                conn.execute('DELETE FROM repair WHERE vol=?', (idx,))
            self._cleanup_tempfiles(idx)
            return REPAIRED

    def _cleanup_tempfiles(self, idx):
        base = self.volume_paths[idx]
        if not os.path.isdir(base):
            return
        for root, _dirs, files in os.walk(base):
            for name in files:
                if name.startswith('.tmp-'):
                    _unlink_quiet(os.path.join(root, name))

    def _volume_has_payload(self, idx):
        """True when the volume directory holds any canonical payload file."""
        base = os.path.join(self.volume_paths[idx], 'p')
        if not os.path.isdir(base):
            return False
        for root, _dirs, files in os.walk(base):
            for name in files:
                if name.endswith(('.split', '.full')):
                    return True
        return False

    def _volume_is_complete(self, conn, idx):
        """True when every published row's files for *idx* are all present."""
        if not os.path.isdir(self.volume_paths[idx]):
            return False
        rows = conn.execute(
            'SELECT phase, member, nchunks, layout FROM results'
        ).fetchall()
        if not rows:
            # No published payload yet: an empty but present volume is fine.
            return True
        for phase, member, nchunks, layout in rows:
            for seq in range(nchunks):
                if layout == _SPLIT:
                    if not os.path.isfile(
                            self._split_path(idx, member, phase, seq)):
                        return False
                else:
                    # Mirror rows only ever live on their two survivor volumes;
                    # a third volume legitimately holds no copy of them.
                    survivors = self._mirror_volumes(layout)
                    if idx in survivors and not os.path.isfile(
                            self._full_path(idx, member, phase, seq)):
                        return False
        return True

    @staticmethod
    def _mirror_volumes(layout):
        try:
            _, a, b = layout.split(':')
            return int(a), int(b)
        except (ValueError, AttributeError):
            return ()

    def _repair_mirror_row(self, idx, member, phase, nchunks):
        """Flip one mirror row to split; return bytes newly written."""
        written = 0
        for seq in range(nchunks):
            chunk = None
            for vol in self._present_volumes():
                if vol == idx:
                    continue
                blob = self._read_file(
                    self._full_path(vol, member, phase, seq))
                if blob is not None:
                    chunk = blob
                    break
            if chunk is None:
                # A previous killed repair may already have split shards.
                chunk = self._read_block(
                    member, phase, seq, _SPLIT,
                    tuple(v for v in self._present_volumes() if v != idx))
            if chunk is None:
                raise ResultUnavailable(
                    'no surviving copy of phase %d seat %r block %d'
                    % (phase, member, seq))
            shards = _encode_shards(chunk)
            # Rebuild the split on every present volume first; the mirror
            # copies below are reclaimed only afterwards, so a loss of any
            # single volume during the flip never strands the row.
            for vol in self._present_volumes():
                path = self._split_path(vol, member, phase, seq)
                if not os.path.isfile(path):
                    self._atomic_write(path, shards[vol])
                    if vol == idx:
                        written += len(shards[vol])
        with self._tx(True) as conn:
            conn.execute(
                'UPDATE results SET layout=? WHERE phase=? AND member=? '
                "AND layout != ?", (_SPLIT, phase, member, _SPLIT))
        # Reclaim every verbatim mirror copy of this now-split row; readers
        # use the split layout once the control commit above is durable.
        for vol in self._present_volumes():
            for seq in range(nchunks):
                _unlink_quiet(self._full_path(vol, member, phase, seq))
        return written

    def _repair_split_row(self, idx, member, phase, nchunks):
        """Ensure the target shard exists; return bytes newly written."""
        written = 0
        for seq in range(nchunks):
            target_split = self._split_path(idx, member, phase, seq)
            if os.path.isfile(target_split):
                continue
            shards = []
            for vol in self._present_volumes():
                if vol == idx:
                    continue
                blob = self._read_file(
                    self._split_path(vol, member, phase, seq))
                if blob is not None:
                    shards.append((vol, blob))
            chunk = _reconstruct(shards)
            if chunk is None:
                raise ResultUnavailable(
                    'cannot rebuild phase %d seat %r block %d'
                    % (phase, member, seq))
            encoded = _encode_shards(chunk)
            self._atomic_write(target_split, encoded[idx])
            written += len(encoded[idx])
        # Split rows never need verbatim copies; remove any stragglers.
        for vol in self._present_volumes():
            for seq in range(nchunks):
                _unlink_quiet(self._full_path(vol, member, phase, seq))
        return written


def _resilient_factory(control, members, volumes):
    """Implementation behind :meth:`Rendezvous.resilient`."""
    control_path = os.path.realpath(os.fspath(control))
    volume_paths = tuple(os.path.realpath(os.fspath(v)) for v in volumes)
    members = tuple(members)
    if len(volume_paths) != 3:
        raise ValueError('resilient mode requires exactly three volume paths')
    if len(set(volume_paths)) != 3:
        raise ValueError('volume paths must be distinct')
    control_dir = os.path.dirname(control_path)
    if not control_dir or not os.path.isdir(control_dir):
        raise ValueError('control directory does not exist')
    for path in volume_paths:
        if not path or path == control_dir or path == control_path:
            raise ValueError('volume directories must differ from the control '
                             'directory')
        if _is_within(path, control_dir) or _is_within(control_dir, path):
            raise ValueError('control and volume directories must not contain '
                             'one another')
    for i in range(3):
        for j in range(i + 1, 3):
            if _is_within(volume_paths[i], volume_paths[j]) or _is_within(
                    volume_paths[j], volume_paths[i]):
                raise ValueError('volume directories must not contain one another')
    creating = not os.path.exists(control_path)
    if creating:
        for path in volume_paths:
            if not os.path.isdir(path):
                raise ValueError('volume directory does not exist: %s' % path)
            if os.listdir(path):
                raise ValueError('volume directories must be empty on first '
                                 'creation: %s' % path)
    # On reopen the volume directories may be missing; only the control
    # directory is required to keep serving in a degraded state.
    return ResilientRendezvous(control_path, members, volume_paths, creating)

# ------------------------------------------------------------ deployment site
_DEPLOY_DDL = (
    'CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)',
    'CREATE TABLE IF NOT EXISTS manifest ('
    '  phase INTEGER PRIMARY KEY, bases TEXT, npages INTEGER NOT NULL)',
    'CREATE TABLE IF NOT EXISTS pages ('
    '  phase INTEGER NOT NULL, page INTEGER NOT NULL,'
    '  old_hash BLOB NOT NULL, new_hash BLOB NOT NULL,'
    '  PRIMARY KEY (phase, page))',
)


def _sha(data):
    return hashlib.sha256(data).digest()


def _page_path(phases_dir, phase, page):
    # Paths stay short and sortable thanks to the page ceiling.
    return os.path.join(phases_dir, '%02d' % phase, '%04d' % page + '.pg')


def _atomic_page_write(path, data, tmpdir):
    directory = os.path.dirname(path)
    os.makedirs(directory, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=tmpdir, prefix='.tmp-page-')
    try:
        with os.fdopen(fd, 'wb') as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.rename(tmp, path)
    except BaseException:
        _unlink_quiet(tmp)
        raise
    _fsync_dir(directory)


class Deployment:
    """Site-side installed mirror of the coordinator's paginating updates.

    The directory is self-contained: ``seed.pages`` is the seed image (1..8192
    consecutive 64 KiB pages), ``manifest.db`` records the active phase (the
    seed is phase ``-1``) and every prepared phase's page digests,
    ``phases/<p>/<page>.pg`` holds the landed page bytes, and ``tmp/`` holds
    temporary files (including any a killed process leaves behind).  Writers
    serialize on ``lock`` (an ``flock``), so writes never overlap; readers are
    lock-free and may run while another process stages, activates or dies.

    Persistent growth stays within ``N + 2D + 2 MiB``: the seed of ``N`` bytes,
    the manifest and page digests, and at most one retained body copy per
    prepared-or-activated update.  In-flight readers only pin directory
    entries they already opened, and phase files are never deleted after an
    activation, so activation does not have to retain a second copy.
    """

    _SEED = 'seed.pages'
    _DB = 'manifest.db'
    _LOCK = 'lock'
    _TMP = 'tmp'
    _PHASES = 'phases'

    def __init__(self, directory, seed=None):
        self.directory = os.path.abspath(os.fspath(directory))
        self._seed = os.path.join(self.directory, self._SEED)
        self._db_path = os.path.join(self.directory, self._DB)
        self._lock_path = os.path.join(self.directory, self._LOCK)
        self._tmp = os.path.join(self.directory, self._TMP)
        self._phases = os.path.join(self.directory, self._PHASES)
        if seed is not None:
            self._create(seed)
        elif not os.path.isdir(self.directory):
            raise ValueError('deployment directory does not exist')
        self._recover()

    # --------------------------------------------------------------- setup
    @staticmethod
    def _seed_chunks(seed):
        if isinstance(seed, (str, os.PathLike)):
            try:
                size = os.stat(os.fspath(seed)).st_size
            except OSError as exc:
                raise ValueError('the seed file cannot be read: %s' % exc) from exc
            if size % PAGE_SIZE:
                raise ValueError('the seed is 1..8192 whole 64 KiB pages')
            pages = size // PAGE_SIZE
            if not 1 <= pages <= MAX_SEED_PAGES:
                raise ValueError('the seed is 1..8192 whole 64 KiB pages')

            def file_chunks():
                with open(os.fspath(seed), 'rb') as handle:
                    for _ in range(pages):
                        chunk = handle.read(PAGE_SIZE)
                        if len(chunk) != PAGE_SIZE:
                            raise ValueError('the seed file is truncated')
                        yield chunk

            return file_chunks()
        if isinstance(seed, (bytes, bytearray, memoryview)):
            data = bytes(seed)
            if len(data) % PAGE_SIZE:
                raise ValueError('the seed is 1..8192 whole 64 KiB pages')
            pages = len(data) // PAGE_SIZE
            if not 1 <= pages <= MAX_SEED_PAGES:
                raise ValueError('the seed is 1..8192 whole 64 KiB pages')
            return (data[i * PAGE_SIZE:(i + 1) * PAGE_SIZE] for i in range(pages))
        try:
            iterator = iter(seed)
        except TypeError as exc:
            raise ValueError('the seed is 1..8192 whole 64 KiB pages') from exc

        def checked():
            count = 0
            for chunk in iterator:
                if (not isinstance(chunk, (bytes, bytearray, memoryview))
                        or len(chunk) != PAGE_SIZE):
                    raise ValueError('the seed is 1..8192 whole 64 KiB pages')
                count += 1
                if count > MAX_SEED_PAGES:
                    raise ValueError('the seed is 1..8192 whole 64 KiB pages')
                yield bytes(chunk)
            if count < 1:
                raise ValueError('the seed is 1..8192 whole 64 KiB pages')

        return checked()

    def _create(self, seed):
        made_directory = False
        if os.path.exists(self.directory):
            if not os.path.isdir(self.directory):
                raise ValueError('deployment path must be a directory')
            if os.listdir(self.directory):
                raise ValueError('deployment directory is not empty')
        else:
            os.makedirs(self.directory)
            made_directory = True
        created = []
        try:
            self._write_seed(seed)
            created = [self._tmp, self._phases]
            os.makedirs(self._tmp)
            os.makedirs(self._phases)
            self._init_manifest()
        except BaseException:
            _unlink_quiet(self._seed)
            for suffix in ('', '-wal', '-shm'):
                _unlink_quiet(self._db_path + suffix)
            for path in created:
                _rmtree_quiet(path)
            if made_directory:
                _rmtree_quiet(self.directory)
            raise

    def _write_seed(self, seed):
        fd, tmp = tempfile.mkstemp(dir=self.directory, prefix='.tmp-seed-')
        try:
            count = 0
            with os.fdopen(fd, 'wb') as handle:
                for chunk in self._seed_chunks(seed):
                    count += 1
                    handle.write(chunk)
                handle.flush()
                os.fsync(handle.fileno())
            os.rename(tmp, self._seed)
        except BaseException:
            _unlink_quiet(tmp)
            raise
        _fsync_dir(self.directory)
        self._seed_pages = count

    def _init_manifest(self):
        conn = sqlite3.connect(self._db_path, timeout=30, isolation_level=None)
        try:
            conn.execute('PRAGMA busy_timeout = 30000')
            conn.execute('PRAGMA journal_mode=WAL')
            conn.execute('PRAGMA synchronous=NORMAL')
            conn.execute('BEGIN IMMEDIATE')
            for statement in _DEPLOY_DDL:
                conn.execute(statement)
            conn.execute("INSERT INTO meta(key, value) VALUES ('active', '-1')")
            conn.execute("INSERT INTO meta(key, value) VALUES ('npages', ?)",
                         (str(self._seed_pages),))
            conn.execute('COMMIT')
            conn.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        except BaseException:
            try:
                conn.execute('ROLLBACK')
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
        _fsync_dir(self.directory)

    def _recover(self):
        """Best-effort cleanup of temporary and killed staging leftovers.

        It only runs while no writer is inside a critical section.  If another
        process holds the write lock (for example a paused ``activate``
        callback), opening still succeeds immediately so the old image can be
        read; that writer finishes its own cleanup.
        """
        if not os.path.isdir(self.directory):
            raise ValueError('deployment directory does not exist')
        if not os.path.isdir(self._tmp):
            os.makedirs(self._tmp)
        if not os.path.isdir(self._phases):
            os.makedirs(self._phases)
        if not os.path.exists(self._db_path):
            raise ValueError('deployment directory is not a valid store')
        handle = open(self._lock_path, 'a+b')
        acquired = False
        try:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                acquired = True
            except OSError:
                return
            for name in os.listdir(self._tmp):
                _unlink_quiet(os.path.join(self._tmp, name))
            conn = sqlite3.connect(self._db_path, timeout=30, isolation_level=None)
            try:
                conn.execute('PRAGMA busy_timeout = 30000')
                conn.execute('PRAGMA journal_mode=WAL')
                conn.execute('BEGIN IMMEDIATE')
                if conn.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' "
                        "AND name='meta'").fetchone() is None:
                    raise ValueError('deployment directory is not a valid store')
                staging = conn.execute(
                    "SELECT value FROM meta WHERE key='staging'").fetchone()
                if staging is not None:
                    phase = int(staging[0])
                    _rmtree_quiet(os.path.join(self._phases, '%02d' % phase))
                    self._purge(conn, phase)
                    conn.execute("DELETE FROM meta WHERE key='staging'")
                conn.execute('COMMIT')
            finally:
                conn.close()
        except sqlite3.Error as exc:
            raise ValueError(
                'deployment directory is not a valid store: %s' % exc)
        finally:
            if acquired:
                try:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
                except OSError:
                    pass
            handle.close()

    # ------------------------------------------------------------ internals
    def _npages(self):
        conn = sqlite3.connect(self._db_path, timeout=10)
        try:
            conn.execute('PRAGMA busy_timeout = 10000')
            return int(conn.execute(
                "SELECT value FROM meta WHERE key='npages'").fetchone()[0])
        finally:
            conn.close()

    def _active(self):
        conn = sqlite3.connect(self._db_path, timeout=10)
        try:
            conn.execute('PRAGMA busy_timeout = 10000')
            row = conn.execute(
                "SELECT value FROM meta WHERE key='active'").fetchone()
        finally:
            conn.close()
        return None if row is None else int(row[0])

    def _seed_page(self, page):
        with open(self._seed, 'rb') as handle:
            handle.seek(page * PAGE_SIZE)
            data = handle.read(PAGE_SIZE)
        if len(data) != PAGE_SIZE:
            raise ResultUnavailable('the seed image is incomplete')
        return data

    def _page_file(self, phase, page):
        with open(_page_path(self._phases, phase, page), 'rb') as handle:
            data = handle.read(PAGE_SIZE)
        if len(data) != PAGE_SIZE:
            raise ResultUnavailable('a stored page is incomplete')
        return data

    def _resolve(self, conn, upto, page):
        """Bytes of *page* in the image as of phase *upto*.

        The newest phase at or below *upto* that rewrote the page wins; no
        such phase means the page still comes from the seed.
        """
        row = conn.execute(
            'SELECT MAX(phase) FROM pages WHERE phase<=? AND page=?',
            (upto, page)).fetchone()
        newest = row[0] if row else None
        if newest is None:
            return self._seed_page(page)
        return self._page_file(newest, page)

    @contextmanager
    def _writer(self):
        os.makedirs(self._tmp, exist_ok=True)
        handle = open(self._lock_path, 'a+b')
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            yield
        finally:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            finally:
                handle.close()

    def _connect(self):
        conn = sqlite3.connect(self._db_path, timeout=30, isolation_level=None)
        conn.execute('PRAGMA busy_timeout = 30000')
        return conn

    @staticmethod
    def _close_stream(pages):
        close = getattr(pages, 'close', None)
        if close is not None:
            try:
                close()
            except TypeError:
                pass

    def _purge(self, conn, phase):
        conn.execute('DELETE FROM pages WHERE phase=?', (phase,))
        conn.execute('DELETE FROM manifest WHERE phase=?', (phase,))

    # ---------------------------------------------------------------- API
    def active(self):
        """Pin the active image and stream its raw pages in page order.

        ``(phase, pages)`` names the phase that was active when called and
        yields the whole image at that phase, one 64 KiB page per index.  Even
        if the caller pauses and another process activates a newer phase, this
        stream keeps resolving against the pinned phase and phase files are
        never removed, so draining it delivers exactly the original image.
        """
        phase = self._active()
        return phase, self._stream_image(phase)

    def prepared_phase(self):
        """Read-only report of the phase currently staged for activation.

        Returns ``None`` when no update is pending, otherwise the integer
        target phase recorded by a successful :meth:`stage`.  The active image
        and the prepared update are never touched.
        """
        conn = sqlite3.connect(self._db_path, timeout=10)
        try:
            conn.execute('PRAGMA busy_timeout = 10000')
            row = conn.execute(
                "SELECT value FROM meta WHERE key='prepared'").fetchone()
        finally:
            conn.close()
        return None if row is None else int(row[0])

    def _stream_image(self, upto):
        npages = self._npages()
        if npages < 1:
            raise ValueError('the seeded image has no pages')
        conn = sqlite3.connect(self._db_path, timeout=10)
        try:
            conn.execute('PRAGMA busy_timeout = 10000')
            rows = conn.execute(
                'SELECT phase, page FROM pages WHERE phase<=? ORDER BY phase',
                (upto,)).fetchall()
        finally:
            conn.close()
        newest = {}
        for phase, page in rows:
            newest[page] = phase
        for page in range(npages):
            phase = newest.get(page)
            if phase is None:
                yield self._seed_page(page)
            else:
                yield self._page_file(phase, page)

    def stage(self, phase, base, pages):
        """Consume one update stream and prepare *phase* for activation.

        The stream is only read when this request may make progress; the
        ``installed`` / ``prepared`` / ``busy`` / ``wrong_base`` outcomes
        return without touching it.  On ``prepared`` the update is durable but
        the active image is unchanged.  Any failure leaves the active image
        unchanged and this request unable to activate until a successful retry.
        """
        if not _is_real_int(phase) or not 0 <= phase <= MAX_TARGET_PHASE:
            raise ValueError('phase must be an integer in 0..63')
        if not _is_real_int(base) or not -1 <= base < phase:
            raise ValueError('-1 <= base < phase is required')
        with self._writer():
            npages = self._npages()
            for name in os.listdir(self._tmp):
                _unlink_quiet(os.path.join(self._tmp, name))
            with closing(self._connect()) as conn:
                conn.execute('BEGIN IMMEDIATE')
                active = int(conn.execute(
                    "SELECT value FROM meta WHERE key='active'").fetchone()[0])
                row = conn.execute(
                    "SELECT value FROM meta WHERE key='prepared'").fetchone()
                prepared = None if row is None else int(row[0])
                if prepared == phase:
                    manifest = conn.execute(
                        'SELECT bases FROM manifest WHERE phase=?',
                        (phase,)).fetchone()
                    bases = () if manifest is None else json.loads(manifest[0])
                    if base in bases:
                        conn.execute('ROLLBACK')
                        self._close_stream(pages)
                        return PREPARED
                    # Retrying the same phase from another baseline replaces
                    # its pending data rather than refusing the request.
                if active == phase:
                    conn.execute('ROLLBACK')
                    self._close_stream(pages)
                    return INSTALLED
                if prepared is not None:
                    conn.execute('ROLLBACK')
                    self._close_stream(pages)
                    return BUSY
                if active != base:
                    conn.execute('ROLLBACK')
                    self._close_stream(pages)
                    return WRONG_BASE
                # From here the input decides.  Reset any stale attempt and
                # mark this phase as staging so a kill can be cleaned up.
                self._purge(conn, phase)
                conn.execute(
                    "INSERT OR REPLACE INTO meta(key, value) "
                    "VALUES ('staging', ?)", (str(phase),))
                conn.execute('COMMIT')
            try:
                outcome = self._prepare(phase, base, npages, pages)
            except BaseException:
                self._abandon(phase)
                raise
            if outcome != PREPARED:
                self._abandon(phase)
                self._close_stream(pages)
                return outcome
            with closing(self._connect()) as conn:
                conn.execute('BEGIN IMMEDIATE')
                conn.execute(
                    "INSERT OR REPLACE INTO meta(key, value) "
                    "VALUES ('prepared', ?)", (str(phase),))
                conn.execute("DELETE FROM meta WHERE key='staging'")
                conn.execute('COMMIT')
                conn.execute('PRAGMA wal_checkpoint(TRUNCATE)')
            _fsync_dir(self.directory)
            self._close_stream(pages)
            return PREPARED

    def _prepare(self, phase, base, npages, pages):
        try:
            iterator = iter(pages)
        except TypeError as exc:
            raise ValueError(
                'pages must be an iterable of update triples') from exc
        target_dir = os.path.join(self._phases, '%02d' % phase)
        first = last = None
        count = 0
        conn = self._connect()
        try:
            conn.execute('BEGIN IMMEDIATE')
            try:
                for item in iterator:
                    page, old, new = self._check_record(item, npages)
                    if first is not None and page <= last:
                        raise ValueError(
                            'updates must be in strictly ascending page order')
                    first = page if first is None else first
                    last = page
                    count += 1
                    if _sha(self._resolve(conn, base, page)) != old:
                        conn.execute('ROLLBACK')
                        return PREIMAGE_MISMATCH
                    conn.execute(
                        'INSERT INTO pages(phase, page, old_hash, new_hash) '
                        'VALUES (?, ?, ?, ?)',
                        (phase, page, old, _sha(new)))
                    _atomic_page_write(
                        _page_path(self._phases, phase, page), new, self._tmp)
                conn.execute(
                    'INSERT INTO manifest(phase, bases, npages) VALUES (?, ?, ?)',
                    (phase, json.dumps([base]), count))
                conn.execute('COMMIT')
            except BaseException:
                try:
                    conn.execute('ROLLBACK')
                except sqlite3.Error:
                    pass
                raise
        finally:
            conn.close()
        _fsync_dir(target_dir)
        _fsync_dir(self.directory)
        return PREPARED

    @staticmethod
    def _check_record(item, npages):
        if not isinstance(item, (tuple, list)) or len(item) != 3:
            raise ValueError(
                'each update must be a (page, old_digest, new_bytes) triple')
        page, old, new = item
        if not _is_real_int(page) or not 0 <= page < npages or page >= MAX_PAGES:
            raise ValueError('page is outside the local image')
        if not isinstance(old, (bytes, bytearray, memoryview)):
            raise ValueError('the old digest must be 32 bytes')
        old = bytes(old)
        if len(old) != 32:
            raise ValueError('the old digest must be 32 bytes')
        if not isinstance(new, (bytes, bytearray, memoryview)):
            raise ValueError('the new page must be 64 KiB bytes')
        new = bytes(new)
        if len(new) != PAGE_SIZE:
            raise ValueError('the new page must be 64 KiB bytes')
        return page, old, new

    def _abandon(self, phase):
        try:
            with closing(self._connect()) as conn:
                conn.execute('BEGIN IMMEDIATE')
                self._purge(conn, phase)
                conn.execute("DELETE FROM meta WHERE key='staging'")
                conn.execute('COMMIT')
        except sqlite3.Error:
            pass
        _rmtree_quiet(os.path.join(self._phases, '%02d' % phase))

    def activate(self, phase, *, on_ready=None):
        """Make a prepared phase the active image.

        ``on_ready`` runs on the first flip, once the local data is durably
        prepared and while the old image is still active; other processes may
        open and read the old image during it.  If the process dies in the
        callback or while the pointer flips, reopening sees a complete old or
        complete new image, and the prepared data remains so activation can be
        retried.
        """
        if not _is_real_int(phase) or not 0 <= phase <= MAX_TARGET_PHASE:
            raise ValueError('phase must be an integer in 0..63')
        if on_ready is not None and not callable(on_ready):
            raise ValueError('on_ready must be callable')
        with self._writer():
            with closing(self._connect()) as conn:
                conn.execute('BEGIN IMMEDIATE')
                active = int(conn.execute(
                    "SELECT value FROM meta WHERE key='active'").fetchone()[0])
                row = conn.execute(
                    "SELECT value FROM meta WHERE key='prepared'").fetchone()
                prepared = None if row is None else int(row[0])
                has_manifest = conn.execute(
                    'SELECT 1 FROM manifest WHERE phase=?',
                    (phase,)).fetchone() is not None
                conn.execute('ROLLBACK')
            if active == phase:
                return INSTALLED
            if prepared != phase or not has_manifest:
                return NOT_PREPARED
            if on_ready is not None:
                on_ready()
            with closing(self._connect()) as conn:
                conn.execute('BEGIN IMMEDIATE')
                active = int(conn.execute(
                    "SELECT value FROM meta WHERE key='active'").fetchone()[0])
                row = conn.execute(
                    "SELECT value FROM meta WHERE key='prepared'").fetchone()
                prepared = None if row is None else int(row[0])
                if active == phase:
                    conn.execute('ROLLBACK')
                    return INSTALLED
                if prepared != phase:
                    conn.execute('ROLLBACK')
                    return NOT_PREPARED
                # One atomic flip: readers resolve the pointer before opening
                # files, so a crash leaves the whole old or the whole new image.
                conn.execute(
                    "UPDATE meta SET value=? WHERE key='active'", (str(phase),))
                conn.execute("DELETE FROM meta WHERE key='prepared'")
                conn.execute('COMMIT')
                conn.execute('PRAGMA wal_checkpoint(TRUNCATE)')
            _fsync_dir(self.directory)
            return INSTALLED


# ------------------------------------------------------------- upgrade waves
def _is_name(value):
    return isinstance(value, str) and value


def _unique_names(items, label):
    """Materialize a site-name iterable, rejecting duplicates and bad values."""
    try:
        iterator = iter(items)
    except TypeError as exc:
        raise ValueError('%s must be an iterable of site names' % label) from exc
    names = []
    seen = set()
    for name in iterator:
        if not _is_name(name):
            raise ValueError('%s contains an invalid site name' % label)
        if name in seen:
            raise ValueError('%s contains duplicate site %r' % (label, name))
        seen.add(name)
        names.append(name)
    return names


def _validate_sites_tenants(sites, tenants, capacity):
    if not isinstance(sites, Mapping):
        raise ValueError('sites must be a mapping of site name to directory')
    for name, directory in sites.items():
        if not _is_name(name):
            raise ValueError('sites contains an invalid site name')
        if not isinstance(directory, (str, os.PathLike)) or not directory:
            raise ValueError('site %r has an invalid deployment directory' % name)
    known = set(sites)
    if not isinstance(tenants, Mapping):
        raise ValueError('tenants must be a mapping of tenant name to a triple')
    parsed = {}
    for tenant, spec in tenants.items():
        if not _is_name(tenant):
            raise ValueError('tenants contains an invalid tenant name')
        if (not isinstance(spec, tuple) or len(spec) != 3
                or not all(_is_real_int(value) for value in spec[1:])):
            raise ValueError('tenant %r needs a (replicas, floor, min_phase) triple'
                             % tenant)
        replicas, floor, min_phase = spec
        names = _unique_names(replicas, 'replicas of tenant %r' % tenant)
        for name in names:
            if name not in known:
                raise ValueError('tenant %r names unknown site %r' % (tenant, name))
        if not 1 <= floor <= len(names):
            raise ValueError('tenant %r floor must be in 1..replicas' % tenant)
        if not -1 <= min_phase <= MAX_TARGET_PHASE:
            raise ValueError('tenant %r min_phase must be in -1..63' % tenant)
        parsed[tenant] = (tuple(names), floor, min_phase)
    if not _is_real_int(capacity) or not 1 <= capacity <= 18:
        raise ValueError('capacity must be an integer in 1..18')
    return known, parsed


def _active_phase(directory):
    deployment = Deployment(directory)
    phase, pages = deployment.active()
    # The stream is never drained; close its SQLite connection explicitly.
    close = getattr(pages, 'close', None)
    if close is not None:
        close()
    return phase


def plan_waves(sites, tenants, online, targets, capacity):
    """Partition *targets* into the fewest safe simultaneously-paused batches.

    A batch is safe when every tenant keeps at least its floor of online
    replicas whose baseline active phase reaches ``min_phase`` after the whole
    batch is removed from service.  Offline sites, phase-short sites and the
    post-upgrade phases of targets upgraded in earlier batches can never fill
    a shortfall, so the same fixed baseline judges every batch.
    """
    known, parsed_tenants = _validate_sites_tenants(sites, tenants, capacity)
    online_names = _unique_names(online, 'online')
    target_names = _unique_names(targets, 'targets')
    online_set = set(online_names)
    target_set = set(target_names)
    for name in online_set | target_set:
        if name not in known:
            raise ValueError('unknown site %r' % name)
    if not target_set <= online_set:
        raise ValueError('targets must be a subset of online sites')
    if len(target_names) > 18:
        raise ValueError('at most 18 targets may be scheduled')

    # Read the baseline active phase of every online site once.  Only these
    # observed phases decide safety; no deployment is ever modified.
    baseline = {}
    for name in online_names:
        phase = _active_phase(sites[name])
        if not _is_real_int(phase) or not -1 <= phase <= MAX_TARGET_PHASE:
            raise ValueError('site %r reported an invalid active phase' % name)
        baseline[name] = phase

    # Per tenant: the online phase-qualified replicas and the slack that lets
    # members of a batch stay outside the serving set.
    constraints = []
    for tenant, (replicas, floor, min_phase) in parsed_tenants.items():
        eligible = tuple(name for name in replicas
                         if name in online_set and baseline[name] >= min_phase)
        slack = len(eligible) - floor
        if slack < 0:
            return None
        if eligible:
            constraints.append((eligible, slack))

    if not target_names:
        return ()

    # Fixed index ordering keeps every derived structure input-independent.
    target_names.sort()
    index = {name: bit for bit, name in enumerate(target_names)}
    size = len(target_names)
    total = 1 << size
    target_bit = {name: 1 << index[name] for name in target_names}

    # safe[mask] says the batch represented by mask may pause together.
    safe = bytearray(b'\x01') * total
    for eligible, slack in constraints:
        tenant_mask = 0
        for name in eligible:
            bit = target_bit.get(name)
            if bit is not None:
                tenant_mask |= bit
        if tenant_mask == 0 or slack >= size:
            continue
        for mask in range(1, total):
            if safe[mask] and (mask & tenant_mask).bit_count() > slack:
                safe[mask] = 0
    if capacity < size:
        for mask in range(1, total):
            if safe[mask] and mask.bit_count() > capacity:
                safe[mask] = 0

    # Memoized set-partition DP over masks: INF marks an unsolvable remainder.
    infinity = size + 1
    memo = array('H', [infinity]) * total
    memo[0] = 0

    if safe[total - 1]:
        # A single batch covering every target is both feasible and optimal.
        return (tuple(target_names),)

    def waves_for(mask):
        cached = memo[mask]
        if cached != infinity:
            return cached
        anchor = mask & -mask
        # Every partition has a wave containing the anchor target; only those
        # waves need enumeration, which keeps the search branchless-duplicate
        # free and deterministic.  Submasks are visited largest first.
        rest = mask ^ anchor
        lower = (mask.bit_count() + capacity - 1) // capacity
        best = infinity
        sub = rest
        while True:
            wave = sub | anchor
            if safe[wave]:
                tail = waves_for(mask ^ wave)
                if tail < infinity:
                    candidate = tail + 1
                    if candidate < best:
                        best = candidate
                        # No partition can use fewer than ceil(size/cap) waves.
                        if best <= lower:
                            break
            if sub == 0:
                break
            sub = (sub - 1) & rest
        memo[mask] = best
        return best

    total_waves = waves_for(total - 1)
    if total_waves >= infinity:
        return None

    waves = []
    remaining = total - 1
    while remaining:
        anchor = remaining & -remaining
        rest = remaining ^ anchor
        sub = rest
        chosen = None
        while True:
            wave = sub | anchor
            # Submasks descend, so the first admissible wave is the largest
            # canonical choice that still attains the optimal wave count.
            if safe[wave] and memo[remaining ^ wave] + 1 == memo[remaining]:
                chosen = wave
                break
            if sub == 0:
                break
            sub = (sub - 1) & rest
        waves.append(tuple(target_names[bit]
                           for bit in range(size) if chosen & (1 << bit)))
        remaining ^= chosen
    return tuple(waves)


def apply_wave(sites, tenants, online, wave, capacity, phase):
    """Recheck and install one planned batch at target *phase*.

    Every refusal is decided before the first activation, so a rejected call
    leaves every active image and every prepared update exactly as found.
    """
    if not _is_real_int(phase) or not 0 <= phase <= MAX_TARGET_PHASE:
        raise ValueError('phase must be an integer in 0..63')
    known, parsed_tenants = _validate_sites_tenants(sites, tenants, capacity)
    wave_names = _unique_names(wave, 'wave')
    online_names = _unique_names(online, 'online')
    wave_set = set(wave_names)
    online_set = set(online_names)
    for name in wave_set | online_set:
        if name not in known:
            raise ValueError('unknown site %r' % name)
    if len(wave_names) > capacity:
        raise ValueError('the wave exceeds the batch capacity')

    deployments = {}

    def deployment_for(name):
        deployment = deployments.get(name)
        if deployment is None:
            deployment = Deployment(sites[name])
            deployments[name] = deployment
        return deployment

    def current_phase(name):
        active_phase, pages = deployment_for(name).active()
        close = getattr(pages, 'close', None)
        if close is not None:
            close()
        return active_phase

    # Recheck tenant headroom against this call's online set and the phases
    # currently active on site, with the whole batch removed from service.
    blocked = []
    for tenant, (replicas, floor, min_phase) in parsed_tenants.items():
        serving = 0
        for name in replicas:
            if name in online_set and name not in wave_set:
                if current_phase(name) >= min_phase:
                    serving += 1
        if serving < floor:
            blocked.append(tenant)
    if blocked:
        return 'blocked', tuple(sorted(blocked))

    offline = sorted(name for name in wave_names if name not in online_set)
    if offline:
        return 'offline', tuple(offline)

    not_prepared = []
    for name in wave_names:
        deployment = deployment_for(name)
        active_phase, pages = deployment.active()
        close = getattr(pages, 'close', None)
        if close is not None:
            close()
        if active_phase == phase:
            continue
        if deployment.prepared_phase() != phase:
            not_prepared.append(name)
    if not_prepared:
        return 'not_prepared', tuple(sorted(not_prepared))

    for name in wave_names:
        result = deployment_for(name).activate(phase)
        if result != INSTALLED:
            # All sites were verified ready above; losing that state is a
            # storage failure, not an ordinary wave refusal.
            raise RuntimeError('activation of site %r returned %r' % (name, result))
    return 'installed', tuple(sorted(wave_names))
