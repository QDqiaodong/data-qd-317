# Persistent phase rendezvous

Rendezvous.arrive records readiness for a member of a fixed cohort. The final distinct arrival advances the open phase atomically in SQLite. Repeated arrivals cannot count twice. Calls for earlier phases receive the released result and attempts on future phases fail. Rendezvous.state returns the open phase and its current arrivals. Calls return immediately; clients decide how to await release. The baseline retains arrival history and has fixed membership.

## Retained history and reclamation

`Rendezvous.retaining(path, members, consumers)` explicitly takes over an existing results database (`results=True`) and binds a fixed roster of 1..16 consumers. Reopen later with the same path, seats and consumer list (in any order) to keep going. Ordinary databases and those opened through `Rendezvous.routed` keep their original contract.

Each `(consumer, member, phase)` may hold one persistent claim, so the deployment and audit sides can each resume mid-result across processes and days. `claim_replay` returns `claimed` for a still-claimable published result, `not_published` before publication, and `retired` once the phase is below the retirement line (a claim that already exists is replayed as `claimed` without resetting it). `next_replay` returns `(seq, data)` for the claim's next unacknowledged block without advancing it; `ack_replay` advances that consumer's own offset (re-acking older blocks is idempotent, skipping ahead raises `ValueError`), and `next_replay` returns `done` when the result is exhausted or empty. Unclaimed calls return `no_claim`; unknown consumers, seats, phases and block indices raise `ValueError`.

`reclaim(before, on_progress=None)` retires every published phase below `before` (an integer in 0..64 no greater than the open phase) and physically frees the space. After the line is durable, direct `read` and fresh claims return `retired`; a direct iterator that has not yet finished raises `HistoryRetired` on its next block, while claimed consumers continue from their offsets. Chunk bytes needed by a surviving claim (or by several, once) are kept; fully acknowledged prefixes are dropped. The retired marker advances only forward, so a repeated or smaller request resumes whatever a killed reclaim left behind. `reclaim` returns `reclaimed`, and the database uses FULL auto-vacuum so deletes actually shrink the file rather than merely marking space reusable.

## Three-volume resilient mode

`Rendezvous.resilient(control, members, volumes)` opens a fault-tolerant results store whose coordinator metadata lives in a SQLite database at *control* (inside its own dedicated directory) while result bodies are spread across three dedicated, mutually non-containing payload directories given in a fixed order. On first creation all three volumes must be empty; afterwards the same control database, the same seats and the same ordered volume paths reopen the store even when one or more volume directories are missing. Seat names are at most 128 UTF-8 bytes. Only the Python standard library is used, and every file (including temporary files) stays inside the control directory or one of the three volume directories.

Each block is erasure-coded into two data shards plus an XOR parity shard, one shard per volume: any two volumes reassemble the original block, so the loss of any single volume keeps every published result readable along its original block boundaries and order, including a `read` stream that was already in flight. While fewer than three volumes are available, newly confirmed results are mirrored verbatim onto the two survivors so they still read back in full if a second volume then disappears; only the older history is bound to single-failure tolerance.

The `results=True` generation, phase, seat and chunk limits apply unchanged. A volume failure means its directory has vanished from the path (it may be gone permanently). With fewer than two volumes available, an otherwise eligible but not yet committed `finish` returns `unavailable` — even when the failure happens halfway through the input, which is still drained to the end because the iterator is not replayable. Stale generations still return `stale` first and retries of an already committed result still return `committed`; rejected submissions never count as completion and the same generation can submit again. Reads of an unfinished phase keep returning `not_published`, and a block the surviving volumes cannot reassemble raises `ResultUnavailable` (the read can simply be reopened after recovery).

After operations create an empty directory at the lost volume's original path, call `repair(volume, on_progress=None)`. Reads and commits continue throughout the repair (the deployment repairs one volume at a time while the other two keep serving), a paused progress callback lets other processes commit and read, and a repair process that is killed can be retried on the same target from a freshly reopened handle. The progress callback runs only after at least 1 MiB has actually been written to the target while more content remains, and may be omitted when the target needs under 2 MiB. `repair` returns `repaired`, including when retried on an already recovered volume; a target that is not one of the configured volume paths raises `ValueError`. Once repaired, every committed result — including submissions made during the repair — again tolerates the loss of any single volume.

When all three volumes are healthy and no operation is in flight, storage stays within measured budgets over the total published payload `L`: each volume directory holds at most `0.75·L + 1 MiB`, the four directories together at most `2·L + 4 MiB`, and the control directory at most 2 MiB (sums of regular-file `st_size`).

## Coordinator patch synthesis

A deployment site normally receives only a phase's synthesized update from the
coordinator and may then be disconnected from it. `Rendezvous.patches(phase)`
(on an ordinary `results=True` database) synthesizes that update from every
seat's already published result, leaving arrival, submission and raw block
reads on their original contract. Each seat's first block is a canonical ASCII
decimal baseline phase `base` (`-1 <= base < phase`, `-1` for the seed); later
blocks each hold a 4-byte big-endian unsigned page number (starting at 0, below
8192, possibly out of order within a seat), the 32-byte SHA-256 of the old page
and the 64 KiB new page. The usual seat, phase and submission limits apply.

`patches` returns `not_published` before publication and `invalid_patch` for a
published phase with a missing or malformed first block, an illegal page number
or a malformed record. A differing baseline, or the same page supplied with a
different old hash or new bytes, is `conflict`. Otherwise it returns
`(base, pages)` where `pages` streams `(page, old_digest, new_bytes)` tuples in
ascending page number with cross-seat duplicates removed (empty updates are
allowed). The whole phase's format and conflicts are settled before the stream
is handed out.

## Deployment-side installation

`Deployment(directory, seed=None)` maintains a self-contained site mirror. The
first use requires an empty directory and an independent seed of 1..8192
consecutive 64 KiB pages (bytes, an iterable of pages or a file path); later
processes reopen it from the directory alone. `active()` returns `(phase, pages)`
with the image fixed at call time, streaming raw page bytes by ascending page
number; even if the caller pauses while another process activates a newer phase,
draining the original stream still delivers exactly the original image.

`stage(phase, base, pages)` consumes one `(page, old_digest, new_bytes)` stream
for a target phase 0..63 with `-1 <= base < phase`. The request must start from
the active phase (`wrong_base` otherwise); a page preimage that does not match
the local bytes (including pages rewritten by the baseline phase) is
`preimage_mismatch`. Malformed parameters or records (including out-of-range,
duplicate or out-of-order pages) raise `ValueError`, and upstream exceptions
propagate. Any failure leaves the active image unchanged and the request
unactivatable. Success returns `prepared` after durably saving the update without
switching the active image; only one phase may be pending. Retrying the same
`(phase, base)` returns `prepared`, an already-effective phase returns
`installed`, and any other request meeting a pending phase returns `busy`
without consuming its input.

`activate(phase, *, on_ready=None)` returns `not_prepared` without matching
prepared data and `installed` on success or when retried against the current
active phase. On the first activation the optional callback runs after the data
is durably prepared and while the old image is still active; another process may
open and read the old image during it. Killing the activator or raising from the
callback still lets a reopen produce the complete old image and re-activate from
the prepared data. A crash during the switch leaves either the complete old or
the complete new image visible; if still old, preparation can resume. Writes
serialize while reads run in parallel.

The directory holds every persistent, temporary and orphaned file and its
regular-file `st_size` sum stays within `N + 2D + 2 MiB`, where `N` is the seed
and `D` the total content length of activated and prepared/pending valid updates
(counting a page once per phase) — including while a callback is paused and
after reopening. Patch synthesis, `stage`, `activate` and `active` (with stream
consumption) each stay within a 16 MiB process peak-RSS increase.

## Run locally

Python 3.9+ and the standard library. The demo creates a temporary cohort, then uses a separate Python process as the final participant.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output

```text
duplicate=waiting future_phase=rejected child=released next_phase=1
```
