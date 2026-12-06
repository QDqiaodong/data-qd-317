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
