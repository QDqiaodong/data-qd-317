# Persistent phase rendezvous

Rendezvous.arrive records readiness for a member of a fixed cohort. The final distinct arrival advances the open phase atomically in SQLite. Repeated arrivals cannot count twice. Calls for earlier phases receive the released result and attempts on future phases fail. Rendezvous.state returns the open phase and its current arrivals. Calls return immediately; clients decide how to await release. The baseline retains arrival history and has fixed membership.

## Retained history and reclamation

`Rendezvous.retaining(path, members, consumers)` explicitly takes over an existing results database (`results=True`) and binds a fixed roster of 1..16 consumers. Reopen later with the same path, seats and consumer list (in any order) to keep going. Ordinary databases and those opened through `Rendezvous.routed` keep their original contract.

Each `(consumer, member, phase)` may hold one persistent claim, so the deployment and audit sides can each resume mid-result across processes and days. `claim_replay` returns `claimed` for a still-claimable published result, `not_published` before publication, and `retired` once the phase is below the retirement line (a claim that already exists is replayed as `claimed` without resetting it). `next_replay` returns `(seq, data)` for the claim's next unacknowledged block without advancing it; `ack_replay` advances that consumer's own offset (re-acking older blocks is idempotent, skipping ahead raises `ValueError`), and `next_replay` returns `done` when the result is exhausted or empty. Unclaimed calls return `no_claim`; unknown consumers, seats, phases and block indices raise `ValueError`.

`reclaim(before, on_progress=None)` retires every published phase below `before` (an integer in 0..64 no greater than the open phase) and physically frees the space. After the line is durable, direct `read` and fresh claims return `retired`; a direct iterator that has not yet finished raises `HistoryRetired` on its next block, while claimed consumers continue from their offsets. Chunk bytes needed by a surviving claim (or by several, once) are kept; fully acknowledged prefixes are dropped. The retired marker advances only forward, so a repeated or smaller request resumes whatever a killed reclaim left behind. `reclaim` returns `reclaimed`, and the database uses FULL auto-vacuum so deletes actually shrink the file rather than merely marking space reusable.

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
