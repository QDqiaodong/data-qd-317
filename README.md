# Persistent phase rendezvous

Rendezvous.arrive records readiness for a member of a fixed cohort. The final distinct arrival advances the open phase atomically in SQLite. Repeated arrivals cannot count twice. Calls for earlier phases receive the released result and attempts on future phases fail. Rendezvous.state returns the open phase and its current arrivals. Calls return immediately; clients decide how to await release. The baseline retains arrival history and has fixed membership.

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
