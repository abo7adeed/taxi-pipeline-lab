# taxi-pipeline-lab

An incremental ELT pipeline over NYC TLC yellow-taxi trips, built to answer one question with a
number instead of a promise: if this pipeline runs twice, does the warehouse change?

It runs on DuckDB and pure Python. Two months of real public data, 5.97 million source rows, load,
quarantine, build two marts and run eight data-quality checks in about 95 seconds on one CPU core.

## Source data

NYC TLC Trip Record Data, yellow taxi, January and February 2024, from
`d37ci6vzurychx.cloudfront.net`, plus the official taxi zone lookup. Public data, no key. The files
are downloaded on first run and cached; `results/manifest.json` records the size and SHA-256 of every
file the run used, so a rerun can be compared against the same inputs.

| | January 2024 | February 2024 |
| --- | --- | --- |
| source rows | 2,964,624 | 3,007,526 |
| duplicate business keys | 31,109 | 31,632 |
| quarantined | 11,505 | 11,769 |
| loaded | 2,922,010 | 2,964,124 |

## How it works

- **Business key and row hash.** A trip is identified by vendor, pickup time, dropoff time and the
  two zone ids. A separate hash covers the whole row. The key says whether this is the same trip; the
  hash says whether the trip's content changed. Using the row hash as the key would turn a corrected
  trip into a second trip, which is the classic late-arriving-data bug.
- **Idempotent load.** `raw_trips` has the business key as its primary key, and the insert skips keys
  that already exist. Running the same month twice inserts nothing. The quarantine table is
  idempotent for the same reason.
- **Revision upsert.** A corrected re-delivery of a month runs with `revision=True`: rows whose key
  exists and whose hash changed are updated in place, everything else is skipped.
- **Marts.** `fct_daily` (one row per day: trips, revenue, average distance, average duration,
  airport trips) and `fct_zone_day` (one row per pickup zone per day, joined to the zone dimension).
- **Quality gate.** Eight SQL checks that each return a number which must be zero: duplicate keys,
  null pickup times, dropoff before pickup, negative distance, fares outside the bounds, orphan pickup
  zones, duplicate dates in the daily mart, negative daily revenue. Plus a quarantine-rate threshold.

## Measured results

| what | result |
| --- | --- |
| source rows, two months | 5,972,150 |
| loaded rows | 5,886,136 |
| duplicate business keys collapsed | 62,741 (1.05% of source) |
| quarantined rows | 23,274 (0.39% of source) |
| rerun: rows inserted | **0** |
| rerun: rows updated | **0** |
| rerun: table checksum | unchanged (`5886134:54172375180677852134382437` before and after) |
| revision of 2024-02: rows updated in place | 475 |
| revision: duplicate keys after the update | **0** |
| revision: checksum changed | yes |
| marts rebuilt a second time | changed nothing (same checksum) |
| daily mart rows | 62 |
| zone-day mart rows | 13,450 |
| data-quality checks | 8 of 8 passed |
| runtime, one CPU core | 93.5 s |

Quarantine reasons, both months: fare out of bounds 21,531, dropoff not after pickup 1,668, distance
out of bounds 75, pickup timestamp outside the plausible window 6. Rows can break more than one rule,
so the reasons overlap with the 23,274 total.

## The uncomfortable numbers

- **1.05% of rows share a business key.** The TLC data really does contain trips that match on vendor,
  second, origin and destination. The pipeline collapses them and reports the count. If those are
  genuinely separate trips, this dedupe loses 62,741 of them; the honest fix is a source-side trip id,
  which this dataset does not have.
- **0.39% of rows are quarantined**, mostly for fares outside the plausible range (the TLC data has
  known negative fares and placeholder amounts). Quarantine is a judgement, not a truth: the rules are
  heuristics and the bounds are in `config.py` for anyone to argue with.
- **One February trip matched a January business key.** The load treated it as unchanged. It is one
  row, but it is the kind of collision that a key made of timestamps and zones will always produce at
  the edges.
- The revision is synthetic. I generated it by correcting money fields on 500 rows of the February
  file, so the update path is tested, but not against a real redelivery from the publisher.

## Limits

- Single-node DuckDB, not Spark. The patterns (business key, idempotent insert, change-aware upsert,
  quality gate) are the same, but the concurrency and partitioning story is not.
- No scheduler and no orchestration. The run is one command; a real deployment needs a trigger, a
  retry policy and a run ledger, and only the last of those exists here (`load_log`).
- Two months, not a history. A backfill of years would need partitioning and a different insert path.
- Late-arriving **deletes** are not handled. If the publisher withdraws a trip, this pipeline keeps it.
- The quality checks are the ones this dataset needs. They are not a general framework.

## Reproduce

```bash
python -m pip install -e .
python -m pipeline_lab.cli --months 2024-01 2024-02   # about 95 s, writes results/run_report.json
python -m pytest -q                                   # 23 tests, all offline
```

The tests use a six-row parquet fixture built in the test itself, so they need no download.

## Layout

```
src/pipeline_lab/
  config.py     source URLs, business key, quarantine bounds
  extract.py    download with cache, manifest with SHA-256
  warehouse.py  schema, idempotent load, change-aware upsert, checksums
  transforms.py daily and zone-day marts, mart checksum
  quality.py    eight SQL checks plus the quarantine-rate gate
  pipeline.py   the run: load, rerun, revision, marts, checks, report
  cli.py        entry point
tests/          23 pytest tests
results/        run_report.json and manifest.json
```

## Licence

MIT. The trip data belongs to the NYC Taxi and Limousine Commission and is published under its own
terms.
