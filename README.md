# Lean CDC

Check a materialized inventory at **every committed delivery**, including retries after a change data capture client reconnects.

[中文](README.zh-CN.md) · [LeanFactory](https://github.com/shencebebetterme/LeanFactory/blob/main/PROJECTS.md#lean-cdc) · [Proofs](CDC.lean) · [Capture](scripts/capture.py)

> A sink reports commit 2. A reader sees 50 units for each tenant even though the source has 30 and 70. The row count, total inventory and final table all pass.

This is a local PostgreSQL 16.16 experiment with a deliberately faulty consumer. The database runs unmodified. The same logical publication drives four separate materialized databases. A second SQL connection reads the full table, checkpoint and trigger count after each sink commit.

## Reproduce the failure offline

Use [Lean 4.35.0](lean-toolchain), Lake and Python 3.10+ from this directory. Offline replay uses only their standard libraries.

```sh
lake build
python3 -S scripts/verify.py examples/good.json
python3 -S scripts/compare.py examples/good.json examples/alternate.json

# Each of these exits 1 and prints a verified rejection.
python3 -S scripts/verify.py examples/bad.json
python3 -S scripts/compare.py examples/good.json examples/bad.json
```

The [counterexample](examples/bad.json) has `badCuts = [3]`, `badWrites = [3,4]` and `finalMatches = true`. The third delivery exposes obsolete values for both tenants. Delivery four restores the rows while performing another three unnecessary writes. The report distinguishes a stale table from a duplicate that rewrites the right values.

| Delivery | Incoming commit | Checkpoint | Expected SKU 7, tenants 1 and 2 | Faulty sink | Triggered writes, guarded / faulty |
|---|---|---|---|---|---|
| 1 | 1 | 1 | 50, 50 | 50, 50 | 3 / 3 |
| 2 | 2 | 2 | 30, 70 | 30, 70 | 3 / 3 |
| 3, after reconnect | 1 | 2 | 30, 70 | **50, 50** | 0 / **3** |
| 4 | 2 | 2 | 30, 70 | 30, 70 | 0 / **3** |
| 5 | 3 | 3 | 30, 65 | 30, 65 | 6 / 6 |

At delivery three both tables contain three rows totaling 105 units, including five units of SKU 11. A cache refresh or a fulfillment service reading at that boundary could see the wrong tenant's stock. A final checksum alone misses the error.

| Recording | Source commit ranks delivered | What changes |
|---|---|---|
| [Baseline](examples/baseline.json) | 1, 2, 3 | One acknowledged session |
| [Guarded](examples/good.json) | 1, 2, 1, 2, 3 | Disconnect after two commits before acknowledging either |
| [Different restart](examples/alternate.json) | 1, 2, 3, 2, 3 | Acknowledge commit 1, then replay both later commits |
| [Fault](examples/bad.json) | 1, 2, 1, 2, 3 | Same as guarded with the duplicate check disabled |

## What is checked

[CDC.lean](CDC.lean) models an ordered stream of nonempty transactions on a table keyed by `(tenant, sku)`. Its sink stores `(tenant × 65536 + sku, units)`. Input rows are sorted by primary key. Each update and delete carries a full before-image.

For any trace accepted by `CDC.check`, `CDC.sound` proves `CDC.Valid`. The converse is `CDC.complete`. The proofs cover arbitrary finite traces in the model.

- **Source history.** Every change has the recorded prior value or inserts a fresh key. Each committed SQL snapshot is a permutation of the replayed rows in canonical key order. `CDC.Applied.split` preserves key uniqueness even at intermediate steps within a transaction. Commit 3 moves a key across tenants, deletes and reinserts another key with a different value, and creates a new row.
- **Delivery.** Sessions begin at the previous acknowledged rank and deliver contiguous ranks. Acknowledgements stay within delivered history and eventually reach the last commit. The sink cannot jump over an unseen transaction.
- **Every prefix.** For any prefix, take the greatest commit rank delivered so far, with zero denoting the snapshot. `CDC.Valid.prefix` identifies the observed checkpoint and full table with that exact source cut. `identify` recovers membership including the original tenant, SKU and units. `unique_keys` rules out duplicate materialized IDs.
- **Retry effects.** `duplicate` proves a redelivery leaves the observed cut unchanged with zero triggered writes. A fresh delivery costs one checkpoint update, one write per change, and one extra delete per key move. `once` proves the subsequence of commits that caused writes is exactly `[1, …, n]` in order. This counts physical effects on the two instrumented tables.
- **Comparing runs.** `compare` proves any two valid runs of the same snapshot and publication agree whenever their prefixes cover the same rank. In the faulty run the checker proves rejection separately from a cut mismatch and from the list of write-bearing commits.

### Certificate workflow

```sh
python3 -S scripts/verify.py examples/good.json --write accepted.lean
python3 -S scripts/verify.py examples/good.json --verify accepted.lean
python3 -S scripts/compare.py examples/baseline.json examples/alternate.json --write aligned.lean
./scripts/check.sh
```

Exit 0 means Lean verified acceptance. Exit 1 means Lean verified a counterexample. Exit 2 signals malformed input, a different certificate or a tooling error. Use new paths for `--write`. The verifier binds the exact input bytes with SHA-256, regenerates typed declarations, byte-compares supplied proofs and runs only regenerated code. The kernel reduces the checker and the diagnostics using `decide +kernel`. The [audit](tests/Audit.lean) inspects theorem dependencies, and the test script also runs `leanchecker`.

## Recapture on PostgreSQL

Tested as an unprivileged Linux x86-64 user with CPython 3.13. The local build needs a C compiler, GNU Make, curl, tar, bzip2 and sha256sum. The [build script](scripts/build-postgres.sh) verifies the [PostgreSQL 16.16 source archive](https://ftp.postgresql.org/pub/source/v16.16/) against a pinned SHA-256 and installs under `.venv/pg`. Setup downloads dependencies. Capture requires no network service, existing database or credentials.

```sh
python3.13 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
./scripts/build-postgres.sh
.venv/bin/python scripts/capture.py .venv/recaptured
diff -ru examples .venv/recaptured
./scripts/check.sh --live
```

Use an empty output directory. Every capture creates a temporary cluster with TCP disabled and a private Unix socket, isolates client configuration, and shuts down the server before removing its data. The source is quiescent during slot creation and initial snapshot acquisition. A transaction that deletes all inventory rolls back. The capture checks the SQL transaction IDs against the committed stream.

The [decoder](scripts/pgoutput.py) reads actual [pgoutput v1 messages](https://www.postgresql.org/docs/16/protocol-logicalrep-message-formats.html) from [binary slot functions](https://www.postgresql.org/docs/16/functions-admin.html#FUNCTIONS-REPLICATION) with `REPLICA IDENTITY FULL`. Each session peeks, applies and observes commits. An acknowledgement consumes the same batch. A disconnect without an acknowledgement leaves the slot available for redelivery. The collector checks transaction identity, contents and order on each read. It records commit end LSNs as ordinal ranks, omitting machine-dependent addresses, XIDs and timestamps. The scenario exercises a [client's responsibility to handle repeated changes](https://www.postgresql.org/docs/16/logicaldecoding-explanation.html) through a controlled reconnect.

Inside one sink transaction the consumer locks the checkpoint, returns immediately if `end_lsn <= frontier`, applies deletes and upserts, and advances the checkpoint using `greatest`. The fault removes only that early return. PostgreSQL row triggers independently count changes to both materialized rows and the checkpoint. The observer uses a separate repeatable-read snapshot. No returned row or trigger count is edited.

### Try another workload

Copy [scripts/workload.json](scripts/workload.json). The initial rows are `[tenant, sku, units]`. Each nested transaction runs its operations in order. Use `["add", tenant, sku, delta]`, `["move", tenant, sku, newTenant, newSku]`, `["drop", tenant, sku]` and `["put", tenant, sku, units]`. A put inserts a fresh key. Use 3–12 commits and choose a restart after at least two commits and before the last.

```sh
.venv/bin/python scripts/capture.py .venv/trial --workload scripts/workload.json --restart-after 2
python3 -S scripts/verify.py .venv/trial/good.json
```

For a different consumer, emit the same [recording format](examples/good.json). Include the initial source and bootstrap cut, each commit's ordered old/new images and independently read source, then each session's starting and confirmed slot ranks and observed deliveries. A missing image is JSON `null`. Each sink observation includes the incoming rank, the committed cursor and ordered rows, and the delta in trigger count. All ranks refer to the same publication.

The [JSON adapter](scripts/model.py) accepts at most 16 rows per table, 12 commits, 48 changes, 12 sessions and 24 deliveries. Tenant IDs are nonnegative signed 32-bit integers, SKU occupies 16 bits and units are nonnegative signed 64-bit integers. The proof model uses natural numbers.

## Scope

This verifies supplied observations from one ordered publication with a single writer at each end. The SQL and WAL adapters, initial snapshot alignment, completeness of the capture, ranking and trigger instrumentation are trusted. A client reconnect is exercised. Server crashes, concurrent snapshot handoff, DDL, partial row images, arbitrary batching, multiple partitions and external side effects are outside this contract. The fault is in the example consumer and implies no defect in PostgreSQL.

[Apache-2.0](LICENSE)
