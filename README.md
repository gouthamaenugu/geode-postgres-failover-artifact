# External-cache recovery at a PostgreSQL failover cut

The artifact contains synthetic PostgreSQL 18.7 and Apache Geode 2.0.3 observations, the implementation, and independent offline replay programs. The historical operating trial includes 48 physical failovers. Each arm retains its assigned foreground offers, SQL oracle, batch outcomes, proof or page evidence, companion observations, and sampled resource counters.

## Write reopening across three placements

The [v1.2.0 release](https://github.com/gouthamaenugu/geode-postgres-failover-artifact/releases/tag/v1.2.0) adds 54 matched promotions on three fresh cloud placements. It compares adaptive recovery with SQL at the same four-second delay and SQL that reopens writes at the earliest eligible time. Each block uses one target transaction updating 16 hot keys.

Download the attached `reopening-replication-review.tar.gz` and verify its SHA-256 digest against `reopening-replication-public-audit.json`. Extract the archive and run `python3 -B replay.py --out ../reopening-results` **from its extracted directory**. It contains all observations, both scorers and the plot generator for the new comparison. The earlier [v1.1.0 archives](https://github.com/gouthamaenugu/geode-postgres-failover-artifact/releases/tag/v1.1.0) and their root-level replay commands are described below.

## Replay the earlier failover studies

Use CPython 3.11.15 for the v1.1.0 replay. The frozen scorers compare their numerical output with exact stored reference values. The repository-local check uses the standard library. The distributed scorers also import the study's pinned Psycopg dependency. Install Matplotlib to regenerate the operating figures.

```sh
python3.11 -m venv .venv
.venv/bin/python -c 'import sys; assert sys.version_info[:3] == (3, 11, 15)'
.venv/bin/pip install -r requirements.txt matplotlib
.venv/bin/python replay.py --list
.venv/bin/python replay.py revision
.venv/bin/python replay.py operating --assets release-assets --figures build/figures
.venv/bin/python replay.py all --assets release-assets
```

Run `replay.py revision primary operating adaptive controlled-service --figures build/figures` to produce the storage, steady-state fill, historical operating-trial, three-host campaign, and end-to-end WAL size figures from their observations.

Put the files from the matching GitHub Release in `release-assets/`. Alternatively, pass `--fetch --tag TAG` to download the selected archives. The CLI verifies each SHA-256 before extracting it to a temporary directory and running its verifier. Use `--check-only` for archive file checksums alone. The three `adaptive-three-host-review.tar.gz.partNNN` files together contain the original 227,767,406-byte headline archive. Place all three pieces in the same `--assets` directory or use `--fetch`. The CLI checks each piece and the concatenated original SHA-256 before replay. A local copy of the original complete archive also works directly. Experiment names, filenames, exact verifier arguments, byte counts, piece order and checksums are recorded in `assets.json`.

## Measurements and input records

| Name | Evidence and replay scope |
| --- | --- |
| revision | Synthetic WAL segments for five scan lengths, counter traces for 36 storage runs, five controlled-span promotions, eight capped decoder runs under different eviction patterns, rolling receipt-floor and external-value witness, and a remote Geode gateway smoke. A separate SQL storage diagnostic contains six physical promotions and 36 cells. Its 9,216 scheduled queries have saved latency observations, and its measured generator has an archived SHA-256. The controlled-span preflight records four Linux residency treatments and their original frozen sources. The later two-disk addendum and its separate source digests are also retained. It has zero serving episodes. Sixteen shortened-fence trials across four release budgets retain 32,000 scheduled SQL and cache responses. A replayed dirty-buffer witness compares the PostgreSQL buffer LSN, underlying heap-file LSN and SQL value before and after promotion. A cross-block update witness records the guarded-page decision and SQL oracle digest for the original key, its replacement, and a stable control. The two-store smoke exercises owner replies, stale fill and delivery-time epoch checks across a real SSH connection. The local routing probes are development measurements. |
| adaptive | Ten matched three-host blocks with four policies in each of three demand/residency regimes. The two incomplete application measurements retain original recovered WAL and the corresponding failure records. |
| adaptive-971 | One additional four-policy cold-high block, reported separately from the 120 primary assignments. |
| write-window-sql4 | Two later SQL-only promotions use the original evaluation seeds and a four-second reopening delay. Replay checks their two-row schedule and recomputes the same-seed comparison against the separately verified write-window archive. Supply both assets or use `--fetch`. |
| write-window | Four local rehearsal runs and 16 three-host prospective runs reopen target writes during service. Their separate frozen and post-collection verifiers replay cache resolution, database transaction snapshots, commit observations and per-offer deadline outcomes under each assigned reopening policy. |
| controlled-service | Forty bandwidth-limited three-host serving episodes at five intended WAL sizes, plus their separate one-arm rehearsal. Two additional ten-assignment studies share a 16 MiB target and vary measured WAL residency. Eight further partially resident episodes place WAL and heap on two independently capped guest-visible devices. Each observed span is retained. All 40 primary cases exceeded the intended size by more than 1 MiB. The figure uses their observed sizes. The shared 500-IOPS three-host service cohort was deferred. The local SQL/storage diagnostic contains separate IOPS observations. Each cohort preserves its frozen measurement code, its later replay amendment, and its assignment roster. |
| intermediate | Twelve SQL tuning runs and 36 held-out one-guest runs at 500 or 1,000 offered lookups/s. The evaluation compares tuned SQL, admission and always-building WAL with the common scanner cap. The archive preserves the executed source freeze and separate post-collection verifier. |
| operating | Four matched blocks spanning hot and nonresident WAL, each at high demand, plus nonresident WAL at low demand. Raw offer traces support deadline curves and paired effects. Native-side and device counters support I/O timing. Archived decoder records support chain replay. |
| distributed and sensitivity | The earlier six-block allocation and its two-cap replication, with per-episode read and CPU counters, SQL oracles, placement summaries and frozen scorers. |
| receipt-age | Nine receipt-age episodes, retained old-timeline WAL bytes, summaries, native outputs and scores under three retention policies. |
| history | Sibling promotions and exact oracles exercise origin and instance binding. |
| early-trials and pilots | Local witnesses, matched SQL controls, projected logical replication, staged summaries, guarded pages and selected pressure trials. Each archive documents the observations retained. |

The primary asset contains 16 pgbench read/write arms, a capture-order witness, and writer-fencing cases. The fence asset contains eight timed promotions with a live writer and a separate lock-loss case. The adaptive asset contains all 120 assignments in the ten-block three-host policy comparison. It retains 118 measured episodes and two failed application measurements, both in block 951 under the always-WAL policy (cold high and cold low). Sixty original WAL segments support native rereads across that block’s three regimes. The resident, cold-high and cold-low samples reproduce 93,415, 93,443 and 93,685 records, respectively. The main replay also recomputes whole-winner costs, cumulative service at five post-crash times and worst-case deadline bounds for the two missing controls. Block 971 has its own schedule and analysis. A failed assignment remains in the schedule and missing paired observations are excluded from that contrast. Its primary verifier and a separate standard-library checker both reconstruct measured endpoints. The independent checker cross-checks foreground and companion answers, first lookup routes, and host-specific CPU counters before recomputing paired signs, bootstrap intervals and leave-one-block-out means. `scripts/generate_trace_revision.py` checks the archived SQL oracle for each completed lookup and derives figures and per-block diagnostics from the released operating traces. It accepts the extracted `operating-challenge-review/run/` directory and an output directory. Each measured point reflects the explicitly documented evidence scope.

To repeat native decoding of the new raw sample, build the pinned PostgreSQL installation with `bootstrap.sh`. The helper below compiles the same frontend reader using the PostgreSQL build objects and returns the executable path. The storage audit compares five decoder-output hashes against the independently recorded storage runs. For the adaptive archives, the optional reader verifies the full native record and block reference stream of every included segment set against its recorded capture.

```sh
bash bootstrap.sh
reader=$(PYTHONPATH=src .venv/bin/python -c 'from study import PG_BIN; from scale_wal import build_reader; print(build_reader(PG_BIN))')
.venv/bin/python scripts/audit_tail_topology.py data/tail-span --reader "$reader"
.venv/bin/python replay.py adaptive --reader "$reader"
```

The directory `data/tail-span/raw-sample/` contains only named original WAL segments from the synthetic marker fixture and its boundary metadata. The operating trial’s original segment bytes were not retained in its release. Its recorded decoder traces and the new native sample support different replay checks.

## Provenance

`SHA256SUMS` covers the repository files used for replay. `assets.json` covers GitHub release payloads. `PROVENANCE.json` identifies public variants of historical archives and preserves their prior archive and changed-member hashes. The three historical pair-of-VM packages replace private endpoint addresses with documentation addresses in both recorded metadata and source defaults. Affected content hashes and file manifests have been recomputed. Numerical outcomes and orderings remain available to the original offline scorers. The placement observations preserve pseudonymous host distinctions. Independent provider placement attestation requires the provider's original records. Separate measured resource groups retain their original boundaries.

The data, traces and source in this release are intended for research reproducibility. The publication manuscript and supplemental PDF are distributed separately.
