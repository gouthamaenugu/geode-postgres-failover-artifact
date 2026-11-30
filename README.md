# External-cache recovery at a PostgreSQL failover cut

The artifact contains synthetic PostgreSQL 18.7 and Apache Geode 2.0.3 observations, the implementation, and independent offline replay programs. The historical operating trial includes 48 physical failovers. Each arm retains its assigned foreground offers, SQL oracle, batch outcomes, proof or page evidence, companion observations, and sampled resource counters.

## Replay

Use Python 3.12 or later. The repository-local check uses the standard library. The distributed scorers also import the study's pinned Psycopg dependency. Install Matplotlib to regenerate the operating figures.

```sh
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt matplotlib
.venv/bin/python replay.py --list
.venv/bin/python replay.py revision
.venv/bin/python replay.py operating --assets release-assets --figures build/figures
.venv/bin/python replay.py all --assets release-assets
```

Put the files from the matching GitHub Release in `release-assets/`. Alternatively, pass `--fetch --tag TAG` to download the selected archives. The CLI verifies each SHA-256 before extracting it to a temporary directory and running its verifier. Use `--check-only` for archive file checksums alone. Experiment names, filenames, exact verifier arguments and byte counts are recorded in `assets.json`.

## Measurements and input records

| Name | Evidence and replay scope |
| --- | --- |
| revision | Synthetic WAL segments for five scan lengths, counter traces for 36 storage runs, rolling receipt-floor and external-value witness, and a remote Geode gateway smoke. The two-store smoke exercises owner replies, stale fill and delivery-time epoch checks across a real SSH connection. The local routing probes are development measurements. |
| operating | Four matched blocks spanning hot and nonresident WAL, each at high demand, plus nonresident WAL at low demand. Raw offer traces support deadline curves and paired effects. Native-side and device counters support I/O timing. Archived decoder records support chain replay. |
| distributed and sensitivity | The earlier six-block allocation and its two-cap replication, with per-episode read and CPU counters, SQL oracles, placement summaries and frozen scorers. |
| receipt-age | Nine receipt-age episodes, retained old-timeline WAL bytes, summaries, native outputs and scores under three retention policies. |
| history | Sibling promotions and exact oracles exercise origin and instance binding. |
| early-trials and pilots | Local witnesses, matched SQL controls, projected logical replication, staged summaries, guarded pages and selected pressure trials. Each archive documents the observations retained. |

The catalog also lists any additional measured campaigns included in this release. `scripts/generate_trace_revision.py` checks the archived SQL oracle for each completed lookup and derives figures and per-block diagnostics from the released operating traces. It accepts the extracted `operating-challenge-review/run/` directory and an output directory. Each measured point reflects the explicitly documented evidence scope.

To repeat native decoding of the new raw sample, build the pinned PostgreSQL installation with `bootstrap.sh`. The helper below compiles the same frontend reader using the PostgreSQL build objects and returns the executable path. The audit compares five decoder-output hashes against the independently recorded storage runs.

```sh
bash bootstrap.sh
reader=$(PYTHONPATH=src .venv/bin/python -c 'from study import PG_BIN; from scale_wal import build_reader; print(build_reader(PG_BIN))')
.venv/bin/python scripts/audit_tail_topology.py data/tail-span --reader "$reader"
```

The directory `data/tail-span/raw-sample/` contains only named original WAL segments from the synthetic marker fixture and its boundary metadata. The operating trial’s original segment bytes were not retained in its release. Its recorded decoder traces and the new native sample support different replay checks.

## Provenance

`SHA256SUMS` covers the repository files used for replay. `assets.json` covers GitHub release payloads. `PROVENANCE.json` identifies public variants of historical archives and preserves their prior archive and changed-member hashes. The managed-history public package also clears archive-level file ownership and timestamps. Its 32 regular files retain their original individual SHA-256 hashes. The three historical pair-of-VM packages replace private endpoint addresses with documentation addresses in both recorded metadata and source defaults. Affected content hashes and file manifests have been recomputed. Numerical outcomes and orderings remain available to the original offline scorers. The placement observations preserve pseudonymous host distinctions. Independent provider placement attestation requires the provider's original records. Separate measured resource groups retain their original boundaries.

The data, traces and source in this release are intended for research reproducibility. The publication manuscript and supplemental PDF are distributed separately.
