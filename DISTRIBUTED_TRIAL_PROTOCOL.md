# Two-host Linux promotion under a shared winner resource budget

The experimental unit is a fresh asynchronous PostgreSQL 18.7 physical primary and
standby. The primary and winner run on separate Linux VMs. Record machine
identity hashes, source and receiver network addresses, asynchronous replication
state, SIGKILL and old postmaster death, timeline history, replay LSN and the
independent SQL projection. A writer must disconnect at the fault. Freeze
edits to the target relation after the common deterministic prefix and tail.
Promote the physical survivor. Geode 2.0.3 runs a locator, two redundant data
members and gateway on the winner VM. This comparison covers a source process
crash across VMs. It does not power off the VM or distribute Geode's members.

Use the existing 1,048,576-row cold heap, 12,288 bracketed resident keys,
natural closed summaries, exact old-timeline WAL reader, and a proof built in
a separate background process. Both arms use demand SQL from promotion, local
answer memoization, 12 ms batch hold, at most 64 offers per batch and the same
key stream. The hybrid routes eligible first keys through the live Geode owners
after acknowledged publication. Retain receipts, decoded attempts, owner
decisions, SQL batches, answers and replayable offer clocks. Report sparse or
failed publication as observed. Do not withhold rows/episodes because an effect
is adverse.

The foreground offers 5,000 single-key reads per second for eight seconds from
the winner controller's start of the remote crash request, with a 75 ms
deadline from each scheduled arrival. Include crash command latency, promotion,
and post-promotion conditioning on this clock. The independent companion
offers four deterministic FIFO streams of 128 requests/s for each of four
clients from second 2 inclusive through second 7 exclusive, 2,560 offers in
all. Each SQL request reads 16 keys from the separate 262,144-row table. Check
count, sum of keys and total inline payload bytes for every reply. Execute up
to one request in flight per client. At close, queued work expires and
straddlers count as late. Report throughput as completions returned by close
divided by five seconds. The offered streams are identical within a pair even
when completed prefixes differ.

Run all winner study processes, including driver, WAL reader, Geode and
PostgreSQL, under one systemd cgroup-v2 service with cpu.max 200000/100000.
Set io_method=sync and winner debug_io_direct=data so a cold PostgreSQL
relation read bypasses the OS data cache and can be attributed to its backend.
Evict both target heaps and indexes from shared buffers on promotion and
record residency. Set device io.max read bandwidth before crash and retain it
through all foreground and companion service. Unrestricted writes remain
possible. CPU accounting covers exited subprocesses in cgroup cpu.stat.

Before any holdout, run six seconds of independent direct 8 KiB random reads,
depth 32, on a separate 128 MiB file on the same filesystem under the same CPU
quota. Cap read bytes/s at 15% of measured unrestricted random-read bandwidth,
rounded down to 0.25 MiB/s with a floor of 1 and ceiling of 4 MiB/s. Repeat
fio under that cap. Require uncapped throughput at least twice the cap, capped
throughput within 80–120% of the cap, and positive charged cgroup read bytes.
Retain fio JSON and measurements separately for both runs. One calibration per
experiment applies to every held-out episode. Sample the shared group's actual
read bytes, operations, CPU and I/O-pressure stall time about every 50 ms during
service. For each companion interval require observed group bandwidth between
70% and 130% of cap. Require measured boundaries within 150 ms of the scheduled
window, and record realized rates and per-episode throttling. Require each arm
to complete at least one companion lookup in each lane, zero wrong answers,
and nonzero charged companion physical reads. Require at least 1 MiB of demand
foreground reads per episode, verified cut, zero initial shared buffers on all
four relations, and at least one certified first key per hybrid episode.
Correctness and pressure are distinct from endpoint gains.

Smoke block 920 is excluded. Count blocks 921–926 with demand first in odd
blocks, hybrid first in even blocks. Each arm has a fresh database and a new
epoch. The six paired observations, including all misses, are the reporting
unit. The practical conjunction requires a mean paired companion throughput
gain of at least 5% with improvement in at least five pairs, a mean paired
foreground on-time change of at least −2 percentage points with at least five
pairs within two points, and mean paired foreground backend physical-read
savings of at least 20% with savings in at least five pairs. Report exact
per-arm counts and paired rates, CPU and read pressure even if the conjunction
fails. An unqualified regime or an incomplete schedule cannot pass. Uncounted
rehearsal infrastructure fixes require a dated explanation before counted
execution. Retain failures and forbid effect-triggered replications.

During the excluded November 30 smoke (before any counted run), move the
whole-episode cgroup starting sample from cap installation to immediately
before sending the remote kill command. This removes the randomized
27–81 ms pre-fault dwell from the reported whole-episode CPU and read totals.
The companion-window clocks, workloads, endpoint definitions, qualification
criteria and thresholds are unchanged.
