# Cold WAL, source binding and competing baselines under a shared winner budget

Use a third independently placed primary/winner VM pair of the same type and
disk layout as the preceding Linux cohorts. Set cpu.max to 200000/100000 and
io.max to 11,010,048 B/s, independently verified by direct-random-read fio.
Reuse the existing million-row SQL fixture, unique receipt set, natural async
streaming source fault, exact-cut SQL oracle, private physical standby and
the real Geode locator, two stores and gateway. Each policy gets a fresh
database pair and its own observed C. The deterministic target state, fault
delay seed and request schedule match within a block. The actual WAL LSN
of a naturally streaming database may differ between episodes.

Count exactly four new block seeds, 931 through 934. Three regimes and
four policies in each give 48 episodes. With recently replayed WAL and
high offers compare the earlier trusted WAL hybrid, the strengthened
managed-history hybrid, SQL-first guarded winner-page validation, and 12 ms
demand SQL. With nonresident WAL run both high and spare offers, each with
strengthened WAL, SQL-first guarded page, 12 ms demand SQL and 4 ms demand
SQL. The frozen plan enumerates each position, rotating the four-arm
Williams order in each regime and alternating regime ordering. A separate
six-episode block-930 infrastructure rehearsal is excluded. Retain
failures, late or refused certifications, and zero-certification episodes.
Do not repeat blocks to change their effects.

Hold an actual shared table lock on the winner's target throughout service
in every policy, permitting reads and unrelated writes. The controller
validates the assigned source, staged physical standby and promoted winner
using managed_history for the hardened path. The worker compares the
observed process, filesystem, timeline and relation bindings before returning
complete evidence. The trusted arm uses the earlier direct SQL/filesystem
binding. Both share the same worker process and exact native WAL parser.
The page policy stages an identity observation without constructing a WAL
map, then asynchronously publishes a fenced raw-receipt route on the same
gateway while SQL is already available. Every page first key must pass the
receipt checks and the guarded winning page LSN test, with exact SQL
fallback on refusal. Preserve first certifications, same-batch duplicates
and subsequent memoized replies separately.

High offers are 5,000 foreground reads/s for eight seconds plus four
companion lanes at 128 queries/s each from seconds 2 to 7. Spare offers
are 200 foreground reads/s for eight seconds and four lanes at one query/s
each in the same five seconds. Every foreground deadline is 75 ms and the
answer batch limit is 64. The write acknowledgement, initial conditioning,
and promotion are included on the foreground clock from remote crash request.
Keep all scheduled reads in the denominator. Assess SQL headroom using BOTH
demand policies. A spare-demand episode demonstrates headroom only if ≥95%
of its 20 companion offers finish by close, ≥95% of foreground offers arriving
during [2,7) meet deadline, common-window charged read bandwidth is below
70% of the cap and average CPU is below 1.4 CPUs. Report actual rates, total
foreground deadline attainment and each qualification, including misses.

Condition every cold arm after promotion and before releasing service using
file-scoped fsync/fadvise(DONTNEED) and per-segment mincore observations
on the old timeline [receipt floor,C). Use the same procedure on non-WAL
controls. Keep the achieved residency and actual native read counters as data.
Call a range nonresident if at least 95% of its pages are observed nonresident
after conditioning. Confirm WAL-exposed episodes separately with the exact
native scan pre-read survey, positive charged decoder bytes and measured
joint-window bytes. The primary cold intervention delays service on all cold
arms and is included in the clock. Keep fresh-replay arms unconditioned.

A cold scan can outlast the 8 second foreground interval. Keep the database,
proof worker, native process, resource monitor, CPU quota and I/O cap live
until the worker reports its eventual outcome or the fixed timeout (~120 s
per native attempt, ≤270 s for the worker reply). Foreground returns proceed
independently. Report native completion, proof readiness, publication and
first foreground activation separately. Record resources at foreground finish
and again after drain. Sample native and cgroup counters about every 50 ms,
derive conservative bounds on storage reads during [2,7] and after 8 s.
Record the companion window's SQL throughput and observed read bandwidth,
per-backend physical reads, whole-cgroup CPU and whole-device reads, scan
residency, and native logical and physical bytes. The window and drain
measurements overlap and are not additive.

Replay the native chain and summary evidence, staged/winner bindings,
promoted history, oracle, owner replies, direct SQL fallback, page probes,
and offers. Report four matched differences separately for every comparator,
their arithmetic means and positive counts. For high demand, the practical
criteria for the strengthened WAL arm are mean companion throughput gain
≥5%, mean foreground deadline change ≥−2 percentage points, and mean
foreground backend physical-read saving ≥20%, with ≥3/4 favorable directions
(≥−2 points for the foreground guard). Report the WAL-versus-page and both
SQL comparisons even if a threshold fails. In the spare regime report each
same contrast descriptively because demand can complete every companion offer.
Compare strengthened versus trusted binding using stage and winner-check
times, publication, first-look routes, fallbacks, total CPU and application
results. These four-block estimates describe this allocation.
