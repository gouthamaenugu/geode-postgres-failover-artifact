# Prespecified two-cap sensitivity and physical WAL read measurements

Use one fresh pair of independently placed Linux VMs, with the same CPU quota,
machine types, Geode layout, database/cache fixture and private streaming port as
the first distributed cohort. Preserve its frozen implementation by digest.
The sensitivity experiment is a new allocation, not fresh trace seeds.
Replay blocks 921–926, identical offer schedules, demand/hybrid order, epoch
policy and 40,000 foreground / 2,560 companion offers per episode. Each arm
gets a fresh database pair. For odd blocks run the 3.5 MiB/s pair before
the 10.5 MiB/s pair; reverse this order for even blocks. Compare each cap
within each block. Both limits use cpu.max 200000 100000, with all four Geode
JVMs colocated on the winner. Retain all 24 results. Exclude the block-920
high-cap single-hybrid infrastructure rehearsal. No outcome-triggered retests.

Set io.max rbps to precisely 3,670,016 and 11,010,048 bytes/s under the
same cgroup-v2 service. Before counting, use an independent 128 MiB file,
8 KiB direct random reads, queue depth 32 and six seconds following a
one-second ramp. Check unrestricted throughput exceeds each cap by 25%
and verify each capped fio throughput is within 80–120% of its own setting,
the charged device recorded reads, and configured CPU/I/O limits agree.
Report service-time bandwidth as a fraction of each **own** cap. Report the
fraction and whether it lies in 70–130% in each episode. Separate achieved
workload pressure from fio verification and application results. Lower
achieved throughput at the higher cap is an observation, never an exclusion.

Independently evaluate the original practical thresholds at each cap.
Require mean paired companion throughput gain ≥5% and positive in 5/6,
mean foreground attainment change ≥−2 points and within two points in 5/6,
and mean paired foreground physical-read savings ≥20% with savings in 5/6.
Report each effect separately, qualification checks, all failures, deadline
attainment among all offers, foreground and companion physical reads, whole
device reads, and CPU. Report whether the switch of cap changes the direction
or qualification of this conjunction. This is a six-block two-level sensitivity
on one allocation, without an inference of independent machine replication.

The added native instrumentation leaves the old reader's SQL, WAL decoder,
framing checks and page callback intact. Before the first XLogFindNextRecord
call, use mincore on the retained files' mapped [floor,end) byte range
without touching their data. This counts OS pages overlapping the interval.
Record missing pages separately. Immediately after the survey sample
CLOCK_MONOTONIC, /proc/self/io read_bytes, and the winner device's read-sector
counter; resample at XLogReaderFree, after the final record. A failing attempt
that exits instead is sampled in atexit where possible. The process counter
measures storage I/O charged to this native scan, including kernel readahead.
It cannot identify reads issued earlier by replay or served from the OS cache.
The logical byte count comes independently from the unchanged WAL page callback,
including repeated and predecessor reads outside the surveyed range. Neither
the device totals nor decoded logical bytes substitute for the process counter.
For demand record zero certification calls; there is no WAL scan to sample.

Before any run, read a separate 8 MiB file after fsync and POSIX_FADV_DONTNEED,
then immediately reread it through the same instrumented binary and counters.
Require the first pass to charge at least the file size and the second zero
physical read bytes; require nonresident pages before the first pass and full
residency before the second. Do not evict, prewarm or modify live WAL.
A missing measurement or bound mismatch remains an explicit instrumentation
failure. Record all application and timing data regardless.

Join timestamps using the single winner's monotonic clock. Record absolute and
fault-relative native intervals, the overlap in seconds with companion [2,7],
and whole-device deltas over the native scan. The whole-cgroup CPU and physical
device counter window starts immediately before requesting the source SIGKILL
and ends after service and straddlers. PostgreSQL foreground/companion backend
physical reads and the original whole-host read metric are sampled after
promotion/conditioning and before SQL-oracle validation; backend census
midpoints bound that interval approximately. Companion throughput counts
responses by second 7, and the nearest 50 ms samples describe achieved device
bandwidth over that common five-second load. Overlapping windows must not be
added. For every arm archive primary/target timeline, parsed promotion history
fork, last replay position, admitted ancestor cut and last prerequired edit.
