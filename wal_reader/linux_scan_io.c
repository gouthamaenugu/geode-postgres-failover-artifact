/* Linux/GNU ld wrappers around the stock reader's first scan and final release. */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

typedef struct XLogReaderState XLogReaderState;
extern int __real_main(int, char **);
extern uint64_t __real_XLogFindNextRecord(XLogReaderState *, uint64_t);
extern void __real_XLogReaderFree(XLogReaderState *);

typedef struct {
    uint64_t monotonic_ns, proc_read_bytes, device_read_bytes;
} Sample;

static char **arguments;
static long page_size;
static uint64_t resident, pages, unavailable;
static Sample begin, end;
static int entered, finished;
static char sidecar[4096];

static _Noreturn void die(const char *reason) {
    perror(reason);
    exit(91);
}

static uint64_t proc_bytes(void) {
    FILE *f = fopen("/proc/self/io", "r");
    char line[160];
    uint64_t bytes;
    if (!f) die("proc/self/io");
    while (fgets(line, sizeof line, f)) {
        if (sscanf(line, "read_bytes: %" SCNu64, &bytes) == 1) {
            fclose(f);
            return bytes;
        }
    }
    fclose(f);
    die("missing read_bytes");
    return 0;
}

static Sample sample(void) {
    struct timespec clock;
    Sample s;
    if (clock_gettime(CLOCK_MONOTONIC, &clock)) die("clock_gettime");
    s.monotonic_ns = (uint64_t)clock.tv_sec*1000000000ULL + clock.tv_nsec;
    s.proc_read_bytes = proc_bytes();
    FILE *f = fopen(getenv("GEODE_SCAN_DISK_STAT"), "r");
    uint64_t sectors;
    if (!f || fscanf(f, "%*u %*u %" SCNu64, &sectors) != 1) die("device read sectors");
    fclose(f);
    s.device_read_bytes = sectors * 512;
    return s;
}

/* mincore() and the file-backed PROT_NONE mapping do not read data pages. */
static void residency(const char *file, uint64_t low, uint64_t high) {
    uint64_t start = low - low % page_size;
    size_t length = high - start;
    size_t n = (length + page_size - 1) / page_size;
    unsigned char *vec = calloc(n, 1);
    if (!vec) die("residency allocation");
    int fd = open(file, O_RDONLY | O_CLOEXEC);
    pages += n;
    if (fd < 0) {
        unavailable += n;
    } else {
        struct stat st;
        if (fstat(fd, &st) || high > (uint64_t)st.st_size) die("invalid WAL segment size");
        void *mapping = mmap(NULL, length, PROT_NONE, MAP_SHARED, fd, start);
        if (mapping == MAP_FAILED || mincore(mapping, length, vec) != 0) {
            unavailable += n;
        } else {
            for (size_t i = 0; i < n; ++i) resident += (vec[i] & 1U);
        }
        if (mapping != MAP_FAILED) munmap(mapping, length);
        close(fd);
    }
    free(vec);
}

static void survey_wal(void) {
    uint64_t tli = strtoull(arguments[2], NULL, 10), lo = strtoull(arguments[3], NULL, 10);
    uint64_t hi = strtoull(arguments[4], NULL, 10), size = strtoull(arguments[5], NULL, 10);
    uint64_t per_xlogid = (1ULL << 32) / size;
    for (uint64_t cursor = lo; cursor < hi;) {
        uint64_t seg = cursor / size;
        uint64_t end_of_seg = (seg + 1) * size;
        uint64_t stop = hi < end_of_seg ? hi : end_of_seg;
        char file[4096];
        int k = snprintf(file, sizeof file, "%s/%08X%08X%08X", arguments[1], (unsigned)tli,
                         (unsigned)(seg / per_xlogid), (unsigned)(seg % per_xlogid));
        if (k < 0 || k >= (int)sizeof file) die("segment path");
        residency(file, cursor % size, stop - seg * size);
        cursor = stop;
    }
}

static void report(FILE *f) {
    fprintf(f, "{\"pid\":%ld,\"page_size\":%ld,\"range_pages\":%" PRIu64
               ",\"range_resident\":%" PRIu64 ",\"range_unavailable\":%" PRIu64
               ",\"completed_scan\":%s,\"start_ns\":%" PRIu64 ",\"end_ns\":%" PRIu64
               ",\"proc_read_before\":%" PRIu64 ",\"proc_read_after\":%" PRIu64
               ",\"host_read_before\":%" PRIu64 ",\"host_read_after\":%" PRIu64,
               (long)getpid(), page_size, pages, resident, unavailable, finished?"true":"false",
               begin.monotonic_ns, end.monotonic_ns, begin.proc_read_bytes, end.proc_read_bytes,
               begin.device_read_bytes, end.device_read_bytes);
}

static void archive(void) {
    if (!finished && entered) end = sample();
    FILE *f = fopen(sidecar, "wx");
    if (!f) { perror("wal-io archive"); return; }
    report(f);
    fprintf(f, ",\"timeline\":%s,\"floor\":%s,\"cut\":%s,\"system_identifier\":%s}\n",
            arguments[2], arguments[3], arguments[4], arguments[6]);
    fclose(f);
}

uint64_t __wrap_XLogFindNextRecord(XLogReaderState *state, uint64_t at) {
    if (!entered) {
        survey_wal();
        begin = sample();
        entered = 1;
    }
    return __real_XLogFindNextRecord(state, at);
}

void __wrap_XLogReaderFree(XLogReaderState *state) {
    if (entered && !finished) {
        end = sample();
        finished = 1;
    }
    __real_XLogReaderFree(state);
}

int __wrap_main(int argc, char **argv) {
    arguments = argv;
    page_size = sysconf(_SC_PAGESIZE);
    if (page_size <= 0) die("invalid page size");
    if (argc == 3 && !strcmp(argv[1], "--counter-control")) {
        struct stat st;
        int fd = open(argv[2], O_RDONLY);
        if (fd < 0 || fstat(fd, &st)) die("counter control file");
        residency(argv[2], 0, st.st_size);
        begin = sample();
        char buffer[65536];
        ssize_t count;
        while ((count = read(fd, buffer, sizeof buffer)) > 0) {}
        if (count < 0) die("counter control read");
        end = sample();
        finished = 1;
        report(stdout);
        puts("}");
        close(fd);
        return 0;
    }
    if (argc != 7 || !getenv("GEODE_SCAN_LOGDIR")) return 92;
    int k = snprintf(sidecar, sizeof sidecar, "%s/wal-io-%ld.json",
                     getenv("GEODE_SCAN_LOGDIR"), (long)getpid());
    if (k < 0 || k >= (int)sizeof sidecar || atexit(archive)) return 92;
    return __real_main(argc, argv);
}
