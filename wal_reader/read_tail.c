/*
 * Exact bounded evidence exposed by the stock PostgreSQL 18.7 frontend WAL
 * reader. Reuse pg_waldump's bounded page callback and rmgr names without
 * changing the PostgreSQL server or its decoder.
 */
#define main stock_pg_waldump_main
#include "pg_waldump.c"
#undef main

typedef struct TailRead
{
	XLogDumpPrivate wal;
	uint64	bytes_read;
	uint64	page_reads;
} TailRead;

static uint64
parse_unsigned(const char *arg, const char *name)
{
	uint64	value;
	char   *remaining;

	errno = 0;
	value = strtou64(arg, &remaining, 10);
	if (*arg < '0' || *arg > '9' || *remaining != '\0' || errno)
		pg_fatal("invalid %s: %s", name, arg);

	return value;
}

/* A retained old timeline is immutable once its writer is fenced. */
static void
open_segment(XLogReaderState *state, XLogSegNo segment, TimeLineID *timeline)
{
	char	filename[MAXFNAMELEN];

	XLogFileName(filename, *timeline, segment, state->segcxt.ws_segsize);
	state->seg.ws_file = open_file_in_directory(state->segcxt.ws_dir, filename);
	if (state->seg.ws_file < 0)
		pg_fatal("retained old timeline segment %s is unavailable: %m", filename);
}

static int
read_page(XLogReaderState *state, XLogRecPtr page, int required,
		  XLogRecPtr record, char *buffer)
{
	TailRead   *tail = state->private_data;
	int			count = WALDumpReadPage(state, page, required, record, buffer);
	XLogPageHeader header = (XLogPageHeader) buffer;

	if (count < 0)
		return count;

	tail->bytes_read += count;
	tail->page_reads++;
	if (count < SizeOfXLogShortPHD || header->xlp_tli != tail->wal.timeline)
		pg_fatal("unexpected timeline page at %X/%X", LSN_FORMAT_ARGS(page));
	if (header->xlp_info & XLP_FIRST_IS_OVERWRITE_CONTRECORD)
		pg_fatal("overwritten continuation on old timeline at %X/%X", LSN_FORMAT_ARGS(page));

	if (header->xlp_info & XLP_LONG_HEADER)
	{
		XLogLongPageHeader long_header = (XLogLongPageHeader) buffer;

		if (count < SizeOfXLogLongPHD || !long_header->xlp_sysid)
			pg_fatal("missing system identifier at %X/%X", LSN_FORMAT_ARGS(page));
		if (!state->system_identifier)
			state->system_identifier = long_header->xlp_sysid;
	}

	return count;
}

static void
require_record(XLogReaderState *state)
{
	char   *error = NULL;

	if (!XLogReadRecord(state, &error))
		pg_fatal("incomplete old timeline WAL: %s", error ? error : "bounded read ended");
}

static void
emit_record(XLogReaderState *state)
{
	RmgrId		rmid = XLogRecGetRmid(state);
	const RmgrDescData *rmgr = GetRmgrDesc(rmid);
	const char *type = rmgr->rm_identify(XLogRecGetInfo(state));
	int			id;

	if (!RmgrIdIsBuiltin(rmid) || !type)
		pg_fatal("unrecognized WAL record at %X/%X", LSN_FORMAT_ARGS(state->ReadRecPtr));

	printf("R\t%" PRIu64 "\t%" PRIu64 "\t%" PRIu64 "\t%u\t%s\t%s\n",
		   state->ReadRecPtr, state->EndRecPtr, XLogRecGetPrev(state),
		   XLogRecGetXid(state), rmgr->rm_name, type);

	for (id = 0; id <= XLogRecMaxBlockId(state); id++)
	{
		RelFileLocator relation;
		ForkNumber	fork;
		BlockNumber	block;

		if (!XLogRecGetBlockTagExtended(state, id, &relation, &fork, &block, NULL))
			continue;
		printf("B\t%" PRIu64 "\t%" PRIu64 "\t%u/%u/%u\t%d\t%u\t%u\n",
			   state->ReadRecPtr, state->EndRecPtr, relation.spcOid, relation.dbOid,
			   relation.relNumber, fork, block, XLogRecGetXid(state));
	}
}

int
main(int argc, char **argv)
{
	TailRead	tail = {0};
	XLogReaderState *state;
	uint64		timeline;
	uint64		segment_size;
	uint64		system_identifier;
	XLogRecPtr	first;
	XLogRecPtr	predecessor;
	XLogRecPtr	previous_end;

	pg_logging_init(argv[0]);
	if (argc != 7)
		pg_fatal("usage: %s PG_WAL TIMELINE FLOOR END SEGMENT_BYTES SYSTEM_IDENTIFIER", argv[0]);

	timeline = parse_unsigned(argv[2], "WAL timeline");
	tail.wal.startptr = parse_unsigned(argv[3], "WAL floor");
	tail.wal.endptr = parse_unsigned(argv[4], "WAL end");
	segment_size = parse_unsigned(argv[5], "WAL segment size");
	system_identifier = parse_unsigned(argv[6], "system identifier");
	if (timeline == 0 || timeline > PG_UINT32_MAX
		|| tail.wal.startptr == InvalidXLogRecPtr || tail.wal.startptr >= tail.wal.endptr
		|| segment_size > PG_INT32_MAX || !IsValidWalSegSize(segment_size))
		pg_fatal("invalid WAL bounds");

	tail.wal.timeline = (TimeLineID) timeline;
	state = XLogReaderAllocate((int) segment_size, argv[1],
							   XL_ROUTINE(.page_read = read_page,
										  .segment_open = open_segment,
										  .segment_close = WALDumpCloseSegment),
							   &tail);
	if (!state)
		pg_fatal("could not allocate WAL reader");
	state->system_identifier = system_identifier;

	first = XLogFindNextRecord(state, tail.wal.startptr);
	if (first < tail.wal.startptr || first >= tail.wal.endptr)
		pg_fatal("could not align the first old timeline record to the requested floor");

	require_record(state);
	predecessor = XLogRecGetPrev(state);
	if (predecessor == InvalidXLogRecPtr || predecessor >= first)
		pg_fatal("missing predecessor for first old timeline record");

	/* A predecessor ending before the floor proves any initial gap is empty. */
	XLogBeginRead(state, predecessor);
	require_record(state);
	if (state->ReadRecPtr != predecessor || state->EndRecPtr > tail.wal.startptr)
		pg_fatal("requested floor overlaps the first old timeline record's predecessor");
	printf("P\t%" PRIu64 "\t%" PRIu64 "\n", state->ReadRecPtr, state->EndRecPtr);

	previous_end = state->EndRecPtr;
	XLogBeginRead(state, first);
	while (previous_end != tail.wal.endptr)
	{
		require_record(state);
		if (state->ReadRecPtr < previous_end || state->EndRecPtr <= state->ReadRecPtr
			|| state->EndRecPtr > tail.wal.endptr || XLogRecGetPrev(state) != predecessor)
			pg_fatal("old timeline chain does not close at the requested WAL end");

		emit_record(state);
		predecessor = state->ReadRecPtr;
		previous_end = state->EndRecPtr;
	}

	printf("E\t%" PRIu64 "\t%" PRIu64 "\t%" PRIu64 "\n",
		   previous_end, tail.bytes_read, tail.page_reads);
	XLogReaderFree(state);
	return EXIT_SUCCESS;
}
