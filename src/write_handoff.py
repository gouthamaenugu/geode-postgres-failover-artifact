"""One-way cutover from a single fixed-cut resolver to live PostgreSQL reads."""

import threading

from study import current_projection


class WriteHandoff:
    """The connection factory opens a new trusted connection to the pinned winner.

    All application reads must enter here. A fixed resolver is supplied only
    at managed promotion, before any writer has been admitted at this cut.
    Only this controller releases the writer and advances the gateway epoch.
    Reconstructed readers default to SQL-only.
    """

    def __init__(self, geode, connect_winner, *, epoch, fixed_service=None):
        if type(epoch) is not int or not 0 <= epoch < 2**63 - 1:
            raise ValueError("Invalid initial Geode epoch")
        self._geode = geode
        self._connect = connect_winner
        self._epoch = epoch
        self._retiring = threading.Event()
        self._reads = threading.Lock()
        self._transition = threading.Lock()
        self._granted = False
        self._fixed = None
        if fixed_service is not None:
            with self._connect() as conn, conn.transaction():
                conn.execute("LOCK TABLE public.items IN SHARE MODE NOWAIT")
                unsafe, = conn.execute("""
                    SELECT pg_is_in_recovery()
                        OR has_table_privilege('recovery_writer', 'public.items',
                                               'INSERT, UPDATE, DELETE, TRUNCATE, TRIGGER')
                        OR has_any_column_privilege('recovery_writer', 'public.items', 'INSERT, UPDATE')
                """).fetchone()
                if unsafe:
                    raise RuntimeError("Fixed reads require a fenced application writer on the winner")
            self._fixed = fixed_service
        else:
            self._retiring.set()

    def resolve(self, keys):
        if not self._retiring.is_set():
            with self._reads:
                if not self._retiring.is_set():
                    return self._fixed.resolve(keys)
        with self._connect() as conn, conn.transaction():
            conn.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ ONLY")
            conn.execute("SET LOCAL search_path = pg_catalog, public, pg_temp")
            values = current_projection(conn, keys)
        return {key: (value, "live-sql") for key, value in values.items()}

    def resume_writes(self):
        with self._transition:
            if self._granted:
                return
            self._retiring.set()
            with self._reads:
                # Wait for the last fixed resolver call and retire both its
                # answer memo and its SQL fallback memo before any DML grant.
                self._fixed = None
            if self._epoch >= 2**63 - 1:
                raise RuntimeError("No higher epoch available")
            self._epoch += 1
            # An uncertain acknowledgement can mean the gateway advanced.
            # Keep the reader on SQL and use a higher epoch on the next try.
            self._geode.install({"kind": "retired", "epoch": self._epoch, "complete": False, "changed": {}})
            with self._connect() as conn, conn.transaction():
                conn.execute("GRANT INSERT, UPDATE, DELETE ON TABLE public.items TO recovery_writer")
            self._granted = True
