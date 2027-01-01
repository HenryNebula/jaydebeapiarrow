# Late-bound hooks shared across package modules.
#
# jaydebeapiarrow/__init__.py wires these after JPype initialization; other
# modules (cursor, lib.arrow_utils) consume them.  Keeping the state here,
# rather than injecting a copy into each consumer's namespace, means there
# is exactly one source of truth for every reader.

import threading

# Java SQLException -> Python DatabaseError translator, set by
# _prepare_jpype() at import time.  None means JPype is not wired up yet.
_handle_sql_exception = None

# Class resolved during connect() from the JVM classpath or a URLClassLoader.
# Cache it for all C Data exports in this JVM.
_jdbc_utils_class = None

_worker_state = threading.local()


class _WorkerAttachment:
    """Release our JVM attachment when the owning Python thread exits."""

    def __init__(self, java_thread):
        self.owner = threading.get_ident()
        self.java_thread = java_thread

    def __del__(self):
        # A thread-local can also be cleared by another thread at shutdown.
        if self.owner == threading.get_ident() and self.java_thread.isAttached():
            self.java_thread.detach()


def _detach_on_thread_exit():
    """Register cleanup for threads we own or explicitly attach."""
    import jpype

    from jaydebeapiarrow import _is_jvm_started

    if _is_jvm_started() and not hasattr(_worker_state, "attachment"):
        _worker_state.attachment = _WorkerAttachment(jpype.java.lang.Thread)
