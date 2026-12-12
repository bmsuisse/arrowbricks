"""A `ThreadingHTTPServer` for the mock servers that keeps expected handler errors off stderr."""

from __future__ import annotations

import http.server
import sys
from typing import Any


class QuietServer(http.server.ThreadingHTTPServer):
    """Tests cancel and time out on purpose, so two handler errors are expected: the client hung up
    mid-response (`ConnectionError`), and a deliberately slow route the test already gave up on
    woke up after `shutdown()` and hit its `AssertionError("unreachable ...")` guard (`closed`).
    Neither may print a traceback into a later test or into the interpreter shutting down;
    anything else still does."""

    closed = False

    def handle_error(self, request: Any, client_address: Any) -> None:
        error = sys.exc_info()[1]
        late_guard = self.closed and isinstance(error, AssertionError) and str(error).startswith("unreachable")
        if isinstance(error, ConnectionError) or late_guard:
            return
        super().handle_error(request, client_address)
