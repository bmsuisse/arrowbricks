"""A `ThreadingHTTPServer` for the mock servers that keeps expected handler errors off stderr."""

from __future__ import annotations

import http.server
import sys
from typing import Any


class QuietServer(http.server.ThreadingHTTPServer):
    """Tests cancel and time out on purpose, so two handler errors are expected: the client hung up
    mid-response (`ConnectionError`), and a deliberately slow route the test already gave up on
    woke up after `shutdown()` (`closed`). Neither may print a traceback into a later test or
    into the interpreter shutting down; anything else still does."""

    closed = False

    def handle_error(self, request: Any, client_address: Any) -> None:
        if self.closed or isinstance(sys.exc_info()[1], ConnectionError):
            return
        super().handle_error(request, client_address)
