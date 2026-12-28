"""Loopback HTTP/CONNECT egress-blocking proxy for wrapped subprocesses.

Note: proxy environment interception covers proxy-aware HTTP clients
(urllib, requests, httpx, curl, etc.). It does NOT block raw sockets or
processes that explicitly ignore ``HTTP_PROXY`` / ``HTTPS_PROXY``.
"""

from __future__ import annotations

import socketserver
import threading
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import TracebackType


@dataclass(frozen=True)
class EgressReport:
    """Thread-safe snapshot of outbound requests intercepted by the proxy."""

    blocked_count: int
    blocked_targets: tuple[str, ...]


class _BlockingProxyServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, server_address: tuple[str, int]) -> None:
        self._lock = threading.Lock()
        self._blocked_targets: list[str] = []
        super().__init__(server_address, _BlockingProxyHandler)

    def server_bind(self) -> None:
        # Skip HTTPServer.server_bind()'s socket.getfqdn() reverse-DNS lookup.
        socketserver.TCPServer.server_bind(self)
        host, port = self.server_address[:2]
        self.server_name = str(host)
        self.server_port = int(port)

    def record_blocked(self, target: str) -> None:
        with self._lock:
            self._blocked_targets.append(target)

    def report(self) -> EgressReport:
        with self._lock:
            return EgressReport(
                blocked_count=len(self._blocked_targets),
                blocked_targets=tuple(self._blocked_targets),
            )


class _BlockingProxyHandler(BaseHTTPRequestHandler):
    def _deny(self) -> None:
        server = self.server
        if isinstance(server, _BlockingProxyServer):
            server.record_blocked(f"{self.command} {self.path}")
        body = b"egress blocked by meridian wrap\n"
        self.send_response(403, "Forbidden")
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_CONNECT(self) -> None:
        self._deny()

    def do_GET(self) -> None:
        self._deny()

    def do_POST(self) -> None:
        self._deny()

    def do_PUT(self) -> None:
        self._deny()

    def do_DELETE(self) -> None:
        self._deny()

    def do_PATCH(self) -> None:
        self._deny()

    def do_HEAD(self) -> None:
        self._deny()

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        # Silence stdlib stderr request logging during wrapped runs.
        return


class BlockingEgressProxy:
    """Context manager running a loopback proxy that denies all outbound requests."""

    def __init__(self) -> None:
        self._server = _BlockingProxyServer(("127.0.0.1", 0))
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        port = self._server.server_address[1]
        self.url = f"http://127.0.0.1:{port}"

    def env_overrides(self) -> dict[str, str]:
        """Environment variables directing proxy-aware clients to this proxy."""
        return {
            "HTTP_PROXY": self.url,
            "HTTPS_PROXY": self.url,
            "ALL_PROXY": self.url,
            "http_proxy": self.url,
            "https_proxy": self.url,
            "all_proxy": self.url,
            "NO_PROXY": "",
            "no_proxy": "",
        }

    def report(self) -> EgressReport:
        return self._server.report()

    def __enter__(self) -> BlockingEgressProxy:
        self._thread.start()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2.0)
