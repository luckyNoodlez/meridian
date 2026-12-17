"""Shared fixtures. Enforces ZERO outbound network when MOCK_LLM=true.

The test suite defaults to mock mode. When MOCK_LLM is true, an autouse fixture
patches the socket layer so any TCP/UDP connect or DNS lookup raises
``OutboundNetworkBlocked`` (an AssertionError), failing the test.

The only exemption is ``socket.socketpair()``: on Windows, CPython builds it
from a loopback listen/connect pair, and asyncio uses it for its internal
self-pipe. Connections made *inside* socketpair() are allowed; nothing else is.
"""

from __future__ import annotations

import os
import socket
import sys
import threading
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

if sys.platform == "win32":
    from asyncio.windows_events import IocpProactor

# Default the whole suite to mock mode unless a run explicitly opts out.
os.environ.setdefault("MOCK_LLM", "true")

REPO_ROOT = Path(__file__).resolve().parent.parent
CONFIG_DIR = REPO_ROOT / "config"

_TRUTHY = {"1", "true", "yes", "on"}


class OutboundNetworkBlocked(AssertionError):  # noqa: N818 - reads as a test assertion
    """Raised when code under test tries to touch the network in mock mode."""


def mock_mode_enabled() -> bool:
    return os.environ.get("MOCK_LLM", "").strip().lower() in _TRUTHY


_socketpair_state = threading.local()


def _in_socketpair() -> bool:
    return bool(getattr(_socketpair_state, "active", False))


def _blocked(what: str) -> Callable[..., Any]:
    def _raise(*_args: Any, **_kwargs: Any) -> Any:
        raise OutboundNetworkBlocked(f"network access blocked in MOCK_LLM=true: {what}")

    return _raise


@pytest.fixture(autouse=True)
def socket_trap(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Fail any test that opens an outbound connection or resolves DNS in mock mode."""
    if not mock_mode_enabled():
        yield
        return

    original_connect = socket.socket.connect
    original_connect_ex = socket.socket.connect_ex
    original_socketpair = socket.socketpair

    def guarded_connect(self: socket.socket, address: Any) -> None:
        if _in_socketpair():
            original_connect(self, address)
            return
        raise OutboundNetworkBlocked("network access blocked in MOCK_LLM=true: socket.connect")

    def guarded_connect_ex(self: socket.socket, address: Any) -> int:
        if _in_socketpair():
            return original_connect_ex(self, address)
        raise OutboundNetworkBlocked("network access blocked in MOCK_LLM=true: socket.connect_ex")

    def guarded_socketpair(*args: Any, **kwargs: Any) -> tuple[socket.socket, socket.socket]:
        _socketpair_state.active = True
        try:
            return original_socketpair(*args, **kwargs)
        finally:
            _socketpair_state.active = False

    monkeypatch.setattr(socket.socket, "connect", guarded_connect)
    monkeypatch.setattr(socket.socket, "connect_ex", guarded_connect_ex)
    monkeypatch.setattr(socket.socket, "sendto", _blocked("socket.sendto"))
    monkeypatch.setattr(socket, "socketpair", guarded_socketpair)
    monkeypatch.setattr(socket, "create_connection", _blocked("socket.create_connection"))
    monkeypatch.setattr(socket, "getaddrinfo", _blocked("socket.getaddrinfo (DNS)"))
    monkeypatch.setattr(socket, "gethostbyname", _blocked("socket.gethostbyname (DNS)"))
    monkeypatch.setattr(socket, "gethostbyname_ex", _blocked("socket.gethostbyname_ex (DNS)"))
    monkeypatch.setattr(socket, "gethostbyaddr", _blocked("socket.gethostbyaddr (DNS)"))

    if sys.platform == "win32":

        async def _blocked_proactor_connect(
            self: Any,
            conn: socket.socket,
            address: Any,
        ) -> Any:
            raise OutboundNetworkBlocked(
                "network access blocked in MOCK_LLM=true: IocpProactor.connect"
            )

        monkeypatch.setattr(IocpProactor, "connect", _blocked_proactor_connect)

    yield


@pytest.fixture
def config_dir() -> Path:
    return CONFIG_DIR


@pytest.fixture
def clean_env(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    """Environment with mock mode on and every MERIDIAN/provider variable removed."""
    for name in list(os.environ):
        upper = name.upper()
        if upper.startswith(("L1_", "L2_", "L3_", "L4_", "MERIDIAN_", "LITELLM_")) or upper in {
            "DATABASE_URL",
            "GUARDRAILS_ENABLED",
            "POSTGRES_PASSWORD",
        }:
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("MOCK_LLM", "true")
    monkeypatch.setenv("MERIDIAN_CONFIG_DIR", str(CONFIG_DIR))
    return monkeypatch
