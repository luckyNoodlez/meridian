"""Unit tests for meridian.egress_proxy and wrap egress blocking."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

from meridian.egress_proxy import BlockingEgressProxy
from meridian.wrap import build_wrap_receipt, run_wrapped


def test_blocking_proxy_denies_http_request() -> None:
    with BlockingEgressProxy() as proxy:
        code = (
            "import urllib.request, urllib.error\n"
            f"handler = urllib.request.ProxyHandler({{'http': {proxy.url!r}}})\n"
            "opener = urllib.request.build_opener(handler)\n"
            "try:\n"
            "    opener.open('http://example.invalid/ping', timeout=2.0)\n"
            "except urllib.error.HTTPError as e:\n"
            "    assert e.code == 403\n"
            "else:\n"
            "    raise SystemExit(1)\n"
        )
        completed = subprocess.run([sys.executable, "-c", code], check=False)  # noqa: S603
        assert completed.returncode == 0
        report = proxy.report()
    assert report.blocked_count == 1
    assert report.blocked_targets == ("GET http://example.invalid/ping",)


def test_run_wrapped_egress_block_records_denied_receipt(tmp_path: Path) -> None:
    code = (
        "import urllib.request, urllib.error\n"
        "try:\n"
        "    urllib.request.urlopen('http://example.invalid/test', timeout=2.0)\n"
        "except urllib.error.HTTPError as e:\n"
        "    assert e.code == 403\n"
    )
    receipt_path = tmp_path / "wrap_blocked.json"
    result = run_wrapped(
        [sys.executable, "-c", code],
        run_id="wrap-block-1",
        receipt_path=receipt_path,
        egress_mode="block",
    )
    assert result.returncode == 0
    assert result.egress_report is not None
    assert result.egress_report.blocked_count == 1
    assert result.receipt.operations[0].status == "denied"
    assert result.receipt.operations[0].denial_reason == "egress_blocked_1"
    assert receipt_path.exists()


def test_build_wrap_receipt_precedence() -> None:
    rc_nonzero = build_wrap_receipt(returncode=2, egress_blocked_count=3)
    assert rc_nonzero.operations[0].status == "released"
    assert rc_nonzero.operations[0].denial_reason == "exit_code_2"

    rc_clean = build_wrap_receipt(returncode=0, egress_blocked_count=0)
    assert rc_clean.operations[0].status == "reconciled"
    assert rc_clean.operations[0].denial_reason is None
