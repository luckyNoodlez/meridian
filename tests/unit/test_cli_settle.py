"""Gate 6: ``meridian settle-uncertain`` argument and mode checks (no database)."""

from __future__ import annotations

import pytest

from meridian.cli import EXIT_CONFIG, main


@pytest.mark.parametrize(
    "argv",
    [
        ["--reservation-id", "r1", "--actual-usd", "-1", "--reason", "abc"],
        ["--reservation-id", "r1", "--actual-usd", "1e-3", "--reason", "abc"],
        ["--reservation-id", "r1", "--actual-usd", "0.123456789", "--reason", "abc"],
        ["--reservation-id", "r1", "--actual-usd", "0.1", "--reason", "x"],
        ["--reservation-id", "r1", "--actual-usd", "0.1", "--reason", "bad\x07bell"],
        ["--reservation-id", "bad id", "--actual-usd", "0.1", "--reason", "abc"],
        ["--reservation-id", "r1"],
        ["--reservation-id", "r1", "--actual-usd", "0.1"],
        ["--list", "--actual-usd", "0.1"],
        ["--list", "--dry-run"],
        [],
    ],
)
def test_bad_arguments_are_usage_errors(clean_env: pytest.MonkeyPatch, argv: list[str]) -> None:
    clean_env.setenv("MOCK_LLM", "false")
    with pytest.raises(SystemExit) as info:
        main(["settle-uncertain", *argv])
    assert info.value.code == 2


def test_refused_in_mock_mode(
    clean_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["settle-uncertain", "--list"]) == EXIT_CONFIG
    assert "zero-network" in capsys.readouterr().err


def test_needs_database_url(
    clean_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    clean_env.setenv("MOCK_LLM", "false")
    args = ["--reservation-id", "r1", "--actual-usd", "0.1", "--reason", "invoice 1"]
    assert main(["settle-uncertain", *args]) == EXIT_CONFIG
    assert "DATABASE_URL" in capsys.readouterr().err
