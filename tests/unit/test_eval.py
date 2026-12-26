"""Offline evaluation dataset integrity tests."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

from meridian.eval.dataset import load_dataset


def test_load_dataset_returns_stable_sha256(tmp_path: Path) -> None:
    source = b'{"case_id":"one","category":"normal","task":"hello"}\n'
    dataset = tmp_path / "cases.jsonl"
    dataset.write_bytes(source)
    cases, digest = load_dataset(dataset)
    assert [case.case_id for case in cases] == ["one"]
    assert digest == hashlib.sha256(source).hexdigest()


@pytest.mark.parametrize(
    "source",
    [
        b"",
        b'{"case_id":"one","category":"x","task":"a"}\n'
        b'{"case_id":"one","category":"x","task":"b"}\n',
    ],
)
def test_load_dataset_rejects_empty_or_duplicate_ids(tmp_path: Path, source: bytes) -> None:
    dataset = tmp_path / "cases.jsonl"
    dataset.write_bytes(source)
    with pytest.raises(ValueError, match="dataset must be non-empty"):
        load_dataset(dataset)
