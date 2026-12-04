from __future__ import annotations

import awkward as ak
import pytest

from fasthep_carpenter.records import branch_to_segments, get_field_by_branch


@pytest.mark.parametrize(
    ("branch", "segments"),
    [
        ("L1Upgrade/jetEt", ["L1Upgrade", "jetEt"]),
        ("Muon.pt", ["Muon", "pt"]),
        ("l1.L1Upgrade/jetEt", ["l1", "L1Upgrade", "jetEt"]),
        ("  pt  ", ["pt"]),
        ("ss./ss.nSingleScatters", None),
        ("a/../b", None),
        ("", None),
        ("./", None),
    ],
)
def test_branch_to_segments(branch: str, segments: list[str] | None) -> None:
    assert branch_to_segments(branch) == segments


def test_get_field_by_branch_exact_match_before_path_traversal() -> None:
    rec = ak.Array([{"Muon.pt": 1.0, "Muon": {"pt": 2.0}}])

    assert get_field_by_branch(rec, "Muon.pt").tolist() == [1.0]


def test_get_field_by_branch_walks_nested_records() -> None:
    rec = ak.Array([{"Muon": {"pt": 2.0}}])

    assert get_field_by_branch(rec, "Muon.pt").tolist() == [2.0]


def test_get_field_by_branch_errors_name_what_is_available() -> None:
    rec = ak.Array([{"Muon": {"pt": 2.0}}])

    with pytest.raises(
        KeyError, match=r"Missing segment 'eta'.*Available at this level"
    ):
        get_field_by_branch(rec, "Muon.eta")
    with pytest.raises(KeyError, match="not found as direct field"):
        get_field_by_branch(rec, "ss./ss.n")
    with pytest.raises(KeyError, match="Not a record array"):
        get_field_by_branch([1, 2], "x")
