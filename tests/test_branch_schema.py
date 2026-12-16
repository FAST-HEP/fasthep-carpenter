from __future__ import annotations

from pathlib import Path

import awkward as ak
import numpy as np
import pytest
import uproot

from fasthep_carpenter.branch_schema import read_branch_info
from fasthep_carpenter.sinks.root_tree import run_root_tree_write


def _payload() -> ak.Array:
    return ak.Array(
        {
            "pt": np.arange(200, dtype="float64"),
            "Muon_pt": ak.Array([[1.0, 2.0]] * 200),
        }
    )


def _write(path: Path, fmt: str) -> str:
    run_root_tree_write(_payload(), path=str(path), format=fmt)
    return str(path)


@pytest.mark.parametrize("fmt", ["ttree", "rntuple"])
def test_read_branch_info_lists_top_level_branches(tmp_path: Path, fmt: str) -> None:
    info = read_branch_info(_write(tmp_path / f"{fmt}.root", fmt), "events")

    assert {"pt", "Muon_pt"} <= set(info)
    assert all(not name.startswith("_") for name in info)


@pytest.mark.parametrize("fmt", ["ttree", "rntuple"])
def test_sizes_are_positive_and_compress(tmp_path: Path, fmt: str) -> None:
    info = read_branch_info(_write(tmp_path / f"{fmt}.root", fmt), "events")

    for branch in info.values():
        assert 0 < branch.compressed_bytes <= branch.uncompressed_bytes * 2
    assert info["Muon_pt"].compressed_bytes > 0


def test_rntuple_collection_children_roll_up_to_the_collection(tmp_path: Path) -> None:
    path = _write(tmp_path / "r.root", "rntuple")
    with uproot.open(path) as fin:
        total = sum(
            int(page.locator.num_bytes)
            for cluster in fin["events"].page_link_list
            for column in cluster
            for page in column.pages
        )

    info = read_branch_info(path, "events")

    assert sum(b.compressed_bytes for b in info.values()) == total


def test_missing_tree_raises_clear_error(tmp_path: Path) -> None:
    path = _write(tmp_path / "t.root", "ttree")

    with pytest.raises(KeyError, match="no tree 'Events'"):
        read_branch_info(path, "Events")
