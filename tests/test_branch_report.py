from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import numpy as np
import pytest
import uproot
import yaml
from hepflow.workflow_fields import describe_workflow_fields

from fasthep_carpenter.branch_report import branch_report, report_to_dict

SKIM_OUTPUT = "build/skim/artifacts/files/skim/sample/0_0.root"


def _workflow(
    path: Path,
    *,
    files: list[str],
    tree: str,
    variables: list[dict[str, str]],
    write: dict[str, Any] | None = None,
) -> Path:
    stage: dict[str, Any] = {
        "id": "Define",
        "op": "hep.define",
        "params": {"variables": variables},
    }
    if write is not None:
        stage["write"] = [{"kind": "root_tree", **write}]
    document = {
        "version": "1.0",
        "use": {"profiles": ["registry", "fasthep_carpenter:registry"]},
        "data": {"datasets": [{"name": "sample", "files": files, "nevents": 3}]},
        "sources": {"events": {"kind": "root_tree", "tree": tree}},
        "analysis": {"stages": [stage]},
    }
    path.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")
    return path


@pytest.fixture
def stages(tmp_path: Path) -> dict[str, Any]:
    nano = tmp_path / "nano.root"
    with uproot.recreate(nano) as fout:
        fout["Events"] = {
            name: np.arange(300, dtype="float64")
            for name in ("pt", "eta", "phi", "met")
        }
    skim = _workflow(
        tmp_path / "skim.yaml",
        files=[str(nano)],
        tree="Events",
        variables=[
            {"name": "pt2", "expr": "pt * 2"},
            {"name": "eta2", "expr": "eta * 2"},
        ],
        write={"path": "skim.root", "keep": ["pt", "pt2", "eta", "eta2"]},
    )
    analysis = _workflow(
        tmp_path / "analysis.yaml",
        files=[SKIM_OUTPUT],
        tree="events",
        variables=[
            {"name": "a", "expr": "pt2 + pt"},
            {"name": "b", "expr": "label + 1"},
        ],
    )
    training = _workflow(
        tmp_path / "training.yaml",
        files=[SKIM_OUTPUT],
        tree="events",
        variables=[{"name": "c", "expr": "eta2 * 3"}],
    )
    return {"nano": str(nano), "skim": skim, "analysis": analysis, "training": training}


def _kinds(enriched: Any, kind: str) -> set[str]:
    return {f.field for f in enriched.report.findings if f.kind == kind}


def test_default_file_is_first_dataset_file(stages: dict[str, Any]) -> None:
    enriched = branch_report(stages["skim"], [stages["analysis"], stages["training"]])

    assert enriched.input_file == stages["nano"]
    assert enriched.tree == "Events"
    assert _kinds(enriched, "missing") == {"label"}


def test_file_option_overrides(stages: dict[str, Any], tmp_path: Path) -> None:
    other = tmp_path / "other.root"
    with uproot.recreate(other) as fout:
        fout["Events"] = {"pt": np.arange(3.0), "zzz": np.arange(3.0)}

    enriched = branch_report(stages["skim"], [stages["analysis"]], file=str(other))

    assert enriched.input_file == str(other)
    assert "zzz" in enriched.available


def test_branch_used_by_one_consumer_is_not_unused(stages: dict[str, Any]) -> None:
    enriched = branch_report(stages["skim"], [stages["analysis"], stages["training"]])

    assert _kinds(enriched, "unused") == {"eta"}
    assert _kinds(enriched, "derived") == {"pt2", "eta2"}


def test_unused_bytes_sums_compressed_sizes_of_measured_branches(
    stages: dict[str, Any],
) -> None:
    enriched = branch_report(stages["skim"], [stages["analysis"], stages["training"]])

    assert enriched.unused_bytes == enriched.schema["eta"].compressed_bytes > 0
    assert enriched.unmeasured_unused == ()


def test_derived_unused_branch_is_unmeasured(stages: dict[str, Any]) -> None:
    enriched = branch_report(stages["skim"], [stages["analysis"]])

    assert "eta2" in enriched.unmeasured_unused
    assert enriched.unused_bytes == enriched.schema["eta"].compressed_bytes


def test_available_branches_come_from_schema(stages: dict[str, Any]) -> None:
    enriched = branch_report(stages["skim"], [stages["analysis"], stages["training"]])

    assert enriched.available == ("met", "phi")


def test_report_round_trips_through_json(stages: dict[str, Any]) -> None:
    enriched = branch_report(stages["skim"], [stages["analysis"], stages["training"]])

    data = report_to_dict(enriched)

    assert json.loads(json.dumps(data)) == data
    assert {f["kind"] for f in data["findings"]} >= {"missing", "unused", "derived"}


def test_unreadable_first_file_points_to_the_file_option(
    stages: dict[str, Any], tmp_path: Path
) -> None:
    missing = tmp_path / "gone.root"

    with pytest.raises(ValueError, match=r"gone\.root.*--file"):
        branch_report(stages["skim"], [stages["analysis"]], file=str(missing))


@pytest.mark.parametrize(
    ("write", "generated"),
    [
        ({"path": "a.root", "format": "ttree"}, ("n{field}",)),
        (
            {"path": "a.root", "format": "ttree", "shared_counters": True},
            ("n{field}", "n{collection}"),
        ),
        ({"path": "a.root"}, ()),
    ],
)
def test_root_tree_writer_declares_the_counters_it_generates(
    tmp_path: Path, write: dict[str, Any], generated: tuple[str, ...]
) -> None:
    workflow = _workflow(
        tmp_path / "w.yaml",
        files=["nano.root"],
        tree="Events",
        variables=[{"name": "pt2", "expr": "pt * 2"}],
        write=write,
    )

    (writer,) = describe_workflow_fields(workflow).writers

    assert writer.generated == generated
