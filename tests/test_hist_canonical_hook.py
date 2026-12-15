"""``hep.hist`` canonical params come from the ``hep.hist_canonical`` ``compile.node`` hook."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml
from hepflow.api import compile_workflow_file

from fasthep_carpenter.hooks.hist_canonical import canonicalize_hist_params

AXIS = {
    "name": "PV_npvs",
    "source": "PV_npvs",
    "type": "regular",
    "bins": {"low": 0, "high": 100, "nbins": 50},
}
VARIATIONS = {
    "axis": "variation",
    "apply_to": {"eventtype": "mc"},
    "weights": {"nominal": "w_nom", "up": "w_up", "down": "w_down"},
}
DATASET_AXIS = {
    "name": "dataset",
    "type": "category",
    "source": "dataset_name",
    "bins": None,
}


def test_dataset_axis_true_adds_the_dataset_category_axis_first() -> None:
    out = canonicalize_hist_params({"dataset_axis": True, "axes": [AXIS]})

    assert out["axes"] == [DATASET_AXIS, AXIS]
    assert "dataset_axis" not in out


def test_dataset_axis_mapping_is_used_as_given() -> None:
    mine = {"name": "ds", "type": "category", "source": "dataset_name", "bins": None}

    assert canonicalize_hist_params({"dataset_axis": mine, "axes": [AXIS]})["axes"] == [
        mine,
        AXIS,
    ]


def test_a_bad_dataset_axis_is_an_error() -> None:
    with pytest.raises(TypeError, match="dataset_axis must be"):
        canonicalize_hist_params({"dataset_axis": "yes", "axes": [AXIS]})


def test_variations_append_the_variation_axis_and_weight_the_storage() -> None:
    out = canonicalize_hist_params(
        {"dataset_axis": True, "axes": [AXIS], "variations": VARIATIONS}
    )

    assert out["storage"] == "weighted"
    assert out["axes"] == [
        DATASET_AXIS,
        AXIS,
        {
            "name": "variation",
            "type": "category",
            "source": "__variation__",
            "bins": ["nominal", "up", "down"],
        },
    ]


@pytest.mark.parametrize(
    ("params", "storage"),
    [
        ({"axes": [AXIS]}, "count"),
        ({"axes": [AXIS], "weight_expr": "w"}, "weighted"),
        ({"axes": [AXIS], "storage": "count", "weight_expr": "w"}, "count"),
    ],
)
def test_storage_defaults_follow_the_weights(
    params: dict[str, Any], storage: str
) -> None:
    assert canonicalize_hist_params(params)["storage"] == storage


def test_canonicalisation_is_idempotent() -> None:
    once = canonicalize_hist_params(
        {"dataset_axis": True, "axes": [AXIS], "variations": VARIATIONS}
    )

    assert canonicalize_hist_params(once) == once


def test_compile_runs_the_hook_from_the_hep_hist_spec(tmp_path: Path) -> None:
    workflow = {
        "version": "1.0",
        "use": {"profiles": ["registry", "fasthep_carpenter:registry"]},
        "data": {
            "datasets": [
                {"name": "ds", "files": [str(tmp_path / "x.root")], "nevents": 3}
            ]
        },
        "sources": {
            "events": {
                "kind": "root_tree",
                "tree": "events",
                "stream_type": "event_stream",
            }
        },
        "analysis": {
            "stages": [
                {
                    "id": "PV_npvs",
                    "op": "hep.hist",
                    "params": {"dataset_axis": True, "axes": [AXIS]},
                }
            ]
        },
    }
    path = tmp_path / "workflow.yaml"
    path.write_text(yaml.safe_dump(workflow, sort_keys=False), encoding="utf-8")

    plan = compile_workflow_file(path, outdir=tmp_path / "build")

    node = plan.get_node("stage.PV_npvs")
    assert node.params["axes"] == [DATASET_AXIS, AXIS]
    assert node.params["storage"] == "count"
    assert node.meta["node_hooks"] == [{"hook": "hep.hist_canonical"}]
