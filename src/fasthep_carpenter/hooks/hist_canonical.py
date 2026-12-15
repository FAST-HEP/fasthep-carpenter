"""``hep.hist`` canonical params: the ``compile.node`` hook listed in the ``hep.hist`` spec."""

from __future__ import annotations

from typing import Any

from hepflow.model.hooks import Hook, on


def _expand_hist_dataset_axis(params: dict[str, Any]) -> dict[str, Any]:
    params = dict(params)
    dataset_axis = params.pop("dataset_axis", None)
    axes = list(params.get("axes") or [])

    if dataset_axis is True:
        axes = [
            {
                "name": "dataset",
                "type": "category",
                "source": "dataset_name",
                "bins": None,
            },
            *axes,
        ]
    elif isinstance(dataset_axis, dict):
        axes = [dataset_axis, *axes]
    elif dataset_axis in (None, False):
        pass
    else:
        raise TypeError("dataset_axis must be true, false, null, or an axis mapping")

    params["axes"] = axes
    return params


def _expand_hist_variation_axis(params: dict[str, Any]) -> dict[str, Any]:
    params = dict(params)
    variations = params.get("variations")
    if variations is None:
        return params
    if not isinstance(variations, dict):
        raise TypeError("hist variations must be a mapping")

    axis_name = str(variations.get("axis") or "variation")
    axes = list(params.get("axes") or [])
    if axis_name not in {
        str(axis.get("name")) for axis in axes if isinstance(axis, dict)
    }:
        weights = variations.get("weights")
        bins = None
        if isinstance(weights, dict):
            bins = [str(key) for key in weights]
        axes = [
            *axes,
            {
                "name": axis_name,
                "type": "category",
                "source": "__variation__",
                "bins": bins,
            },
        ]
    params["axes"] = axes
    return params


def canonicalize_hist_params(params: dict[str, Any]) -> dict[str, Any]:
    params = dict(params)
    params = _expand_hist_dataset_axis(params)
    params = _expand_hist_variation_axis(params)

    weight_expr = params.get("weight_expr")
    if weight_expr is not None or params.get("variations") is not None:
        if "storage" not in params:
            params["storage"] = "weighted"
    elif "storage" not in params:
        params["storage"] = "count"

    return params


class HistCanonical(Hook):
    """Modify: expands ``dataset_axis`` and ``variations`` into explicit axes and sets ``storage``."""

    name = "hep.hist_canonical"
    mode = "modify"
    scopes = ("node",)

    @on("compile.node")
    def canonicalise(self, *, node: Any, spec: Any, context: Any) -> None:
        del spec, context
        node.params = canonicalize_hist_params(dict(node.params))
