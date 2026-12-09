"""Persistence capabilities for carpenter's products (see fasthep-flow ``persistence.md``).

Histograms are stored as data-only JSON (``histogram.data`` version 2): the axes, the
storage type, and the values and variances including flow bins. Nothing is pickled, and
an axis or storage type carpenter does not create is refused rather than approximated.
Flow's payload helper writes the file (``format_version`` "2", the product identity and the
value, atomically) and refuses whatever JSON would change, naming the product.
"""

from __future__ import annotations

import math
import warnings
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import hist
import numpy as np
from hepflow.model.persistence import (
    SaveOutcome,
    load_json_payload,
    save_json_payload,
)

HISTOGRAM_PAYLOAD = "hist.json"
CUTFLOW_PAYLOAD = "cutflow.json"

_NON_FINITE = {"nan": math.nan, "inf": math.inf, "-inf": -math.inf}
_HIST_INTERNAL = {"_variance_known", "metadata"}


def save_histogram(
    value: hist.Hist,
    *,
    root: Path,
    params: dict[str, Any],
    identity: dict[str, Any],
) -> SaveOutcome:
    """Write ``value`` as ``hist.json`` below ``root``."""
    del params
    storage = _storage_name(value)
    document: dict[str, Any] = {
        "storage": storage,
        "axes": [_axis_to_dict(axis) for axis in value.axes],
    }
    if storage == "weight":
        view = value.view(flow=True)
        document["values"] = _encode(np.asarray(view["value"]))
        document["variances"] = _encode(np.asarray(view["variance"]))
    else:
        document["values"] = _encode(np.asarray(value.view(flow=True)))
    raw = {k: v for k, v in vars(value).items() if k not in _HIST_INTERNAL}
    document["name"] = raw.pop("name", None)
    document["label"] = raw.pop("label", None)
    if raw:
        document["attributes"] = raw
    metadata = _histogram_metadata(value)
    if metadata is not None:
        document["metadata"] = metadata
    return save_json_payload(
        document, root=root, identity=identity, name=HISTOGRAM_PAYLOAD
    )


def load_histogram(
    root: Path,
    payloads: Sequence[Path],
    *,
    params: dict[str, Any],
    variant: str | None,
    locator: str | None,
) -> hist.Hist:
    """Rebuild the histogram from the ``hist.json`` payload."""
    del root, params, variant, locator
    document = load_json_payload(payloads)
    axes = [_axis_from_dict(item) for item in document["axes"]]
    storage = document["storage"]
    options = {"name": document.get("name"), "label": document.get("label")}
    h: hist.Hist
    if storage == "weight":
        h = hist.Hist(*axes, storage=hist.storage.Weight(), **options)
        view = h.view(flow=True)
        view["value"] = _decode(document["values"], view.shape)
        view["variance"] = _decode(document["variances"], view.shape)
    elif storage == "double":
        h = hist.Hist(*axes, storage=hist.storage.Double(), **options)
        view = h.view(flow=True)
        view[...] = _decode(document["values"], view.shape)
    else:
        raise ValueError(f"histogram.data storage {storage!r} is not supported")
    for key, item in document.get("attributes", {}).items():
        setattr(h, key, item)
    if "metadata" in document:
        h.metadata = document["metadata"]
    return h


def _storage_name(value: hist.Hist) -> str:
    storage = value.storage_type
    if storage is hist.storage.Double:
        return "double"
    if storage is hist.storage.Weight:
        return "weight"
    raise ValueError(
        f"histogram.data supports Double and Weight storage, not {storage.__name__}"
    )


def _axis_to_dict(axis: Any) -> dict[str, Any]:
    kind = type(axis).__name__
    traits = axis.traits
    if traits.circular:
        raise ValueError(
            f"histogram.data does not store circular axes (axis {axis.name!r})"
        )
    raw = dict(vars(axis))
    common: dict[str, Any] = {
        "name": axis.name,
        "label": raw.pop("label", ""),  # raw: ``axis.label`` falls back to the name
        "underflow": bool(traits.underflow),
        "overflow": bool(traits.overflow),
        "growth": bool(traits.growth),
    }
    raw.pop("name", None)
    if raw:
        common["attributes"] = raw
    if axis.metadata is not None:
        common["metadata"] = axis.metadata
    if kind == "Regular":
        if getattr(axis, "transform", None) is not None:
            raise ValueError(
                f"histogram.data does not store a Regular axis with a transform "
                f"(axis {axis.name!r})"
            )
        edges = axis.edges
        return {
            **common,
            "type": "regular",
            "bins": int(axis.size),
            "start": float(edges[0]),
            "stop": float(edges[-1]),
        }
    if kind == "StrCategory":
        return {**common, "type": "str_category", "categories": [str(c) for c in axis]}
    if kind == "IntCategory":
        return {**common, "type": "int_category", "categories": [int(c) for c in axis]}
    raise ValueError(
        f"histogram.data supports Regular, StrCategory and IntCategory axes, not "
        f"{kind} (axis {axis.name!r})"
    )


def _axis_from_dict(item: dict[str, Any]) -> Any:
    options: dict[str, Any] = {
        "name": item["name"],
        "label": item["label"],
        "underflow": item["underflow"],
        "overflow": item["overflow"],
        "growth": item["growth"],
    }
    if item["type"] == "regular":
        axis: Any = hist.axis.Regular(
            item["bins"], item["start"], item["stop"], **options
        )
    elif item["type"] == "str_category":
        options.pop("underflow")
        axis = hist.axis.StrCategory(item["categories"], **options)
    elif item["type"] == "int_category":
        options.pop("underflow")
        axis = hist.axis.IntCategory(item["categories"], **options)
    else:
        raise ValueError(f"histogram.data axis type {item['type']!r} is not supported")
    for key, value in item.get("attributes", {}).items():
        setattr(axis, key, value)
    if "metadata" in item:
        axis.metadata = item["metadata"]
    return axis


def _encode(array: np.ndarray) -> Any:
    """Nested lists; non-finite floats become the strings ``nan``, ``inf``, ``-inf``."""
    nested = array.tolist()
    if np.all(np.isfinite(array)):
        return nested
    return _walk(nested, _encode_scalar)


def _decode(nested: Any, shape: tuple[int, ...]) -> np.ndarray:
    # reshape: tolist() of an empty (0, n) array is [], which loses the inner shape
    return np.asarray(_walk(nested, _decode_scalar), dtype=float).reshape(shape)


def _walk(value: Any, convert: Any) -> Any:
    if isinstance(value, list):
        return [_walk(item, convert) for item in value]
    return convert(value)


def _encode_scalar(value: float) -> Any:
    if math.isnan(value):
        return "nan"
    if math.isinf(value):
        return "inf" if value > 0 else "-inf"
    return value


def _decode_scalar(value: Any) -> Any:
    return _NON_FINITE[value] if isinstance(value, str) else value


def _histogram_metadata(value: hist.Hist) -> Any:
    # boost-histogram warns (and returns None) when no metadata was ever set
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", FutureWarning)
        return value.metadata


def save_cutflow(
    value: dict[str, Any],
    *,
    root: Path,
    params: dict[str, Any],
    identity: dict[str, Any],
) -> SaveOutcome:
    """Write a cutflow dict as ``cutflow.json``, keeping key and row order."""
    del params
    if not isinstance(value, dict):
        raise ValueError(f"cutflow.json stores a dict, not {type(value).__name__}")
    return save_json_payload(
        _plain(value), root=root, identity=identity, name=CUTFLOW_PAYLOAD
    )


def load_cutflow(
    root: Path,
    payloads: Sequence[Path],
    *,
    params: dict[str, Any],
    variant: str | None,
    locator: str | None,
) -> dict[str, Any]:
    """Read a cutflow dict back from ``cutflow.json``."""
    del root, params, variant, locator
    cutflow = load_json_payload(payloads)
    if not isinstance(cutflow, dict):
        raise ValueError("cutflow.json does not hold a dict")
    return cutflow


def _plain(value: Any) -> Any:
    """NumPy scalars as plain numbers, recursively; everything else as it is."""
    if isinstance(value, np.generic):
        return value.item()
    if isinstance(value, dict):
        return {_plain(key): _plain(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_plain(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_plain(item) for item in value)
    return value
