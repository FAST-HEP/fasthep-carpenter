from __future__ import annotations

from contextlib import suppress
from pathlib import Path
from typing import Any

import awkward as ak
import uproot
from hepflow.model.io import OutputResult

# Default level of each codec when `compression_level` is not given (ROOT's recommended ZLIB-1, LZ4-4 and ZSTD-5; LZMA-4
# is close to LZMA-9 in size at about three quarters of the time).
DEFAULT_COMPRESSION = "zstd"
DEFAULT_COMPRESSION_LEVELS = {"zlib": 1, "lzma": 4, "lz4": 4, "zstd": 5, "none": 0}

ROOT_TREE_WRITE_SPEC = {
    "name": "root_tree",
    "kind": "writer",
    "version": "1.0",
    "input": {"name": "target", "kind": "event_stream", "required": True},
    "params": {
        "path": {"type": "string", "required": True},
        "tree": {"type": "string", "required": False, "default": "events"},
        "keep": {"type": "list[string]", "required": False, "default": None},
        "format": {
            "type": "string",
            "required": False,
            "default": "rntuple",
            "allowed": ["rntuple", "ttree"],
        },
        "compression": {
            "type": "string",
            "required": False,
            "default": DEFAULT_COMPRESSION,
            "allowed": ["zlib", "lzma", "lz4", "zstd", "none"],
        },
        "compression_level": {"type": "integer", "required": False, "default": None},
        "shared_counters": {"type": "boolean", "required": False, "default": False},
        "mode": {
            "type": "string",
            "required": False,
            "default": "recreate",
            "allowed": ["recreate"],
        },
    },
    "result": {
        "kind": "artifact",
        "description": "A written ROOT file containing an RNTuple or TTree.",
    },
    "requires": {
        "symbols": [
            {
                "from": "params.keep",
                "kind": "field_list",
            }
        ]
    },
    # A TTree gets counter branches for its jagged branches: one per branch, or with
    # shared_counters one per collection. An RNTuple has none.
    "provides": {
        "generated_fields": [
            {"template": "n{field}", "when": {"params.format": "ttree"}},
            {
                "template": "n{collection}",
                "when": {"params.format": "ttree", "params.shared_counters": True},
            },
        ]
    },
}


def run_root_tree_write(
    target: Any,
    *,
    path: str,
    tree: str = "events",
    keep: list[str] | None = None,
    format: str = "rntuple",
    compression: str = DEFAULT_COMPRESSION,
    compression_level: int | None = None,
    shared_counters: bool = False,
    mode: str = "recreate",
    ctx: dict[str, Any] | None = None,
    meta: dict[str, Any] | None = None,
) -> OutputResult:
    """
    Write an event-like stream to a ROOT RNTuple or TTree.

    Initial assumptions:
      - target is awkward.Array or dict[str, array-like]
      - fields on the awkward record correspond to output branches
      - keep, when provided, is a flat list of existing field names
      - shared_counters (TTree only) writes one counter ``n<collection>`` for the jagged
        branches ``<collection>_<attribute>`` that have the same lengths, as the legacy skims
        do; by default every jagged branch gets its own counter ``n<branch>``
    """
    if mode != "recreate":
        raise ValueError(
            f"Unsupported mode for root_tree writer: {mode!r}. "
            "Only 'recreate' is currently supported."
        )
    output_format = _normalise_format(format)
    if shared_counters and output_format != "ttree":
        raise ValueError("shared_counters requires format 'ttree'")

    array = _normalise_target(target)

    if keep is not None:
        missing = [field for field in keep if field not in array.fields]
        if missing:
            raise KeyError(
                f"Requested branches are missing from the input stream: {missing}"
            )
        array = array[keep]

    output_path = Path(path)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    if compression_level is None:
        compression_level = DEFAULT_COMPRESSION_LEVELS.get(compression, 1)
    compression_arg = _resolve_compression(compression, compression_level)

    payload = {field: array[field] for field in array.fields}
    if shared_counters:
        payload = _group_by_collection(payload)

    with uproot.recreate(output_path, compression=compression_arg) as fout:
        if output_format == "rntuple":
            fout.mkrntuple(tree, payload)
        elif output_format == "ttree":
            fout.mktree(tree, payload)

    root_classname = _root_classname(output_format)

    entries = _safe_len(array)
    manifest_record = _manifest_record(
        output_path=output_path,
        entries=entries,
        tree=tree,
        output_format=output_format,
        root_classname=root_classname,
        ctx=dict(ctx or {}),
        meta=dict(meta or {}),
    )

    runtime_ctx = dict(ctx or {})
    runtime_meta = dict(meta or {})
    result = OutputResult(
        kind="artifact",
        path=str(output_path),
        metadata={
            "tree": tree,
            "format": output_format,
            "root_classname": root_classname,
            "entries": entries,
            "branches": list(array.fields),
            "compression": compression,
            "compression_level": compression_level,
            "partition_context": dict(runtime_ctx.get("partition") or {}),
            "writer_manifest": manifest_record,
        },
    )
    _set_reference_field(
        result, "producer_node", str(runtime_meta.get("node_id") or "")
    )
    _set_reference_field(result, "output_name", "artifact")
    _set_reference_field(result, "dataset_name", manifest_record["dataset"])
    _set_reference_field(result, "partition_id", manifest_record.get("partition_id"))
    _set_reference_field(result, "partition_index", manifest_record["partition"])
    return result


def _group_by_collection(payload: dict[str, ak.Array]) -> dict[str, Any]:
    """Zip the jagged branches ``<collection>_<attribute>`` of equal lengths into one record.

    uproot then writes a single counter ``n<collection>`` and the branches keep their names.
    The collection is the name up to the last ``_``; a branch that would be alone in its
    collection joins a shorter collection of the same lengths instead, so an attribute may
    contain ``_`` (``lepton_pfRelIso04_all`` belongs to ``lepton``). A branch whose lengths
    differ from its collection keeps its own counter.
    """
    members: dict[str, list[tuple[str, str]]] = {}
    for name, values in payload.items():
        collection, _, attribute = name.rpartition("_")
        if collection and attribute and _is_jagged_numeric(values):
            members.setdefault(collection, []).append((attribute, name))

    for collection, entries in list(members.items()):
        if len(entries) != 1 or collection not in members:
            continue
        attribute, name = entries[0]
        parent, _, head = collection.rpartition("_")
        while parent:
            parent_entries = members.get(parent)
            if parent_entries and _equal_lengths(
                payload[name], payload[parent_entries[0][1]]
            ):
                parent_entries.append((f"{head}_{attribute}", name))
                del members[collection]
                break
            parent, _, more = parent.rpartition("_")
            head = f"{more}_{head}"

    # A branch already named like the counter (a compatibility schema can carry the legacy
    # counter) is replaced by the written counter if it holds the same lengths; otherwise the
    # collection is not grouped, so the two cannot clash.
    replaced: set[str] = set()
    for collection, entries in list(members.items()):
        counter = f"n{collection}"
        if counter not in payload:
            continue
        if _same_counts(payload[counter], ak.num(payload[entries[0][1]])):
            replaced.add(counter)
        else:
            del members[collection]

    collection_of: dict[str, str] = {}
    for collection, entries in members.items():
        reference = payload[entries[0][1]]
        for _attribute, name in entries:
            if _equal_lengths(payload[name], reference):
                collection_of[name] = collection

    grouped: dict[str, Any] = {}
    for name, values in payload.items():
        if name in replaced:
            continue
        target = collection_of.get(name)
        if target is None:
            grouped[name] = values
        elif target not in grouped:
            grouped[target] = ak.zip(
                {
                    attribute: payload[member]
                    for attribute, member in members[target]
                    if collection_of.get(member) == target
                }
            )
    return grouped


def _equal_lengths(values: ak.Array, reference: ak.Array) -> bool:
    return bool(ak.all(ak.num(values) == ak.num(reference)))


def _same_counts(values: ak.Array, counts: ak.Array) -> bool:
    if not isinstance(ak.type(values).content, ak.types.NumpyType):
        return False
    return bool(ak.all(values == counts))


def _is_jagged_numeric(values: ak.Array) -> bool:
    layout_type = ak.type(values).content
    return (
        isinstance(layout_type, ak.types.ListType)
        and layout_type.parameter("__array__") is None
        and isinstance(layout_type.content, ak.types.NumpyType)
    )


def _manifest_record(
    *,
    output_path: Path,
    entries: int | None,
    tree: str,
    output_format: str,
    root_classname: str,
    ctx: dict[str, Any],
    meta: dict[str, Any],
) -> dict[str, Any]:
    partition = dict(ctx.get("partition") or {})
    # Flow records the file's location, size and checksum when it stores the result.
    return {
        "kind": "root_tree",
        "name": str(meta.get("writer_name") or output_path.stem),
        "node_id": str(meta.get("node_id") or ""),
        "input_node": str(meta.get("input_node") or ""),
        "tree": tree,
        "format": output_format,
        "root_classname": root_classname,
        "dataset": str(
            ctx.get("dataset_name") or partition.get("dataset") or "dataset"
        ),
        "partition_id": partition.get("id"),
        "partition": _partition_index(partition),
        "attempt": int(ctx.get("attempt") or 0),
        "entries": entries,
    }


def _set_reference_field(result: OutputResult, name: str, value: Any) -> None:
    with suppress(AttributeError):
        setattr(result, name, value)


def _partition_index(partition: dict[str, Any]) -> int:
    part = str(partition.get("part") or "0")
    try:
        return int(part.rsplit("_", 1)[-1])
    except ValueError:
        return 0


def _normalise_target(target: Any) -> ak.Array:
    if isinstance(target, ak.Array):
        return target

    if isinstance(target, dict):
        return ak.Array(target)

    raise TypeError(
        f"root_tree writer expects an awkward.Array or dict[str, array-like], found {type(target)}"
    )


def _resolve_compression(name: str, level: int) -> Any:
    if name == "none":
        return None
    if name == "zlib":
        return uproot.ZLIB(level)
    if name == "lzma":
        return uproot.LZMA(level)
    if name == "lz4":
        return uproot.LZ4(level)
    if name == "zstd":
        return uproot.ZSTD(level)

    raise ValueError(f"Unsupported ROOT compression algorithm: {name!r}")


def _normalise_format(name: str) -> str:
    output_format = str(name).strip().lower()
    if output_format in {"rntuple", "ttree"}:
        return output_format
    raise ValueError(
        f"Unsupported ROOT output format: {name!r}. "
        "Expected one of 'rntuple' or 'ttree'."
    )


def _root_classname(output_format: str) -> str:
    if output_format == "rntuple":
        return "ROOT::RNTuple"
    return "TTree"


def _safe_len(array: ak.Array) -> int | None:
    try:
        return len(array)
    except Exception:
        return None
