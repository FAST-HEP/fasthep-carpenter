"""Branch sets per stage with the schema and sizes of one representative input file.

Flow lists what the compiled workflows read and write (``hepflow.workflow_fields``); this module
adds what the input file has and what the unused branches cost. Consumed by the ``fasthep branches``
command of fasthep-cli.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from hepflow.workflow_fields import (
    FieldSetReport,
    Finding,
    StageFields,
    compare_workflow_fields,
)

from fasthep_carpenter.branch_schema import BranchInfo, read_branch_info


@dataclass(frozen=True, slots=True)
class EnrichedReport:
    report: FieldSetReport
    input_file: str
    tree: str
    schema: dict[str, BranchInfo]
    available: tuple[str, ...]
    unused_bytes: int
    unmeasured_unused: tuple[str, ...]


def branch_report(
    producer: str | Path,
    consumers: Sequence[str | Path],
    *,
    file: str | None = None,
) -> EnrichedReport:
    """Compare ``producer`` with ``consumers`` and measure the input file.

    The input file is the first file of the producer's source, or ``file``. ``available`` lists the
    branches the file has that the producer neither reads nor writes. ``unused_bytes`` sums the
    compressed size of the unused branches the file has; the others (derived ones) are in
    ``unmeasured_unused``.
    """
    report = compare_workflow_fields(producer, consumers)
    source = _input_source(report.producer)
    input_file = file or source.files[0]
    try:
        schema = read_branch_info(input_file, source.table or "")
    except OSError as exc:
        msg = f"cannot read the schema from {input_file}: {exc}; pass --file with a readable copy"
        raise ValueError(msg) from exc
    unused = sorted({f.field for f in report.findings if f.kind == "unused"})
    measured = [name for name in unused if name in schema]
    touched = set(source.required) | {
        name for w in report.producer.writers for name in w.produced
    }
    return EnrichedReport(
        report=report,
        input_file=input_file,
        tree=source.table or "",
        schema=schema,
        available=tuple(sorted(set(schema) - touched)),
        unused_bytes=sum(schema[name].compressed_bytes for name in measured),
        unmeasured_unused=tuple(name for name in unused if name not in schema),
    )


def _input_source(producer: StageFields) -> Any:
    for source in producer.sources:
        if source.files and source.table:
            return source
    raise ValueError(
        f"{producer.workflow} has no source with input files and a tree to read the schema from; "
        "pass --file"
    )


def report_to_dict(enriched: EnrichedReport) -> dict[str, Any]:
    """The report as plain data: JSON-compatible, with sets as sorted lists."""
    report = enriched.report
    return {
        "producer": _stage(report.producer),
        "consumers": [_stage(stage) for stage in report.consumers],
        "findings": [_finding(finding) for finding in report.findings],
        "input_file": enriched.input_file,
        "tree": enriched.tree,
        "available": list(enriched.available),
        "unused_compressed_bytes": enriched.unused_bytes,
        "unused_unmeasured": list(enriched.unmeasured_unused),
        "sizes": {
            name: {
                "compressed": b.compressed_bytes,
                "uncompressed": b.uncompressed_bytes,
            }
            for name, b in sorted(enriched.schema.items())
        },
    }


def _finding(finding: Finding) -> dict[str, Any]:
    """A finding as plain data; flow's ``field`` is a ROOT branch here."""
    data = asdict(finding)
    return {("branch" if key == "field" else key): value for key, value in data.items()}


def _stage(stage: StageFields) -> dict[str, Any]:
    return {
        "workflow": stage.workflow,
        "sources": [
            {
                "source": s.source,
                "tree": s.table,
                "files": list(s.files),
                "required": sorted(s.required),
                "patterns": sorted(s.wildcards),
            }
            for s in stage.sources
        ],
        "writers": [
            {
                "node": w.node_id,
                "path": w.claim,
                "tree": w.table,
                "produced": sorted(w.produced),
                "patterns": sorted(w.unknown),
            }
            for w in stage.writers
        ],
    }
