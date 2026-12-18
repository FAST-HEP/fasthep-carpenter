"""Branch names and compressed sizes of one ROOT file, for the branch-sets report."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import uproot


@dataclass(frozen=True, slots=True)
class BranchInfo:
    name: str
    compressed_bytes: int
    uncompressed_bytes: int


def read_branch_info(path: str, tree: str) -> dict[str, BranchInfo]:
    """The top-level branches (fields of an RNTuple) of ``tree`` in ``path``, with their sizes.

    Reads only the metadata of the file; local paths and the remote URIs uproot opens both work.
    """
    with uproot.open(path) as fin:
        try:
            obj = fin[tree]
        except KeyError as exc:
            raise KeyError(
                f"{path} has no tree {tree!r}; it holds {fin.keys()}"
            ) from exc
        if hasattr(obj, "column_records"):
            return _rntuple_info(obj)
        return {
            name: BranchInfo(name, int(b.compressed_bytes), int(b.uncompressed_bytes))
            for name, b in obj.items(recursive=False)
        }


def _rntuple_info(ntuple: Any) -> dict[str, BranchInfo]:
    fields = list(ntuple.field_records)
    top = [_top_level(fields, i) for i in range(len(fields))]
    compressed = [0] * len(fields)
    uncompressed = [0] * len(fields)
    columns = list(ntuple.column_records)
    for cluster in _flat(ntuple.page_link_list):
        for column, column_pages in zip(columns, cluster, strict=False):
            owner = top[column.field_id]
            for page in column_pages.pages:
                compressed[owner] += int(page.locator.num_bytes)
                uncompressed[owner] += int(page.num_elements) * int(column.nbits) // 8
    return {
        fields[i].field_name: BranchInfo(
            fields[i].field_name, compressed[i], uncompressed[i]
        )
        for i in range(len(fields))
        if top[i] == i
    }


def _top_level(fields: list[Any], index: int) -> int:
    while fields[index].parent_field_id != index:
        index = fields[index].parent_field_id
    return index


def _flat(page_links: list[Any]) -> list[list[Any]]:
    """The per-cluster lists of column pages, whatever the nesting depth of the page link list."""
    if page_links and hasattr(page_links[0], "pages"):
        return [page_links]
    clusters: list[list[Any]] = []
    for item in page_links:
        clusters.extend(_flat(item))
    return clusters
