"""
Output helpers for MicroStrategy scripts.

Provides standardized CSV (semicolon-delimited), Excel, and DataFrame output,
plus common data-shaping utilities used across scripts.
"""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any, Optional, Sequence, Union

import pandas as pd
from loguru import logger

# Register the project-standard CSV dialect once at import time.
# Uses semicolons to avoid conflicts with commas in MicroStrategy object names.
csv.register_dialect(
    "mstr_csv",
    delimiter=";",
    quoting=csv.QUOTE_NONNUMERIC,
    lineterminator="\n",
)


def write_csv(
    rows: Sequence[Sequence[Any]],
    columns: Sequence[str],
    path: Union[str, Path],
    *,
    mode: str = "w",
    encoding: str = "utf-8",
) -> Path:
    """
    Write rows to a semicolon-delimited CSV file.

    Args:
        rows:     Iterable of row sequences (one per record).
        columns:  Column header names.
        path:     Output file path.
        mode:     File open mode. "w" (overwrite) or "a" (append).
        encoding: File encoding. Default utf-8.

    Returns:
        Resolved Path of the written file.

    Example:
        write_csv(
            rows=[[guid, name, location], ...],
            columns=["GUID", "Name", "Location"],
            path=config.output_dir / "reports.csv",
        )
    """
    out = Path(path)
    out.parent.mkdir(parents=True, exist_ok=True)

    write_header = mode == "w" or not out.exists()

    with out.open(mode, newline="", encoding=encoding) as f:
        writer = csv.writer(f, dialect="mstr_csv")
        if write_header:
            writer.writerow(columns)
        writer.writerows(rows)

    logger.success(
        "CSV written: {path} ({count} rows)", path=out, count=len(rows)
    )
    return out


def write_excel(
    data: Union[pd.DataFrame, Sequence[Sequence[Any]]],
    path: Union[str, Path],
    *,
    columns: Optional[Sequence[str]] = None,
    sheet_name: str = "Sheet1",
    index: bool = False,
) -> Path:
    """
    Write a DataFrame or list of rows to an Excel file.

    Args:
        data:       DataFrame or list of row sequences.
        path:       Output file path (.xlsx).
        columns:    Column names — required when data is a list of rows.
        sheet_name: Excel worksheet name. Default "Sheet1".
        index:      Include DataFrame index. Default False.

    Returns:
        Resolved Path of the written file.

    Example:
        write_excel(rows, path=config.output_dir / "metrics.xlsx", columns=["GUID", "Name"])
        write_excel(df, path=config.output_dir / "metrics.xlsx")
    """
    out = Path(path)
    out.parent.mkdir(parents=True, exist_ok=True)

    if isinstance(data, pd.DataFrame):
        df = data
    else:
        if columns is None:
            raise ValueError("columns must be provided when data is a list of rows.")
        df = pd.DataFrame(data, columns=columns)

    df.to_excel(out, sheet_name=sheet_name, index=index)

    logger.success(
        "Excel written: {path} ({rows} rows, {cols} cols)",
        path=out,
        rows=len(df),
        cols=len(df.columns),
    )
    return out


def read_excel(
    path: Union[str, Path],
    sheet: Union[str, int] = 0,
    **kwargs: Any,
) -> pd.DataFrame:
    """
    Read an Excel file into a DataFrame.

    Args:
        path:   Input file path.
        sheet:  Sheet name or zero-based index. Default 0 (first sheet).
        **kwargs: Passed through to pd.read_excel().

    Returns:
        DataFrame of the sheet contents.

    Example:
        df = read_excel(xlsx_file)
        guid_list = df["Object GUID"].tolist()
    """
    src = Path(path)
    if not src.exists():
        raise FileNotFoundError(f"Excel file not found: {src}")

    df = pd.read_excel(src, sheet_name=sheet, **kwargs)
    logger.info(
        "Excel read: {path} ({rows} rows)", path=src, rows=len(df)
    )
    return df


def ancestor_chain(ancestors: list[dict]) -> list[dict]:
    """A MicroStrategy ancestors list ordered root-first.

    Entries are ordered by their "level", highest first, rather than taken in
    the order the API happened to return them — the response does not guarantee
    an order, and mstrio-py's own `Entity.location` sorts the same way
    (`sorted(self.ancestors, key=lambda x: -x["level"])`). In an ancestors list
    level 1 is the immediate parent and the highest level is the project, so
    the result starts at the project and ends at the containing folder.

    When any entry has no "level" the given order is kept, so a payload without
    the key behaves as it always did.

    Args:
        ancestors: List of ancestor dicts, each containing at least a "name"
                   key, and normally a "level" key. Entries with no "name" are
                   dropped. `None` is treated as empty.

    Returns:
        The ancestors, root first. Use it when you need the ancestor dicts
        themselves (an id, say); for a path string use `object_location`.

    Example:
        parent = ancestor_chain(info["ancestors"])[-1]   # containing folder
        top = ancestor_chain(info["ancestors"])[1]       # top-level folder
    """
    named = [a for a in (ancestors or []) if "name" in a]
    if named and all("level" in a for a in named):
        return sorted(named, key=lambda a: -a["level"])
    return named


def object_location(ancestors: list[dict], sep: str = "/") -> str:
    """
    Build a folder path string from a MicroStrategy ancestors list.

    The ancestors list is returned by the REST API when includeAncestors=true.
    The highest-level entry is the root node (the project); it is skipped and
    the rest are joined. The object's own name is not in `ancestors`, so the
    result is the folder path the object sits in, not the object's own path.

    Entries are ordered by `ancestor_chain`, which sorts by "level" rather than
    trusting the order the API returned.

    Args:
        ancestors: List of ancestor dicts, each containing at least a "name"
                   key, and normally a "level" key.
        sep:       Path separator. Defaults to "/", matching mstrio-py's
                   `Entity.location`. Pass "\\" when a folder name may itself
                   contain "/" — real folders do (e.g. "**New Reports -
                   Beginning 03/22/16"), and a "/"-joined path through one of
                   them cannot be split back into folder names.

    Returns:
        Separator-prefixed path string, e.g. "/Shared Reports/Finance".
        Just the separator when there is no folder above the object (root only,
        or no ancestors at all).

    Example:
        location = object_location(search_result["ancestors"])
        location = object_location(info["ancestors"], sep="\\")
    """
    chain = ancestor_chain(ancestors)
    if len(chain) < 2:
        return sep
    # chain[0] is the root (the project) — skip it
    return sep + sep.join(a["name"] for a in chain[1:])


def to_dataframe(data: Union[list[dict], dict]) -> pd.DataFrame:
    """
    Convert a list of dicts or a single dict to a DataFrame.

    Convenience wrapper around pd.DataFrame.from_dict / pd.DataFrame.

    Example:
        df = to_dataframe(env.list_loaded_projects(to_dictionary=True))
    """
    if isinstance(data, list):
        return pd.DataFrame(data)
    return pd.DataFrame.from_dict(data)
