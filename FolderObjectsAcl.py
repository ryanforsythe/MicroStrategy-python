"""
FolderObjectsAcl.py — Export the ACL of every object in a folder tree.

Walks a folder and every sub-folder under it and writes one row per ACL entry,
with the rights broken out into the columns Workstation's Advanced View shows.
Read-only: nothing is ever altered.

Output columns:
    Project_guid           – Project GUID
    Project_name           – Project name
    Object_guid            – Object GUID
    object_name            – Object name
    ObjectTypeID           – Object type (int)
    ObjectTypeDesc         – Object type name, e.g. REPORT_DEFINITION
    ObjectSubTypeID        – Object subtype (int)
    ObjectSubTypeDesc      – Object subtype name, e.g. REPORT_GRID
    ObjectLocation         – Folder path the object sits in, project name
                             and object name excluded, e.g.
                             \\Public Objects\\Reports\\AgriLabs Shared Reports
                             (backslash: a folder name can contain "/")
    HiddenFlag             – True / False
    OwnerID / OwnerName    – Object owner
    TrusteeID / TrusteeName            – Who the ACL entry is for
    TrusteeTypeID / TrusteeTypeDesc    – 34 / USER
    TrusteeSubTypeID / TrusteeSubTypeDesc – 8704 USER, 8705 USER_GROUP
    Deny                   – True when the trustee has any denial
    Inheritable            – True when any of its entries propagates to children
    RightsMask             – The granted bitmask (all grant entries OR-ed)
    DenyRightsMask         – The denied bitmask (all deny entries OR-ed)
    PermissionLabel        – Workstation's Permissions dropdown name
    AceCount               – How many raw ACL entries were merged into the row
    Browse, Read, Write, Delete, Control, Use, Execute
                           – -1 Deny / 0 Default / 1 Grant

Usage:
    python FolderObjectsAcl.py <env> --folder GUID_OR_PATH
                               [--project NAME_OR_GUID] [--format csv|json]
                               [--output-dir PATH] [--concurrency N]
                               [--exclude-hidden]

    python FolderObjectsAcl.py dev  --folder F79A4EBD4CCE5A6EFB38A8B17C0B7506
    python FolderObjectsAcl.py prod --folder "Public Objects\\Reports\\Finance" \\
                                    --project "Focus Analytics" --format json

Output: folder_objects_acl_{env}_{YYYYMMDD_HHMM}.{csv|json}

The right columns are the Workstation Advanced View columns:
    -1 = Deny      the right's bit is set on a `deny` entry
     0 = Default   the bit is NOT set, so the entry says nothing about it
     1 = Grant     the bit is set on a grant entry

A bit that is not set reads as 0 even on a Denied All entry — that is the grey
tick in Workstation, not a denial.

An object with no ACL entries still gets a row, with the trustee and rights
columns blank, so nothing disappears from the report.

One row per trustee per object, the way Workstation's ACL dialog shows it.

MicroStrategy stores a trustee's grants and denials as separate ACL entries,
and an inheritable entry separately from a non-inheritable one, so the raw ACL
repeats a trustee. Setting "Denied All" on a trustee that already had View
leaves the View grant in place and adds a denial, so the raw entries say both —
and reporting that grant on its own row reads as access the trustee does not
have. The rows are therefore merged per trustee: grants OR-ed, denials OR-ed,
and **deny wins**, which is why such a trustee comes out as Denied All.
`AceCount` shows how many raw entries went into a row.

`--raw-aces` writes the unmerged entries instead, for when the stored ACEs
themselves are the question rather than who can do what.

How the data is gathered
------------------------
Two passes, because neither call alone is enough:

  * a recursive walk of the folder tree (`GET /api/folders/{id}`) gives the
    parent of every object — search results carry no `ancestors`, and the walk
    costs one call per FOLDER rather than one per object, which is the whole
    reason it is here. (The per-object equivalent is mstrio's
    `Object(conn, id=, type=).location`, which this script falls back to.)
  * one `full_search(root=...)` gives every object's `acl` in a single call,
    which the folder listing does not return (its `acg` is the CONNECTED
    user's rights on the object, not the object's ACL).

The two are then reconciled, so a gap in either is caught rather than silently
dropped: an object the walk found but the search missed has its ACL fetched on
its own, and an object the search found but the walk missed (a hidden
sub-folder, if this server's folder listing filters those out) is added, with
its location resolved from its ancestors and its contents walked in turn.
"""

import argparse
import json
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path

from loguru import logger
from mstrio.helpers import Rights
from mstrio.object_management import full_search
from mstrio.types import ObjectSubTypes, ObjectTypes

from mstrio_core import (MstrConfig, MstrRestSession, folder_contents,
                         object_location, write_csv)
from mstrio_core.config import MstrEnvironment
from mstrio_core.search import folder_path_to_guid

# ── Constants ─────────────────────────────────────────────────────────────────

ENVS = [e.value for e in MstrEnvironment]
DEFAULT_CONCURRENCY = 10
FOLDER_TYPE = 8                 # ObjectTypes.FOLDER
# Backslash, not the "/" of mstrio's Object.location: a folder name can itself
# contain "/" — a real one is "**New Reports - Beginning 03/22/16" — and a
# "/"-joined path through it cannot be split back into folder names. The walk
# and object_location() both have to use this, so it is not a free choice.
PATH_SEP = "\\"

# The Workstation "Advanced View" columns, in the order that dialog shows them.
# USE_EXECUTE (2) is deprecated and has no column of its own; it still shows up
# in RightsMask when a server sets it.
RIGHT_COLUMNS = [
    ("Browse", Rights.BROWSE),
    ("Read", Rights.READ),
    ("Write", Rights.WRITE),
    ("Delete", Rights.DELETE),
    ("Control", Rights.CONTROL),
    ("Use", Rights.USE),
    ("Execute", Rights.EXECUTE),
]

# Masks behind the Permissions dropdown. DENIED_ALL and FULL_CONTROL share the
# same mask (255) and are told apart by the entry's `deny` flag — which is why
# mstrio's own Permissions enum is string-based rather than an IntFlag.
PERMISSION_LABELS = {69: "Consume", 197: "View", 221: "Modify"}

# Bits that are masked off before a mask is matched against a named permission.
# INHERITABLE rides in the same int on some payloads, and USE_EXECUTE (2) is
# deprecated, has no column of its own, and is set alongside the real rights by
# some servers — a real entry came back as 199, which is View (197) plus that
# bit, and would otherwise be reported as "Custom".
LABEL_IGNORED_BITS = int(Rights.INHERITABLE) | int(Rights.USE_EXECUTE)
FULL_RIGHTS = 0xFF & ~LABEL_IGNORED_BITS    # "Full Control" / "Denied All"

# Kept as two lists, not one: the blank row for an object with no ACL has to
# blank exactly the ACL half, and slicing the combined list by index would go
# quietly wrong the first time a column is added.
OBJECT_COLUMNS = [
    "Project_guid", "Project_name", "Object_guid", "object_name",
    "ObjectTypeID", "ObjectTypeDesc", "ObjectSubTypeID", "ObjectSubTypeDesc",
    "ObjectLocation", "HiddenFlag", "OwnerID", "OwnerName",
]
ACE_COLUMNS = [
    "TrusteeID", "TrusteeName", "TrusteeTypeID", "TrusteeTypeDesc",
    "TrusteeSubTypeID", "TrusteeSubTypeDesc", "Deny", "Inheritable",
    "RightsMask", "DenyRightsMask", "PermissionLabel", "AceCount",
] + [name for name, _ in RIGHT_COLUMNS]
COLUMNS = OBJECT_COLUMNS + ACE_COLUMNS

# ── Type / rights decoding ────────────────────────────────────────────────────


def _is_guid(identifier) -> bool:
    text = str(identifier or "").strip()
    return len(text) == 32 and all(c in "0123456789abcdefABCDEF" for c in text)


def _enum_name(enum_class, value) -> str:
    """The enum member's name, or the bare number when the server returns a
    value this mstrio-py build has never heard of.

    Never let an unknown type kill the export: mstrio raises ValueError when a
    value is missing from the enum, and a new or deprecated subtype showing up
    in one folder would otherwise take the whole report down.
    """
    if value is None or value == "":
        return ""
    try:
        return enum_class(int(value)).name
    except (ValueError, TypeError):
        return f"UNKNOWN_{value}"


def right_state(mask, flag, deny: bool) -> int:
    """-1 deny / 0 default / 1 grant for one right on one ACL entry.

    A bit that is NOT set means the entry says nothing about that right, which
    is the grey tick in Workstation's Advanced View, not a denial.
    """
    if not int(mask) & int(flag):
        return 0
    return -1 if deny else 1


def permission_label(mask, deny: bool) -> str:
    """The Permissions-dropdown name for a mask, or 'Custom'.

    RightsMask keeps the raw value; only the matching here ignores the bits in
    LABEL_IGNORED_BITS, none of which a named permission includes.
    """
    raw = int(mask) & 0xFF
    if raw == 0:                    # nothing set at all
        return "Default All"
    named = raw & ~LABEL_IGNORED_BITS
    if named == FULL_RIGHTS:
        return "Denied All" if deny else "Full Control"
    label = PERMISSION_LABELS.get(named)
    if label and deny:
        return f"Custom ({label} denied)"
    return label or "Custom"


# ── Walking the folder tree — the only source of each object's location ───────


def object_info(session, object_id: str, object_type) -> dict:
    """One object's full definition, ancestors and ACL included.

    Used only to fill gaps the search or the walk left, never in the main path.
    """
    response = session.get(f"/objects/{object_id}",
                           params={"type": object_type, "includeAncestors": True})
    response.raise_for_status()
    return response.json()


def ancestors_path(ancestors) -> str:
    """The folder path an object sits in, from its `ancestors` list.

    The shared helper does the work: it orders the entries by `level` (highest
    first — the API does not guarantee list order) and drops the highest, which
    is the project. The object's own name is not in `ancestors` at all, so what
    is left is exactly the folder path. For the object whose mstrio
    `Object.location` reads `/Focus Analytics/Public Objects/Reports/AgriLabs
    Shared Reports/Customer Snap Shot Supporting`, this is `\\Public
    Objects\\Reports\\AgriLabs Shared Reports` — the project name and the
    object's own name both excluded, joined with PATH_SEP rather than the "/"
    mstrio uses.
    """
    return object_location(ancestors, sep=PATH_SEP)


def walk_tree(session, root_id: str, root_path: str) -> tuple[dict, set]:
    """({object_id: record}, walked_folder_ids) for everything under root_id.

    Breadth-first over the folder tree, carrying each folder's path down to its
    children. Guards against a cycle (a folder reachable from itself) so a
    malformed tree loops forever in the metadata, not here.
    """
    records: dict[str, dict] = {}
    walked: set[str] = set()
    queue = deque([(root_id, root_path)])
    while queue:
        folder_id, folder_path = queue.popleft()
        if folder_id in walked:
            continue
        walked.add(folder_id)
        try:
            children = folder_contents(session, folder_id=folder_id)
        except Exception as exc:  # noqa: BLE001 - one unreadable folder
            logger.warning("Could not list folder {path} ({id}): {err}",
                           path=folder_path, id=folder_id, err=exc)
            continue
        for child in children:
            child_id = child.get("id")
            if not child_id:
                continue
            child["_location"] = folder_path
            records[child_id] = child
            if child.get("type") == FOLDER_TYPE:
                queue.append((child_id,
                              folder_path + PATH_SEP + str(child.get("name") or "")))
    return records, walked


# ── Collecting — the walk for locations, the search for ACLs, then reconciled ─


def search_objects(conn, project_id: str, root_id: str) -> dict:
    """{object_id: search record} under root_id. Each carries its `acl`."""
    results = full_search(conn, project=project_id, root=root_id,
                          to_dictionary=True)
    return {item["id"]: item for item in results or [] if item.get("id")}


def _fill_from_search(record: dict, item: dict) -> None:
    record["acl"] = item["acl"]
    record.setdefault("owner", item.get("owner"))
    if "hidden" in item:
        record.setdefault("hidden", item["hidden"])


def _fetch_acl(session, object_id: str, record: dict) -> bool:
    """Fetch one object's ACL on its own. True when it worked.

    An object reported with no ACL would read as "open to nobody", so a failure
    is recorded as unknown (None) rather than empty.
    """
    try:
        info = object_info(session, object_id, record.get("type"))
        record["acl"] = info.get("acl") or []
        record.setdefault("owner", info.get("owner"))
        if "hidden" in info:
            record.setdefault("hidden", info["hidden"])
        return True
    except Exception as exc:  # noqa: BLE001
        record["acl"] = None        # None, not [] — "unknown", not "empty"
        record["_acl_error"] = str(exc)
        logger.warning("Could not read the ACL of {name} ({id}): {err}",
                       name=record.get("name"), id=object_id, err=exc)
        return False


def collect(session, conn, project_id: str, root_id: str, root_path: str,
            concurrency: int = DEFAULT_CONCURRENCY) -> dict:
    """Every object under root_id, with its location and its ACL.

    The walk and the search see slightly different things, so neither is
    trusted on its own; whatever only one of them found is filled in from the
    other, and anything that had to be patched up is logged.
    """
    records, walked = walk_tree(session, root_id, root_path)
    found = search_objects(conn, project_id, root_id)
    logger.info("{walked} object(s) from the folder walk, {found} from the search",
                walked=len(records), found=len(found))

    # The search reaches objects the walk may not: a hidden sub-folder that the
    # folder listing filtered out takes its whole subtree with it. Give each
    # one a location from its own ancestors, then walk it like any other.
    for object_id, item in found.items():
        if object_id in records:
            continue
        try:
            location = ancestors_path(
                object_info(session, object_id, item.get("type")).get("ancestors"))
        except Exception as exc:  # noqa: BLE001
            logger.warning("{name} ({id}) was not found by the folder walk and "
                           "its location could not be resolved: {err}",
                           name=item.get("name"), id=object_id, err=exc)
            location = ""
        item = dict(item)
        item["_location"] = location
        records[object_id] = item
        logger.info("{name} ({id}) came from the search only, not the folder walk",
                    name=item.get("name"), id=object_id)
        if item.get("type") == FOLDER_TYPE and object_id not in walked:
            extra, _ = walk_tree(
                session, object_id,
                location.rstrip(PATH_SEP) + PATH_SEP + str(item.get("name") or ""))
            for extra_id, extra_record in extra.items():
                records.setdefault(extra_id, extra_record)

    # Fold the ACL in, and fetch the ones the search did not return.
    needs_fetch = []
    for object_id, record in records.items():
        item = found.get(object_id)
        if item is not None and "acl" in item:
            _fill_from_search(record, item)
        else:
            needs_fetch.append(object_id)

    if needs_fetch:
        logger.info("{n} object(s) need an individual ACL fetch "
                    "(not returned by the search; {c} at a time)",
                    n=len(needs_fetch), c=concurrency)
        # Plain object GETs only — the project is already set on the session,
        # and no worker touches set_project or starts a search, which is what
        # makes sharing one session across threads safe here.
        with ThreadPoolExecutor(max_workers=max(1, concurrency)) as pool:
            list(pool.map(lambda oid: _fetch_acl(session, oid, records[oid]),
                          needs_fetch))
    return records


# ── Rows ──────────────────────────────────────────────────────────────────────


def object_columns(record: dict, project_id: str, project_name: str) -> dict:
    """The object-level half of a row — identical on every ACL line."""
    owner = record.get("owner") or {}
    return {
        "Project_guid": project_id,
        "Project_name": project_name,
        "Object_guid": record.get("id", ""),
        "object_name": record.get("name", ""),
        "ObjectTypeID": record.get("type", ""),
        "ObjectTypeDesc": _enum_name(ObjectTypes, record.get("type")),
        "ObjectSubTypeID": record.get("subtype", ""),
        "ObjectSubTypeDesc": _enum_name(ObjectSubTypes, record.get("subtype")),
        "ObjectLocation": record.get("_location", ""),
        "HiddenFlag": bool(record.get("hidden", False)),
        "OwnerID": owner.get("id", ""),
        "OwnerName": owner.get("name", ""),
    }


def merge_aces(acl: list[dict]) -> list[dict]:
    """Collapse an object's ACL into one entry per trustee.

    MicroStrategy stores a trustee's grants and denials as separate ACL
    entries, and an inheritable entry separately from a non-inheritable one, so
    the raw ACL repeats a trustee. Workstation's dialog shows one row per
    trustee, and that row is what the trustee actually has — reporting a
    trustee's grant entry on its own line reads as access they do not have.

    Grants are OR-ed together, denials are OR-ed together, and the two are kept
    apart so `right_states` can apply deny-wins. Entry order does not matter.
    """
    merged: dict[str, dict] = {}
    for ace in acl:
        key = ace.get("trusteeId") or ace.get("trusteeName") or ""
        entry = merged.setdefault(key, {
            "trusteeId": ace.get("trusteeId", ""),
            "trusteeName": ace.get("trusteeName", ""),
            "trusteeType": ace.get("trusteeType", ""),
            "trusteeSubtype": ace.get("trusteeSubtype", ""),
            "grant": 0, "denied": 0, "inheritable": False, "aces": 0,
        })
        rights = int(ace.get("rights") or 0)
        if ace.get("deny"):
            entry["denied"] |= rights
        else:
            entry["grant"] |= rights
        entry["inheritable"] = entry["inheritable"] or bool(ace.get("inheritable"))
        entry["aces"] += 1
    return list(merged.values())


def right_states(grant: int, denied: int) -> list[int]:
    """-1 deny / 0 default / 1 grant per named right, deny taking precedence.

    Deny wins in a MicroStrategy ACL, which is why a trustee holding a View
    grant and a Denied All denial shows as Denied All in Workstation. A right
    in neither mask is Default — the ACL says nothing about it.
    """
    return [-1 if denied & int(flag) else (1 if grant & int(flag) else 0)
            for _, flag in RIGHT_COLUMNS]


def effective_label(grant: int, denied: int) -> str:
    """The Permissions-dropdown name for a trustee's net rights on an object."""
    blocked = denied & 0xFF & ~LABEL_IGNORED_BITS
    if blocked == FULL_RIGHTS:
        return "Denied All"
    if not blocked:
        return permission_label(grant, False)
    # Part of the grant survives the denial; label what is left of it.
    return permission_label(grant & ~denied, False) + " (partial deny)"


def ace_columns(entry: dict) -> dict:
    """The ACL half of a row: one trustee's effective rights on one object."""
    grant, denied = int(entry["grant"]), int(entry["denied"])
    row = {
        "TrusteeID": entry.get("trusteeId", ""),
        "TrusteeName": entry.get("trusteeName", ""),
        "TrusteeTypeID": entry.get("trusteeType", ""),
        "TrusteeTypeDesc": _enum_name(ObjectTypes, entry.get("trusteeType")),
        "TrusteeSubTypeID": entry.get("trusteeSubtype", ""),
        "TrusteeSubTypeDesc": _enum_name(ObjectSubTypes, entry.get("trusteeSubtype")),
        "Deny": bool(denied),
        "Inheritable": bool(entry.get("inheritable")),
        "RightsMask": grant,
        "DenyRightsMask": denied,
        "PermissionLabel": effective_label(grant, denied),
        "AceCount": entry.get("aces", 1),
    }
    row.update(zip((name for name, _ in RIGHT_COLUMNS),
                   right_states(grant, denied)))
    return row


def raw_ace_columns(ace: dict) -> dict:
    """One row per raw ACL entry, for --raw-aces: no merging, no deny-wins."""
    deny = bool(ace.get("deny"))
    mask = int(ace.get("rights") or 0)
    return ace_columns({
        "trusteeId": ace.get("trusteeId", ""),
        "trusteeName": ace.get("trusteeName", ""),
        "trusteeType": ace.get("trusteeType", ""),
        "trusteeSubtype": ace.get("trusteeSubtype", ""),
        "grant": 0 if deny else mask,
        "denied": mask if deny else 0,
        "inheritable": bool(ace.get("inheritable")),
        "aces": 1,
    })


def blank_ace_columns(note: str) -> dict:
    """A row for an object that has no ACL entries, or whose ACL failed."""
    row = {key: "" for key in ACE_COLUMNS}
    row["TrusteeName"] = note
    return row


def build_rows(records: dict, project_id: str, project_name: str,
               include_hidden: bool = True,
               raw_aces: bool = False) -> list[dict]:
    rows: list[dict] = []
    skipped = 0
    for record in sorted(records.values(),
                         key=lambda r: ((r.get("_location") or "").lower(),
                                        (r.get("name") or "").lower())):
        if not include_hidden and record.get("hidden"):
            skipped += 1
            continue
        base = object_columns(record, project_id, project_name)
        acl = record.get("acl")
        if acl is None:
            rows.append({**base, **blank_ace_columns(
                f'# ACL UNREADABLE: {record.get("_acl_error", "")}')})
        elif not acl:
            rows.append({**base, **blank_ace_columns("# NO ACL ENTRIES")})
        elif raw_aces:
            rows.extend({**base, **raw_ace_columns(ace)} for ace in acl)
        else:
            rows.extend({**base, **ace_columns(entry)}
                        for entry in merge_aces(acl))
    if skipped:
        logger.info("{n} hidden object(s) left out", n=skipped)
    return rows


# ── Main ──────────────────────────────────────────────────────────────────────


def resolve_folder(session, folder: str) -> str:
    """A folder GUID from either a GUID or a backslash path."""
    if _is_guid(folder):
        return folder.strip()
    guid = folder_path_to_guid(session, folder)
    logger.info("Folder path {path} resolved to {guid}", path=folder, guid=guid)
    return guid


def main(env: str, folder: str, project: str | None = None,
         output_format: str = "csv", output_dir: Path | None = None,
         include_hidden: bool = True, raw_aces: bool = False,
         concurrency: int = DEFAULT_CONCURRENCY) -> list[dict]:
    """Export the ACL of every object under `folder`.

    Args:
        env:            Environment to connect to ("dev", "qa", or "prod").
        folder:         Folder GUID, or a backslash path within the project.
        project:        Project name or GUID. Defaults to the configured one.
        output_format:  "csv" (semicolon-delimited) or "json".
        output_dir:     Directory for the output file. Defaults to
                        MstrConfig.output_dir (MSTR_OUTPUT_DIR, c:/tmp).
        include_hidden: False leaves hidden objects out of the file.
        raw_aces:       True writes one row per raw ACL entry instead of one
                        per trustee — no merging and no deny-wins.
        concurrency:    Parallel per-object ACL fetches (default 10).
    """
    config = MstrConfig(environment=MstrEnvironment(env))
    filename = (f"folder_objects_acl_{env}_{datetime.now():%Y%m%d_%H%M}"
                f".{output_format}")
    out_path = Path(output_dir or config.output_dir) / filename
    out_path.parent.mkdir(parents=True, exist_ok=True)

    with MstrRestSession(config) as session:
        target = project or config.project_id or config.project_name
        if not target:
            raise ValueError(
                "No project given — pass --project, or set MSTR_PROJECT_ID / "
                "MSTR_PROJECT_NAME for this environment.")
        # GET /api/projects/{id_or_name} takes either, and answers with both,
        # so one call covers --project in whichever form it was given.
        response = session.get(f"/projects/{target}", scope="server")
        response.raise_for_status()
        project = response.json()
        project_id = session.set_project(project_id=project["id"])
        project_name = project.get("name", target)

        conn = session.mstrio_conn
        folder_id = resolve_folder(session, folder)

        root = object_info(session, folder_id, FOLDER_TYPE)
        root_path = (ancestors_path(root.get("ancestors")).rstrip(PATH_SEP)
                     + PATH_SEP + root.get("name", ""))
        logger.info("Project {name} ({id})", name=project_name, id=project_id)
        logger.info("Folder  {path} ({id})", path=root_path, id=folder_id)

        records = collect(session, conn, project_id, folder_id, root_path,
                          concurrency)

    rows = build_rows(records, project_id, project_name, include_hidden,
                      raw_aces)
    objects = len({row["Object_guid"] for row in rows})

    if output_format == "json":
        out_path.write_text(json.dumps(rows, indent=2, default=str),
                            encoding="utf-8")
    else:
        write_csv([[row[column] for column in COLUMNS] for row in rows],
                  columns=COLUMNS, path=out_path)
    logger.success("Exported {n} ACL line(s) across {objects} object(s) → {path}",
                   n=len(rows), objects=objects, path=out_path)
    return rows


# ── CLI ───────────────────────────────────────────────────────────────────────


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Export the ACL of every object in a folder and its "
                    "sub-folders.")
    parser.add_argument("env", choices=ENVS, help="Environment to read from.")
    parser.add_argument("--folder", required=True, metavar="GUID_OR_PATH",
                        help="Folder GUID, or a backslash path such as "
                             r'"Public Objects\Reports\Finance".')
    parser.add_argument("--project", default=None, metavar="NAME_OR_GUID",
                        help="Project to read (default: MSTR_PROJECT_ID / "
                             "MSTR_PROJECT_NAME).")
    parser.add_argument("--format", dest="output_format", default="csv",
                        choices=["csv", "json"],
                        help="Output format (default: csv, semicolon-delimited).")
    parser.add_argument("--output-dir", type=Path, default=None, metavar="PATH",
                        help="Output directory (default: MSTR_OUTPUT_DIR or c:/tmp).")
    parser.add_argument("--exclude-hidden", action="store_true",
                        help="Leave hidden objects out (default: include them, "
                             "flagged in HiddenFlag).")
    parser.add_argument("--raw-aces", action="store_true",
                        help="One row per raw ACL entry instead of one per "
                             "trustee. The default merges a trustee's entries "
                             "the way Workstation's dialog does (deny wins), "
                             "so a stale grant left behind by a Denied All is "
                             "not reported as access.")
    parser.add_argument("--concurrency", type=int, default=DEFAULT_CONCURRENCY,
                        metavar="N",
                        help=f"Parallel per-object ACL fetches "
                             f"(default: {DEFAULT_CONCURRENCY}).")

    args = parser.parse_args()
    main(env=args.env, folder=args.folder, project=args.project,
         output_format=args.output_format, output_dir=args.output_dir,
         include_hidden=not args.exclude_hidden, raw_aces=args.raw_aces,
         concurrency=args.concurrency)
