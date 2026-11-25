"""ReportsDependentAttributesMetrics — for one object, find the reports that
depend on it and list the attributes and metrics on each report.

MicroStrategy Workstation script. Uses the official mstrio-py connection; no
custom libraries. Runtime inputs follow the Workstation `$`-variable pattern
(text -> quoted string on substitution). Define these in the variable panel.

Workstation requires every variable to have a value. To mark one as "unset"
(so its coded default applies), enter EMPTY or any of these placeholder tokens,
case-insensitive: '-', 'null', 'blank', 'empty'.

    $project_name   text   Project name
    $object_id      text   GUID of the object whose dependent reports to list
    $object_type    text   Type of that object: an mstrio ObjectTypes name
                           (ATTRIBUTE, METRIC, FILTER, PROMPT, FACT, TABLE,
                           REPORT_DEFINITION, ...; case-insensitive) or its
                           number (12, 4, 1, 10, 13, 15, 3, ...)
    $recursive      text   Optional. 'true' (default) also finds reports that use
                           the object indirectly (e.g. through a metric or
                           filter); 'false' = direct dependents only

Output (printed to the output panel, semicolon-delimited, copy/paste ready):

    report_id;report_name;object_type;object_id;object_name

one line per attribute or metric on each dependent report. A report that has
neither still gets one line with blank object columns, so no report is lost.
Reports that can't be read (e.g. mstrio rejects reports with consolidations)
are listed in `# ERROR` lines after the CSV block.

mstrio-py used:
    full_search(uses_object_id=, uses_object_type=, object_types=REPORT_DEFINITION)
                                     -> dependent reports
    Report(connection=, id=).attributes / .metrics
                                     -> objects on each report
"""

import csv
import io

from mstrio.connection import get_connection
from mstrio.object_management import full_search
from mstrio.project_objects.report import Report
from mstrio.types import ObjectTypes

# Workstation requires every variable to have a value. To mark an optional /
# not-applicable variable as "unset", enter EMPTY or any of these placeholder
# tokens (case-insensitive) in the panel — all collapse to the coded default:
_EMPTY_SENTINELS = {'', '-', 'null', 'blank', 'empty'}


def _blank(value, default):
    """Return `default` if `value` is unset (None / empty / a placeholder
    token from _EMPTY_SENTINELS, case-insensitive); otherwise `value`."""
    if value is None:
        return default
    if isinstance(value, str) and value.strip().lower() in _EMPTY_SENTINELS:
        return default
    return value


def _as_bool(value, default):
    value = _blank(value, None)
    if value is None:
        return default
    text = str(value).strip().lower()
    if text in ('true', 'yes', 'y', '1'):
        return True
    if text in ('false', 'no', 'n', '0'):
        return False
    raise ValueError(f'recursive must be true or false, not {value!r}.')


def _object_type(value):
    """ObjectTypes from a name (METRIC) or number (4)."""
    text = str(value).strip()
    if text.lstrip('-').isdigit():
        return ObjectTypes(int(text))
    try:
        return ObjectTypes[text.upper().replace(' ', '_')]
    except KeyError:
        raise ValueError(f'Unknown object_type {value!r}; use an ObjectTypes name '
                         f'or number, e.g. ATTRIBUTE / 12, METRIC / 4.') from None


# --- Substituted by Workstation (text -> 'quoted') --------------------------
PROJECT_NAME = _blank($project_name, None)
OBJECT_ID = _blank($object_id, None)
OBJECT_TYPE = _blank($object_type, None)
RECURSIVE = _as_bool($recursive, True)
# ----------------------------------------------------------------------------

COLUMNS = ['report_id', 'report_name', 'object_type', 'object_id', 'object_name']


def main():
    if not PROJECT_NAME:
        raise ValueError('project_name variable is required.')
    if not OBJECT_ID:
        raise ValueError('object_id variable is required.')
    if not OBJECT_TYPE:
        raise ValueError('object_type variable is required.')
    object_type = _object_type(OBJECT_TYPE)

    conn = get_connection(connectionData, project_name=PROJECT_NAME)

    dependents = full_search(
        conn,
        project=conn.project_id,
        object_types=ObjectTypes.REPORT_DEFINITION,
        uses_object_id=OBJECT_ID.strip(),
        uses_object_type=object_type,
        uses_recursive=RECURSIVE,
        to_dictionary=True,
    )
    dependents.sort(key=lambda r: (r.get('name') or '').lower())

    # Rows are buffered and printed at the end, so mstrio's per-object
    # "Report object named ..." messages don't interleave with the CSV.
    buffer = io.StringIO()
    writer = csv.writer(buffer, delimiter=';', lineterminator='\n')
    writer.writerow(COLUMNS)
    errors = []
    for found in dependents:
        try:
            report = Report(connection=conn, id=found['id'])
            objects = (report.attributes or []) + (report.metrics or [])
        except Exception as exc:  # one bad report must not stop the rest
            errors.append((found, exc))
            continue
        if not objects:
            writer.writerow([report.id, report.name, '', '', ''])
        for obj in objects:
            writer.writerow([report.id, report.name, obj.get('type'),
                             obj.get('id'), obj.get('name')])

    print(f'# Object {OBJECT_ID} ({object_type.name}), project {PROJECT_NAME}, '
          f'recursive={RECURSIVE}')
    print(f'# Dependent reports: {len(dependents)} ({len(errors)} unreadable)')
    print(buffer.getvalue().rstrip('\n'))
    for found, exc in errors:
        print(f"# ERROR {found['id']} {found.get('name')}: {exc}")


# Workstation exec()s the script as a string, so a __main__ guard is unreliable
main()
