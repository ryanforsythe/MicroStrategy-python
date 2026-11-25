# Remove every group membership from disabled users. DRY-RUN unless apply = true.
"""DisabledUsersGroupRemove_Workstation — strip all user group memberships from
disabled users, leaving them only in Everyone.

MicroStrategy Workstation script. Uses the official mstrio-py connection
(`connectionData`, injected by the host); no custom libraries.

What it does
------------
For every DISABLED user in the environment, removes the user from each user
group it is a DIRECT member of, except Everyone (every user is implicitly in
Everyone and it cannot be removed). Inherited membership goes with it: once the
direct parents are gone, the user no longer inherits their parent groups.
Enabled users are never touched.

Safety
------
  * DRY-RUN by default: lists each disabled user and the groups it WOULD be
    removed from. Set apply to true to commit.
  * The connected (running) user is never touched.
  * Each user is independent — a failure is reported and the rest continue.
  * After removal the user is re-read and any group still present is reported
    as `not removed`.

Workstation requires every variable to have a value. To mark one as "unset"
(so its coded default applies), enter EMPTY or any of these placeholder tokens,
case-insensitive: '-', 'null', 'blank', 'empty'.

Inputs
------
    $apply        text   Optional. true / 1 / yes to remove memberships.
                         Blank = DRY-RUN.
    $concurrency  text   Optional. Parallel user fetches/updates (default 10).

mstrio-py used:
    list_users(conn, enabled=False)       -> disabled users (server-side filter)
    User(conn, id=).memberships           -> direct parent groups
    User.remove_from_user_groups([ids])   -> remove memberships
"""

from concurrent.futures import ThreadPoolExecutor, as_completed

from mstrio.connection import get_connection
from mstrio.users_and_groups import User, list_users

_EMPTY_SENTINELS = {'', '-', 'null', 'blank', 'empty'}


def _blank(value, default=None):
    """Return `default` if `value` is unset (None / empty / a placeholder
    token from _EMPTY_SENTINELS, case-insensitive); otherwise `value`."""
    if value is None:
        return default
    if isinstance(value, str) and value.strip().lower() in _EMPTY_SENTINELS:
        return default
    return value


# --- Substituted by Workstation (text -> 'quoted') --------------------------
APPLY = _blank($apply, False)              # noqa: F821 - injected by Workstation
CONCURRENCY = _blank($concurrency, 10)     # noqa: F821 - injected by Workstation
# ----------------------------------------------------------------------------

# Everyone: implicit for every user, cannot be removed. Matched by GUID or name.
EVERYONE_ID = 'C82C6B1011D2894CC0009D9F29718E4F'
EVERYONE_NAME = 'everyone'

BREAK = '-' * 70


def _as_bool(value, default=False):
    if isinstance(value, bool):
        return value
    if value is None:
        return default
    return str(value).strip().lower() in ('true', '1', 'yes', 'y')


def _as_int(value, default):
    try:
        return max(1, int(str(value).strip()))
    except (TypeError, ValueError):
        return default


def _is_everyone(group):
    return (group.get('id') or '').upper() == EVERYONE_ID or \
        (group.get('name') or '').strip().lower() == EVERYONE_NAME


def _removable_groups(user):
    """Direct parent groups of the user, Everyone excluded, sorted by name."""
    groups = [g for g in (user.memberships or []) if not _is_everyone(g)]
    return sorted(groups, key=lambda g: (g.get('name') or '').lower())


def _process_user(conn, user_id, apply):
    """Fetch one disabled user and (if apply) remove its group memberships.

    Returns a result dict: login, name, id, groups, status, details.
    """
    result = {'id': user_id, 'login': '', 'name': '', 'groups': [],
              'status': '', 'details': ''}
    try:
        user = User(conn, id=user_id)
        result['login'], result['name'] = user.username, user.name
        groups = _removable_groups(user)
        result['groups'] = groups
        if not groups:
            result['status'] = 'only Everyone'
            return result
        if not apply:
            result['status'] = 'dry-run'
            return result

        user.remove_from_user_groups([g['id'] for g in groups])

        # Re-read and verify every removed group is gone.
        remaining = _removable_groups(User(conn, id=user_id))
        if remaining:
            result['status'] = 'not removed'
            result['details'] = 'still in: ' + ', '.join(g['name'] for g in remaining)
        else:
            result['status'] = 'removed'
    except Exception as exc:  # noqa: BLE001 - report and continue with the rest
        result['status'] = 'error'
        result['details'] = f'{type(exc).__name__}: {exc}'
    return result


def main():
    apply = _as_bool(APPLY)
    concurrency = _as_int(CONCURRENCY, 10)
    mode = 'APPLY' if apply else 'DRY-RUN (set apply=true to commit)'

    conn = get_connection(connectionData)  # noqa: F821 - injected by Workstation
    self_login = (getattr(conn, 'username', '') or '').strip().lower()

    disabled = [u for u in list_users(conn, enabled=False)
                if (u.username or '').strip().lower() != self_login]
    print(f'=== DisabledUsersGroupRemove [{mode}] ===')
    print(f'Disabled users: {len(disabled)}   concurrency: {concurrency}')
    print(BREAK)

    results = []
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        futures = [pool.submit(_process_user, conn, u.id, apply) for u in disabled]
        for future in as_completed(futures):
            results.append(future.result())
    results.sort(key=lambda r: (r['login'] or r['id']).lower())

    for r in results:
        if r['status'] == 'only Everyone':
            continue
        print(f'{r["status"]:<12} {r["name"]} ({r["login"]})  [{r["id"]}]')
        for g in r['groups']:
            print(f'{"":<14}- {g.get("name")}  [{g.get("id")}]')
        if r['details']:
            print(f'{"":<14}{r["details"]}')

    counts = {}
    for r in results:
        counts[r['status']] = counts.get(r['status'], 0) + 1
    memberships = sum(len(r['groups']) for r in results
                      if r['status'] in ('dry-run', 'removed', 'not removed'))
    print(BREAK)
    print(f'Users: {len(results)}  ' + '  '.join(f'{k}: {v}' for k, v in sorted(counts.items())))
    verb = 'removed' if apply else 'to remove'
    print(f'Group memberships {verb}: {memberships}')
    if counts.get('error') or counts.get('not removed'):
        raise RuntimeError('Some users were not fully processed — see the list above.')


# Workstation exec()s the script as a string, so a __main__ guard is unreliable
main()
