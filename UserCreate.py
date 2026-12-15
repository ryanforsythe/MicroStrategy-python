"""
UserCreate.py — Create MicroStrategy users from a CSV or Excel file.

The creating counterpart to UserUpdate.py: the same input columns, plus a
`groups` column, and a generated password when none is given.

Columns (a blank cell means "let the server decide"):
    login                  → User.username               REQUIRED
    name                   → User.full_name              defaults to the login
    groups                 → user groups to join, comma- or semicolon-separated,
                             matched by name (CASE-INSENSITIVE) or by 32-hex GUID
    status                 → User.enabled      (Enabled/Disabled, true/false, 1/0)
    email                  → the user's DEFAULT email address
    standard_auth_enabled  → User.standard_auth (true/false)
    trusted_auth           → User.trust_id
    description            → User.description
    password               → User.password  — GENERATED when the cell is empty
    require_new_password   → User.require_new_password (true/false) — whether the
                             user must choose a new password at next login

Accepted column names (case-insensitive, spaces/underscores ignored):
    login                 login, username, user_login, id
    name                  name, full_name, display_name
    groups                groups, group, user_groups, user_group, memberships
    status                status, enabled
    email                 email, email_address, default_email_address
    standard auth         standard_auth_enabled, standard_auth
    trusted auth          trusted_auth, trust_id
    description           description
    password              password, new_password
    require new password  require_new_password, require_password_change

Usage:
    python UserCreate.py <env> --input PATH [--apply] [--concurrency N]
                               [--output-dir PATH] [--allow-missing-groups]
                               [--no-password-file]

    python UserCreate.py dev  --input c:/tmp/newusers.xlsx         # dry run
    python UserCreate.py prod --input c:/tmp/newusers.csv --apply

Dry run (the default) resolves every login and group name, reports exactly what
it would create, and writes nothing to the server. With --apply each user is
created, then re-read and verified — including every group membership.

A login that already exists is reported as `exists` and skipped; this script
never alters an existing user (that is UserUpdate.py's job). A login appearing
twice in the input file fails both rows rather than guessing.

Groups:
    Every group name in the file is resolved ONCE, before anything is created,
    against a single list_user_groups index. A name that matches no group, or
    more than one, is an error and the user is NOT created — a user created
    without their groups has no access and looks successful. Pass
    --allow-missing-groups to create anyway with whichever groups did resolve.
    Memberships go in the create call itself; any that the server does not
    report afterwards are retried one group at a time, serially (two threads
    PATCHing one group is what corrupts a member list).

Passwords:
    * An empty password cell gets a generated one: a random length of 10-16
      characters with at least one lower-case letter, one upper-case letter, one
      digit and one special from `!#$%&*+-=?@^_`, built with `secrets`. That
      special set deliberately leaves out quotes, semicolons, commas, spaces and
      backslashes, so the value survives a semicolon CSV, a shell and JSON
      without escaping.
    * Generated passwords are written to their OWN file,
      user_create_passwords_{env}_{YYYYMMDD_HHMM}.csv, next to the results —
      never into the results CSV, where they are masked as `********`. Hand them
      out and then DELETE that file; it is a credentials file. --no-password-file
      skips it (for environments where nobody logs in with a password).
    * `require_new_password` defaults to the server's own default (true), so a
      generated password is a one-time value the user replaces at first login.
    * Only standard authentication consumes a password. A user created for SAML
      or LDAP ignores it, and one created with standard_auth=false keeps the
      password on the account but cannot log in with it.
    * A password supplied in the input file is in PLAIN TEXT — keep that file out
      of source control and delete it after the run. The script warns when it
      sees one.

This script does NOT apply UserSync.py's enforcement rules (standard_auth=False
for everyone, trust_id from an `@` login, password_modifiable=False off-domain).
It creates what the file asks for; use UserSync.py when you want those policies.
"""

import argparse
import csv
import secrets
import string
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path

from loguru import logger
from mstrio.users_and_groups import User, UserGroup, list_user_groups, list_users

from mstrio_core import MstrConfig, get_mstrio_connection, read_excel, write_csv
from mstrio_core.config import MstrEnvironment

# ── Constants ─────────────────────────────────────────────────────────────────

ENVS = [e.value for e in MstrEnvironment]
DEFAULT_CONCURRENCY = 10
# "Generic Email - Altus" — the device a new default email address is attached
# to. Passed explicitly so User.create does not fall back to searching with
# list_devices(), which raises on an unknown DeviceType (e.g. 'gcs').
GENERIC_EMAIL_DEVICE_ID = "4F549AE14DD30180A9C7A8AF57E6D08D"

COLUMNS = ["row", "login", "user_guid", "full_name", "field", "value",
           "status", "details"]
PASSWORD_COLUMNS = ["login", "user_guid", "password", "note"]
# Stands in for a password everywhere it would otherwise be written or logged.
SECRET_MASK = "********"
# Fields whose cell is true/false rather than free text.
BOOL_FIELDS = {"status", "standard_auth", "require_new_password"}

PASSWORD_MIN_LENGTH = 10
PASSWORD_MAX_LENGTH = 16
# No quotes, semicolons, commas, spaces or backslashes: the value has to survive
# a semicolon-delimited CSV, a shell command line and JSON without escaping.
PASSWORD_SPECIALS = "!#$%&*+-=?@^_"

# Input column aliases → canonical field name.
ALIASES = {
    "login": "login", "username": "login", "userlogin": "login", "id": "login",
    "name": "name", "fullname": "name", "displayname": "name",
    "groups": "groups", "group": "groups", "usergroups": "groups",
    "usergroup": "groups", "memberships": "groups",
    "status": "status", "enabled": "status",
    "email": "email", "emailaddress": "email", "defaultemailaddress": "email",
    "standardauthenabled": "standard_auth", "standardauth": "standard_auth",
    "trustedauth": "trusted_auth", "trustid": "trusted_auth",
    "description": "description",
    "password": "password", "newpassword": "password",
    "requirenewpassword": "require_new_password",
    "requirepasswordchange": "require_new_password",
}
# Canonical field name → User.create() keyword. `name` is deliberately absent:
# full_name is computed as `row.get("name") or login` and passed to create()
# explicitly, so routing it through here too would pass it twice.
CREATE_FIELDS = {
    "status": "enabled",
    "standard_auth": "standard_auth",
    "trusted_auth": "trust_id",
    "description": "description",
    "require_new_password": "require_new_password",
}


# ── Input ─────────────────────────────────────────────────────────────────────


def _key(name: str) -> str:
    """Normalize a header: 'Standard Auth Enabled' → 'standardauthenabled'."""
    return "".join(ch for ch in str(name).lower() if ch.isalnum())


def read_input(path: Path) -> list[dict]:
    """Rows from a CSV or Excel file, keyed by canonical field name.

    Unknown columns are ignored; blank cells are dropped so they read as "let
    the server decide" rather than "set it to empty".
    """
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(f"Input file not found: {path}")

    if path.suffix.lower() in (".xlsx", ".xlsm", ".xls"):
        frame = read_excel(path)
        raw_rows = frame.to_dict(orient="records")
    else:
        text = path.read_text(encoding="utf-8-sig")
        first = text.splitlines()[0] if text.splitlines() else ""
        delimiter = ";" if first.count(";") > first.count(",") else ","
        raw_rows = list(csv.DictReader(text.splitlines(), delimiter=delimiter))

    rows = []
    for number, raw in enumerate(raw_rows, start=2):      # row 1 is the header
        row = {"row": number}
        for header, value in (raw or {}).items():
            field = ALIASES.get(_key(header))
            if not field:
                continue
            text_value = "" if value is None else str(value).strip()
            if text_value and text_value.lower() != "nan":
                row[field] = text_value
        if len(row) > 1:
            rows.append(row)
    return rows


def _as_bool(value, field: str) -> bool:
    text = str(value).strip().lower()
    if text in ("true", "yes", "y", "1", "enabled", "enable"):
        return True
    if text in ("false", "no", "n", "0", "disabled", "disable"):
        return False
    raise ValueError(
        f"{field} must be true/false (or Enabled/Disabled), not {value!r}")


def split_groups(value) -> list[str]:
    """['Finance', 'Sales'] from 'Finance, Sales' or 'Finance;Sales'.

    Order is kept and repeats are dropped, so a group listed twice is joined
    once and the report stays in the file's own order.
    """
    if not value:
        return []
    names, seen = [], set()
    for chunk in str(value).replace(";", ",").split(","):
        name = chunk.strip()
        if name and name.lower() not in seen:
            seen.add(name.lower())
            names.append(name)
    return names


def _is_guid(text) -> bool:
    text = str(text or "").strip()
    return len(text) == 32 and all(c in string.hexdigits for c in text)


# ── Passwords ─────────────────────────────────────────────────────────────────


def generate_password() -> str:
    """A random password of 10-16 characters, from `secrets`.

    Guarantees one lower-case letter, one upper-case letter, one digit and one
    special character, because a password that misses a class the server's
    policy requires is rejected at create time — and the row would then fail for
    a reason that looks like something else.
    """
    length = PASSWORD_MIN_LENGTH + secrets.randbelow(
        PASSWORD_MAX_LENGTH - PASSWORD_MIN_LENGTH + 1)
    pools = (string.ascii_lowercase, string.ascii_uppercase, string.digits,
             PASSWORD_SPECIALS)
    characters = [secrets.choice(pool) for pool in pools]
    everything = "".join(pools)
    characters += [secrets.choice(everything)
                   for _ in range(length - len(characters))]
    # A cryptographically secure shuffle; random.shuffle is not one.
    for i in range(len(characters) - 1, 0, -1):
        j = secrets.randbelow(i + 1)
        characters[i], characters[j] = characters[j], characters[i]
    return "".join(characters)


def _scrub(text, secret) -> str:
    """A message with any occurrence of `secret` masked out.

    Server errors quote what they were given often enough that a rejected
    password could otherwise land in the results CSV or the log.
    """
    message = str(text)
    return message.replace(str(secret), SECRET_MASK) if secret else message


# ── Environment lookups ───────────────────────────────────────────────────────


def login_index(conn) -> dict[str, list[str]]:
    """{lowercased login: [user guid, ...]} for the whole environment.

    A list, not a single id, so a login that already exists more than once is
    reported rather than quietly resolved to whichever came back first.
    """
    index: dict[str, list[str]] = {}
    for user in list_users(conn):
        login = (getattr(user, "username", "") or "").strip().lower()
        if login:
            index.setdefault(login, []).append(user.id)
    return index


def group_index(conn) -> dict[str, list[str]]:
    """{lowercased group name: [group guid, ...]} plus {guid: [guid]}.

    Group names are matched case-insensitively, and the GUIDs are indexed too so
    the `groups` column accepts either form.
    """
    index: dict[str, list[str]] = {}
    for group in list_user_groups(conn):
        name = (getattr(group, "name", "") or "").strip().lower()
        if name:
            index.setdefault(name, []).append(group.id)
        index.setdefault(group.id.lower(), []).append(group.id)
    return index


def resolve_groups(names: list[str], index: dict[str, list[str]]) -> tuple:
    """(resolved, problems) — resolved is [(name, guid)], in the file's order.

    A name matching no group or several is a problem, never a guess: picking one
    of two same-named groups would hand out the wrong access silently.
    """
    resolved, problems = [], []
    for name in names:
        matches = index.get(name.strip().lower(), [])
        if len(matches) == 1:
            resolved.append((name, matches[0]))
        elif not matches:
            problems.append((name, f"no user group named {name!r}"
                                   + (" (looks like a GUID, but no group has it)"
                                      if _is_guid(name) else "")))
        else:
            problems.append((name, f"{len(matches)} user groups are named "
                                   f"{name!r}: {', '.join(matches)} — use the "
                                   f"group GUID instead"))
    return resolved, problems


def default_email(user) -> str:
    """The user's DEFAULT email address, or "" when there isn't one.

    Not simply the first address: a user can hold file and FTP addresses too,
    and the first one back is not necessarily the default email.
    """
    for address in getattr(user, "addresses", None) or []:
        if isinstance(address, dict):
            delivery = str(address.get("deliveryType", ""))
            is_default = bool(address.get("isDefault"))
            physical = address.get("physicalAddress")
        else:
            raw = getattr(address, "delivery_type", "")
            delivery = str(getattr(raw, "value", raw) or "")
            is_default = bool(getattr(address, "is_default", False))
            physical = getattr(address, "physical_address", None)
        if is_default and "email" in delivery.lower():
            return physical or ""
    return ""


def memberships_of(user) -> set[str]:
    """The GUIDs of the groups a user belongs to (mstrio gives dicts or objects)."""
    out = set()
    for membership in getattr(user, "memberships", None) or []:
        gid = (membership.get("id") if isinstance(membership, dict)
               else getattr(membership, "id", None))
        if gid:
            out.add(gid)
    return out


# ── One row ───────────────────────────────────────────────────────────────────


def build_kwargs(row: dict) -> dict:
    """The User.create() keywords this row asks for.

    `username`, `full_name`, `memberships` and the email pair are passed
    separately by the caller and never appear here.
    """
    kwargs = {}
    for field, keyword in CREATE_FIELDS.items():
        raw = row.get(field)
        if raw is None:
            continue
        kwargs[keyword] = _as_bool(raw, field) if field in BOOL_FIELDS else raw
    return kwargs


def process(conn, row: dict, logins: dict[str, list[str]],
            groups: dict[str, list[str]], do_apply: bool,
            allow_missing_groups: bool, duplicates: set[str]) -> tuple:
    """(result rows, generated-password row or None, retries) for one row.

    `retries` is [(group_id, user_id, row)] — the row objects are the very lists
    that go into the results, so retry_memberships updates them in place.
    """
    login = (row.get("login") or "").strip()
    full_name = row.get("name") or login
    notes = []

    def result(field, value, status, details="", guid=""):
        return [row["row"], login, guid, full_name, field, value, status, details]

    if not login:
        return [result("user", "", "error", "row has no login")], None, []

    if login.lower() in duplicates:
        return [result("user", login, "error",
                       "this login appears more than once in the input file")], None, []

    existing = logins.get(login.lower(), [])
    if existing:
        return [result("user", login, "exists",
                       f"login {login!r} already exists ({existing[0]}) — "
                       f"UserCreate never alters an existing user",
                       guid=existing[0])], None, []

    if not row.get("name"):
        notes.append("full_name defaulted to the login")

    try:
        kwargs = build_kwargs(row)
    except ValueError as exc:
        return [result("user", login, "error", str(exc))], None, []

    wanted_groups, group_problems = resolve_groups(
        split_groups(row.get("groups")), groups)
    rows = []
    if group_problems and not allow_missing_groups:
        rows.append(result("user", login, "error",
                           "not created: " + group_problems[0][1]))
        rows += [result("group", name, "error", detail)
                 for name, detail in group_problems]
        return rows, None, []

    password = row.get("password")
    generated = password is None
    if generated:
        password = generate_password()
        notes.append(f"password generated ({len(password)} characters)")

    email = row.get("email")

    if not do_apply:
        rows.append(result("user", login, "dry run", "; ".join(notes)))
        rows.append(result("password", SECRET_MASK, "dry run",
                           "would be generated" if generated
                           else "from the input file"))
        if email:
            rows.append(result("email", email, "dry run",
                               "set as the default email address"))
        rows += [result("group", name, "dry run", guid)
                 for name, guid in wanted_groups]
        rows += [result("group", name, "error", detail)
                 for name, detail in group_problems]
        return rows, None, []

    # ── create ────────────────────────────────────────────────────────────
    try:
        user = User.create(
            conn, username=login, full_name=full_name, password=password,
            memberships=[guid for _, guid in wanted_groups] or None,
            default_email_address=email or None,
            email_device=GENERIC_EMAIL_DEVICE_ID if email else None,
            **kwargs)
    except Exception as exc:  # noqa: BLE001
        rows.append(result("user", login, "error",
                           f"create failed: {_scrub(exc, password)}"))
        return rows, None, []

    user_id = user.id
    rows.append(result("user", login, "created", "; ".join(notes), guid=user_id))
    rows.append(result("password", SECRET_MASK, "set",
                       "generated, see the password file (not verifiable — "
                       "write-only field)" if generated
                       else "from the input file (not verifiable — "
                            "write-only field)", guid=user_id))

    # ── verify, and repair any membership the server did not report ───────
    try:
        fresh = User(conn, id=user_id)
        joined = memberships_of(fresh)
    except Exception as exc:  # noqa: BLE001
        joined = None
        logger.warning("row {row}: could not re-read {login} to verify: {err}",
                       row=row["row"], login=login, err=exc)

    if email:
        if joined is None:
            rows.append(result("email", email, "check",
                               "requested on create, but the user could not be "
                               "re-read to confirm it", guid=user_id))
        else:
            seen_email = default_email(fresh)
            rows.append(result(
                "email", email,
                "added" if seen_email == email else "check",
                "" if seen_email == email
                else f"the server reports {seen_email or 'no default email'}",
                guid=user_id))

    retries = []
    for name, guid in wanted_groups:
        if joined is None:
            rows.append(result("group", name, "check",
                               "created with this membership, but the user "
                               "could not be re-read to confirm it",
                               guid=user_id))
        elif guid in joined:
            rows.append(result("group", name, "added", guid, guid=user_id))
        else:
            group_row = result("group", name, "retry",
                               f"{guid}: not reported after create — queued "
                               f"for a serial retry", guid=user_id)
            rows.append(group_row)
            retries.append((guid, user_id, group_row))

    rows += [result("group", name, "error", detail)
             for name, detail in group_problems]

    secret_row = ([login, user_id, password,
                   "generated by UserCreate — hand it over and delete this file"]
                  if generated else None)
    return rows, secret_row, retries


def retry_memberships(conn, retries: list[tuple]) -> None:
    """Add each membership the create call did not land, one group at a time.

    `retries` is [(group_id, user_id, result_row)]; each row is updated in place.
    Serial on purpose: two threads PATCHing the same user group is what corrupts
    a member list, and these retries are few by definition.
    """
    if not retries:
        return
    pending: dict[str, list[tuple]] = {}
    for group_id, user_id, row in retries:
        pending.setdefault(group_id, []).append((user_id, row))
    logger.info("Retrying {n} group membership(s) across {g} group(s) that the "
                "create call did not land.", n=len(retries), g=len(pending))

    for group_id, members in pending.items():
        try:
            UserGroup(conn, id=group_id).add_users([uid for uid, _ in members])
        except Exception as exc:  # noqa: BLE001
            for _, row in members:
                row[6], row[7] = "not added", f"retry failed: {exc}"
            continue
        for user_id, row in members:
            try:
                landed = group_id in memberships_of(User(conn, id=user_id))
            except Exception as exc:  # noqa: BLE001
                row[6], row[7] = "check", f"retried, but re-read failed: {exc}"
                continue
            row[6] = "added" if landed else "not added"
            row[7] = (f"{group_id} (added on retry)" if landed
                      else "the server still does not report this membership")


# ── Main ──────────────────────────────────────────────────────────────────────


def main(env: str, input_path: Path, do_apply: bool = False,
         output_dir: Path | None = None,
         concurrency: int = DEFAULT_CONCURRENCY,
         allow_missing_groups: bool = False,
         write_password_file: bool = True) -> list[list]:
    config = MstrConfig(environment=MstrEnvironment(env))
    rows = read_input(input_path)
    if not rows:
        raise ValueError(
            f"No usable rows in {input_path} — check the column names.")
    logger.info("{n} row(s) from {path}; {mode}", n=len(rows), path=input_path,
                mode="APPLY" if do_apply else "DRY RUN — nothing will be created")

    supplied = sum(1 for r in rows if r.get("password"))
    if supplied:
        logger.warning("{n} row(s) carry a password in plain text. Keep {path} "
                       "out of source control and delete it after the run.",
                       n=supplied, path=input_path)

    seen: dict[str, int] = {}
    for row in rows:
        login = (row.get("login") or "").strip().lower()
        if login:
            seen[login] = seen.get(login, 0) + 1
    duplicates = {login for login, count in seen.items() if count > 1}
    for login in sorted(duplicates):
        logger.error("login {login!r} appears {n} times in the input file — "
                     "every one of those rows is skipped.",
                     login=login, n=seen[login])

    conn = get_mstrio_connection(config=config)
    try:
        logins = login_index(conn)
        logger.info("Indexed {n} login(s) in the environment.", n=len(logins))
        groups = (group_index(conn)
                  if any(r.get("groups") for r in rows) else {})
        if groups:
            logger.info("Indexed {n} user group name(s)/GUID(s).", n=len(groups))

        with ThreadPoolExecutor(max_workers=max(1, concurrency)) as pool:
            outcomes = list(pool.map(
                lambda row: process(conn, row, logins, groups, do_apply,
                                    allow_missing_groups, duplicates), rows))

        results = [r for group_rows, _, _ in outcomes for r in group_rows]
        secrets_rows = [s for _, s, _ in outcomes if s]

        if do_apply:
            retry_memberships(conn, [t for _, _, rs in outcomes for t in rs])
    finally:
        conn.close()

    counts: dict[str, int] = {}
    for result in results:
        counts[result[6]] = counts.get(result[6], 0) + 1
    logger.info("Result: " + ", ".join(f"{status}={n}"
                                       for status, n in sorted(counts.items())))
    for result in [r for r in results
                   if r[6] in ("error", "not added", "exists", "check")]:
        logger.error("  row {row}: {login} {field}={value} — {status}: {details}",
                     row=result[0], login=result[1], field=result[4],
                     value=result[5], status=result[6], details=result[7])

    out_dir = Path(output_dir or config.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = f"{datetime.now():%Y%m%d_%H%M}"
    out_path = out_dir / f"user_create_{env}_{stamp}.csv"
    write_csv(results, columns=COLUMNS, path=out_path)
    logger.success("Wrote {n} result row(s) → {path}",
                   n=len(results), path=out_path)

    if secrets_rows and write_password_file:
        secret_path = out_dir / f"user_create_passwords_{env}_{stamp}.csv"
        write_csv(secrets_rows, columns=PASSWORD_COLUMNS, path=secret_path)
        logger.warning("{n} GENERATED PASSWORD(S) written to {path} — this is a "
                       "credentials file: hand them out, then delete it, and "
                       "never commit it.", n=len(secrets_rows), path=secret_path)
    elif secrets_rows:
        logger.warning("{n} password(s) were generated and NOT written anywhere "
                       "(--no-password-file). Those users cannot log in with a "
                       "password until one is set.", n=len(secrets_rows))

    return results


# ── CLI ───────────────────────────────────────────────────────────────────────


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Create MicroStrategy users from a CSV or Excel file.")
    parser.add_argument("env", choices=ENVS, help="Environment to create in.")
    parser.add_argument("--input", type=Path, required=True, metavar="PATH",
                        help="CSV or Excel file of users to create.")
    parser.add_argument("--apply", action="store_true",
                        help="Create the users (default: dry run).")
    parser.add_argument("--output-dir", type=Path, default=None, metavar="PATH",
                        help="Output directory (default: MSTR_OUTPUT_DIR or c:/tmp).")
    parser.add_argument("--concurrency", type=int, default=DEFAULT_CONCURRENCY,
                        metavar="N",
                        help=f"Parallel users (default: {DEFAULT_CONCURRENCY}).")
    parser.add_argument("--allow-missing-groups", action="store_true",
                        help="Create the user even when a group name does not "
                             "resolve (default: the row fails and nothing is "
                             "created).")
    parser.add_argument("--no-password-file", action="store_true",
                        help="Do not write generated passwords to a file.")

    args = parser.parse_args()
    main(env=args.env, input_path=args.input, do_apply=args.apply,
         output_dir=args.output_dir, concurrency=args.concurrency,
         allow_missing_groups=args.allow_missing_groups,
         write_password_file=not args.no_password_file)
