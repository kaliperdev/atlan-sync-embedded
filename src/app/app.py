"""Atlan Lakehouse → Databricks Sync — embedded-code product test.

Product pattern under test: the sync logic ships INSIDE this app package
(sync_source.py) and is materialized into the app service principal's
PRIVATE workspace home (/Workspace/Users/<sp>/atlan_sync/atlan_sync) right
before any job is created or run. Unlike a /Shared notebook — which every
workspace user can edit — the materialized notebook is owned by the app's
service principal: regular users cannot see or edit it, and every app
redeploy refreshes it from the package, so publisher updates reach all
workspaces on the next submit.
"""
import os
import re
import time
from datetime import datetime, timedelta, time as dtime, timezone

import requests
import streamlit as st
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs
from databricks.sdk.service.workspace import ImportFormat, Language

from sync_source import SYNC_NOTEBOOK_SOURCE

w = WorkspaceClient()  # authenticates as the app's service principal
SCOPE_NAME = "atlan-sync"  # Databricks secret scope for Atlan client credentials
APP_TAG = "atlan-sync-embedded"
JOB_PREFIX = "atlan-sync-sched-"
TIMEZONES = ["UTC", "America/New_York", "America/Chicago", "America/Los_Angeles",
              "Europe/London", "Asia/Kolkata", "Asia/Singapore", "Australia/Sydney"]
WEEKDAY_NAMES = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
DOW_LETTERS = ["MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN"]  # datetime.weekday() order
PERIOD_MINUTES = {"Daily": 1440, "Weekly": 10080, "Monthly": 43200}
BASE_MONDAY = datetime(2026, 1, 5)  # an arbitrary Monday, used only to compute run times

try:
    from databricks.sdk.service.jobs import PauseStatus
    PAUSE_UNPAUSED = PauseStatus.UNPAUSED
    PAUSE_PAUSED = PauseStatus.PAUSED
except Exception:  # older SDK versions accept the plain string
    PAUSE_UNPAUSED = "UNPAUSED"
    PAUSE_PAUSED = "PAUSED"


# ---------------------------------------------------------------------------
# Embedded sync code. The notebook logic ships inside this app package as a
# Python constant (sync_source.py). materialize_sync_code() writes it into the
# app service principal's private home directory — a location regular users
# cannot see or edit — and every job this app creates runs that app-owned
# copy. Redeploying the app updates sync_source.py, and the next submit
# overwrites the materialized notebook: publisher updates propagate.
# ---------------------------------------------------------------------------

SYNC_CODE_DIR = "atlan_sync"
SYNC_CODE_NAME = "atlan_sync"


def _sp_home_candidates():
    """Possible names for this app SP's home directory, best first.

    SP home directories are named by the SP's applicationId UUID, but the
    identity APIs surface other ids (numeric workspace id, display name),
    so we collect candidates from several sources and verify by existence.
    """
    cands = []
    me = w.current_user.me()
    me_id = str(getattr(me, "id", "") or "").strip()

    def add(v, front=False):
        v = str(v or "").strip()
        if v and v not in cands:
            cands.insert(0 if front else len(cands), v)

    # 1) the app resource's own UUID (equals the SP's applicationId).
    # DATABRICKS_APP_NAME is set by the app runtime itself, so this works on
    # any workspace — including marketplace installs under a different name.
    app_name = os.environ.get("DATABRICKS_APP_NAME") or os.environ.get("APP_NAME")
    if app_name:
        try:
            rec = w.api_client.do("GET", f"/api/2.0/apps/{app_name}")
            add(rec.get("id"), front=True)
        except Exception:
            pass
    # 2) the SP's applicationId from its SCIM record
    if me_id:
        try:
            rec = w.api_client.do("GET", f"/api/2.0/preview/scim/v2/ServicePrincipals/{me_id}")
            add(rec.get("applicationId"), front=True)
        except Exception:
            pass
    # 3) whatever the current-user API reports
    for attr in ("user_name", "id"):
        add(getattr(me, attr, None))
    return cands


def sp_home():
    """The app service principal's private workspace home directory —
    resolved by trying each candidate name and keeping the one that exists."""
    cands = _sp_home_candidates()
    for c in cands:
        path = f"/Workspace/Users/{c}"
        try:
            w.workspace.get_status(path)
            return path
        except Exception:
            continue
    raise RuntimeError(
        "Could not locate this app's service principal home directory under "
        f"/Workspace/Users (tried: {', '.join(cands) or 'no candidates'}).")


def sync_notebook_path():
    return f"{sp_home()}/{SYNC_CODE_DIR}/{SYNC_CODE_NAME}"


def materialize_sync_code():
    """Write the bundled sync notebook into the app SP's private home.

    Idempotent: called before every job creation/submit, so the workspace
    copy always matches this app package. Owned solely by the app's service
    principal — workspace users get no access at all.
    """
    home = sp_home()  # also verifies the home directory exists
    path = f"{home}/{SYNC_CODE_DIR}/{SYNC_CODE_NAME}"
    try:
        w.workspace.mkdirs(f"{home}/{SYNC_CODE_DIR}")
    except Exception:
        pass  # already present, or the upload below surfaces the real problem
    w.workspace.upload(path, SYNC_NOTEBOOK_SOURCE.encode("utf-8"),
                       format=ImportFormat.SOURCE, language=Language.PYTHON,
                       overwrite=True)
    return path


def embedded_code_status():
    """Info about the materialized notebook, or None when not written yet."""
    try:
        info = w.workspace.get_status(sync_notebook_path())
        return info
    except Exception:
        return None


def ensure_secret_scope():
    """Create the secret scope if it doesn't exist yet. Returns True when the
    scope exists (created now or earlier), False when it couldn't be created."""
    try:
        w.secrets.create_scope(scope=SCOPE_NAME)
        return True
    except Exception as e:
        if "already exists" in str(e).lower() or "already_exists" in str(e).lower():
            return True
        return False


def catalog_exists(name):
    """True if the catalog exists. Raises only on unexpected errors."""
    try:
        w.catalogs.get(name)
        return True
    except Exception as e:
        if "does not exist" in str(e):
            return False
        raise


def schema_exists(catalog, name):
    """True if the schema exists. Raises only on unexpected errors."""
    try:
        w.schemas.get(f"{catalog}.{name}")
        return True
    except Exception as e:
        if "does not exist" in str(e):
            return False
        raise


def list_workspace_principals():
    """Best-effort directory listings for the access pickers; empty on failure."""
    users, groups = [], []
    try:
        users = sorted(u.user_name for u in w.users.list() if getattr(u, "user_name", None))
    except Exception:
        pass
    try:
        resp = w.api_client.do("GET", "/api/2.0/identity/groups")
        groups = sorted(g["group_name"] for g in resp.get("groups", []))
    except Exception:
        try:
            groups = sorted(g.display_name for g in w.groups.list()
                            if getattr(g, "display_name", None)
                            and g.display_name not in ("users", "admins"))
        except Exception:
            pass
    return users, groups


def validate_tenant(tenant):
    """Raise unless the tenant is a plain hostname label — this value is
    interpolated into the Atlan URL, so anything beyond letters, digits and
    dashes (e.g. internal hostnames or full URLs) must never reach it."""
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]{0,62}", tenant or ""):
        raise ValueError("Atlan tenant must be the part before .atlan.com "
                         "(letters, digits and dashes only).")
    return tenant


def test_atlan_connection(tenant, client_id, client_secret, oauth_scope):
    """Fetch an OAuth token from Atlan. Returns None on success, else an error string."""
    try:
        validate_tenant(tenant)
        r = requests.post(
            f"https://{tenant}.atlan.com/api/polaris/api/catalog/v1/oauth/tokens",
            data={"grant_type": "client_credentials", "scope": oauth_scope},
            auth=(client_id, client_secret), timeout=15)
        if r.status_code == 200 and r.json().get("access_token"):
            return None
        return f"HTTP {r.status_code}: {r.text[:300]}"
    except Exception as e:
        return str(e)[:300]


def atlan_table_preview(tenant, catalog_name, client_id, client_secret, oauth_scope):
    """List the tenant's gold tables and row counts from Iceberg snapshot metadata."""
    from pyiceberg.catalog import load_catalog
    validate_tenant(tenant)
    cat = load_catalog("preview", **{
        "type": "rest",
        "uri": f"https://{tenant}.atlan.com/api/polaris/api/catalog",
        "warehouse": catalog_name,
        "credential": f"{client_id}:{client_secret}",
        "scope": oauth_scope,
    })
    rows = []
    for _, name in cat.list_tables("gold"):
        try:
            snap = cat.load_table(("gold", name)).current_snapshot()
            n = int(snap.summary.get("total-records")) if snap else None
        except Exception:
            n = None
        rows.append({"table": name, "source_rows": n})
    return rows


def get_stored_secret(client):
    """Return the secret stored for this client, or None if absent."""
    try:
        return w.secrets.get_secret(scope=SCOPE_NAME, key=f"{client}-secret").value
    except Exception:
        return None


# ---------------------------------------------------------------------------
# Scheduling: even spacing within the chosen period, starting at the user's
# anchor (daily: n times per day; weekly: n times per week starting the chosen
# weekday; monthly: n times per month starting the chosen day, month = 30 days).
# A Databricks job takes a single Quartz cron schedule, so if the computed run
# times do not fit one expression (e.g. daily 5x -> 4h48m spacing), one job is
# created per run time instead.
# ---------------------------------------------------------------------------

def compute_run_times(freq, n_times, start_time, start_dow=0, start_dom=1):
    """Evenly spaced run datetimes across the period, starting at the anchor."""
    if freq == "Daily":
        anchor = datetime.combine(BASE_MONDAY, start_time)
    elif freq == "Weekly":
        anchor = datetime.combine(BASE_MONDAY + timedelta(days=start_dow), start_time)
    else:  # Monthly
        anchor = datetime(2026, 1, start_dom, start_time.hour, start_time.minute)
    spacing = PERIOD_MINUTES[freq] / n_times
    return [anchor + timedelta(minutes=round(spacing * k)) for k in range(n_times)]


def build_crons(runs, freq):
    """Single Quartz cron when expressible, otherwise one cron per run time."""
    minutes = {r.minute for r in runs}
    tods = {(r.hour, r.minute) for r in runs}

    def per_run(r):
        if freq == "Daily":
            return f"0 {r.minute} {r.hour} * * ?"
        if freq == "Weekly":
            return f"0 {r.minute} {r.hour} ? * {DOW_LETTERS[r.weekday()]}"
        return f"0 {r.minute} {r.hour} {r.day} * ?"

    if freq == "Daily" and len(minutes) == 1:
        hours = ",".join(str(h) for h in sorted({r.hour for r in runs}))
        return [f"0 {runs[0].minute} {hours} * * ?"]
    if freq == "Weekly" and len(tods) == 1:
        dows = ",".join(DOW_LETTERS[d] for d in sorted({r.weekday() for r in runs}))
        return [f"0 {runs[0].minute} {runs[0].hour} ? * {dows}"]
    if freq == "Monthly" and len(tods) == 1:
        days = ",".join(str(d) for d in sorted({r.day for r in runs}))
        return [f"0 {runs[0].minute} {runs[0].hour} {days} * ?"]
    return [per_run(r) for r in runs]


def describe_runs(runs, freq):
    def tod(r):
        return f"{r.hour:02d}:{r.minute:02d}"

    if freq == "Daily":
        return " + ".join(tod(r) for r in runs)
    if freq == "Weekly":
        return " + ".join(f"{WEEKDAY_NAMES[r.weekday()]} {tod(r)}" for r in runs)
    return " + ".join(f"day {r.day} {tod(r)}" for r in runs)


def _job_catalog(j, fetch_full=False):
    """A managed job's target catalog (tags, then task params) and its tags.

    jobs.list() may omit task params; fetch_full=True reads the full job once.
    """
    try:
        tags = dict(j.settings.tags or {}) if j.settings else {}
    except Exception:
        tags = {}
    catalog = tags.get("atlan_sync_catalog")

    def from_settings(s):
        try:
            for t in (s.tasks or []):
                bp = getattr(getattr(t, "notebook_task", None), "base_parameters", None) or {}
                if bp.get("target_catalog"):
                    return bp["target_catalog"]
        except Exception:
            pass
        return None

    if not catalog:
        catalog = from_settings(j.settings)
    if not catalog and fetch_full:
        try:
            catalog = from_settings(w.jobs.get(j.job_id).settings)
        except Exception:
            pass
    return catalog, tags


def scheduled_jobs_for(client=None, catalog=None):
    """Jobs this app manages, optionally filtered by client or target catalog."""
    out = []
    for j in w.jobs.list():
        try:
            tags = dict(j.settings.tags or {}) if j.settings else {}
        except Exception:
            tags = {}
        if tags.get("created_by") != APP_TAG:
            continue
        job_catalog, tags = _job_catalog(j, fetch_full=True)
        name = (getattr(j.settings, "name", "") or "") if j.settings else ""
        if client is not None:
            cat_default = f"{client}_atlan_lakehouse"
            hit = (tags.get("atlan_sync_client") == client
                   or (job_catalog or "").startswith(cat_default)
                   or name.startswith(f"{JOB_PREFIX}{client}"))
        elif catalog is not None:
            hit = (job_catalog == catalog
                   or tags.get("atlan_sync_catalog") == catalog
                   or name == f"{JOB_PREFIX}{catalog}"
                   or name.startswith(f"{JOB_PREFIX}{catalog}-"))
        else:
            hit = True
        if hit:
            out.append(j)
    return out


def replace_schedule(client, catalog, freq, n_times, tz, start_time, start_dow, start_dom,
                      base_parameters, notify_emails=None, notebook_path=None):
    """Remove scheduled jobs for this catalog, then create the new ones."""
    runs = compute_run_times(freq, n_times, start_time, start_dow, start_dom)
    crons = build_crons(runs, freq)
    for j in scheduled_jobs_for(catalog=catalog):
        try:
            w.jobs.delete(j.job_id)
        except Exception as e:
            st.warning(f"Could not remove old job {j.job_id}: {e}")
    # callers may pass a comma-separated string or an already-split list
    if isinstance(notify_emails, str):
        email_list = [e.strip() for e in notify_emails.split(",") if e.strip()]
    else:
        email_list = [e.strip() for e in (notify_emails or []) if e and e.strip()]
    created = []
    for i, cron in enumerate(crons):
        name = f"{JOB_PREFIX}{catalog}" if len(crons) == 1 else f"{JOB_PREFIX}{catalog}-{i + 1}"
        jj = w.jobs.create(
            name=name,
            description=(f"Atlan Lakehouse recurring sync for catalog '{catalog}' "
                          f"(client '{client}', {freq.lower()}, {n_times}x, {tz}) - managed by {APP_TAG}"),
            tags={"created_by": APP_TAG, "atlan_sync_client": client,
                  "atlan_sync_catalog": catalog, "atlan_sync_freq": freq,
                  "atlan_sync_times": str(n_times)},
            max_concurrent_runs=1,  # never overlap runs on the same tables
            email_notifications=jobs.JobEmailNotifications(on_failure=email_list) if email_list else None,
            schedule=jobs.CronSchedule(
                quartz_cron_expression=cron,
                timezone_id=tz,
                pause_status=PAUSE_UNPAUSED,
            ),
            tasks=[jobs.Task(
                task_key="sync",
                notebook_task=jobs.NotebookTask(
                    notebook_path=notebook_path,
                    base_parameters=base_parameters,
                ),
                max_retries=2,  # absorb transient Atlan/API blips
                min_retry_interval_millis=60000,
            )],
        )
        created.append((jj.job_id, name))
    return created, runs, crons


user_options, group_options = list_workspace_principals()

st.set_page_config(page_title="Atlan Lakehouse Sync", layout="wide")
st.title("Atlan Lakehouse → Databricks Sync (embedded-code test)")

with st.expander("How this app runs the sync (product pattern test)"):
    st.markdown(
        "The sync logic is **shipped inside this app's package** (not as a /Shared "
        "notebook). Before any sync runs, the app writes that code into its "
        "service principal's **private home directory** — a location regular "
        "workspace users cannot see or edit. Redeploying the app refreshes the "
        "code, so publisher updates reach every workspace on the next submit.")
    try:
        st.caption(f"App service principal home: `{sp_home()}`")
        st.caption(f"Materialized sync code: `{sync_notebook_path()}`")
    except Exception as e:
        st.caption(f"(Could not resolve the app home path yet: {e})")
    info = embedded_code_status()
    if info is not None:
        st.success("Embedded sync code is materialized and ready — owned by the "
                   "app's service principal.")
    else:
        st.info("Not materialized yet — it will be written automatically on your "
                "first Sync submit, or write it now with the button below.")
    if st.button("Write / refresh embedded sync code now"):
        try:
            p = materialize_sync_code()
            st.success(f"Embedded sync code written to `{p}` (app-owned, not editable "
                       "by workspace users).")
            st.rerun()
        except Exception as e:
            st.error(f"Could not materialize the embedded sync code: {e}")

client = st.text_input("Client name", placeholder="cymetrix")
tenant = st.text_input("Atlan tenant (the part before .atlan.com)", placeholder="cymetrix")
client_id = st.text_input("OAuth Client ID")
client_secret = st.text_input(
    "OAuth Client Secret", type="password",
    help="Leave blank when resubmitting for a client that already has a stored secret.")
notify_emails = st.text_input(
    "Email on scheduled sync failure (optional, comma-separated)",
    help="Applies to the recurring job: a failure alert is sent per failed run (after retries).")
with st.expander("Advanced", expanded=True):
    catalog_name = st.text_input("Atlan catalog / warehouse name", "context_store")
    oauth_scope = st.text_input("OAuth scope", "PRINCIPAL_ROLE:lake_readers")
    target_catalog = st.text_input(
        "Target Databricks catalog (blank = <tenant>_atlan_lakehouse)", "")
    target_schema = st.text_input("Target schema", "gold")
    public_read = st.checkbox(
        "Grant read access to all account users", value=True,
        help="Gives the account-level 'account users' group read/query access "
             "to the target catalog and schema. Uncheck on workspaces where "
             "the data should stay restricted.")
    st.caption("Optional: grant access on the target catalog, schema and tables to specific users or groups. All workspace users already get read access automatically. Edit = create and change data; Manage = also grant/revoke permissions; Admin = full edit access on the target catalog (replaces the previous Admin users field).")
    sel_users = st.multiselect("Additional users", user_options)
    user_levels = {}
    for u in sel_users:
        user_levels[u] = st.radio(
            f"Access level for {u}", ["edit", "manage", "admin"], horizontal=True, key=f"ul-{u}",
            help="Edit: create schemas/tables and modify data. Manage: additionally "
                 "grant and revoke permissions on the catalog, schema and its tables. "
                 "Admin: full edit access (create schemas, create tables, modify data) "
                 "on the target catalog and schema.")
    sel_groups = st.multiselect(
        "Additional groups (edit access — account-level groups only)", group_options,
        help="Groups always get edit access; manage is not offered for groups.")
    manual_grantees = st.text_input("…or type principals manually (comma-separated)", "")
    manual_list = [m.strip() for m in manual_grantees.split(",") if m.strip()]
    manual_levels = {}
    for m in manual_list:
        manual_levels[m] = st.radio(
            f"Access level for {m}", ["edit", "manage", "admin"], horizontal=True, key=f"ml-{m}",
            help="Edit: create schemas/tables and modify data. Manage: additionally "
                 "grant and revoke permissions on the catalog, schema and its tables. "
                 "Admin: full edit access (create schemas, create tables, modify data) "
                 "on the target catalog and schema.")
run_now = st.checkbox("Run first sync immediately", value=True)
st.caption("With 'Schedule recurring syncs' unchecked, Sync runs once (one-time sync, no job is created). Check it to create recurring sync jobs, then click Sync at the bottom of the page.")

st.subheader("What would sync?")
if st.button("Preview Atlan tables"):
    stored_preview = get_stored_secret(client) if client else None
    if not (tenant and client_id and (client_secret or stored_preview)):
        st.warning("Enter the tenant, client ID and secret (or a stored secret for the client) first.")
    else:
        with st.spinner("Connecting to Atlan..."):
            secret_value = client_secret or stored_preview
            err = test_atlan_connection(tenant, client_id, secret_value, oauth_scope)
            if err:
                st.error(f"Connection test failed: {err}")
            else:
                st.success("Atlan connection OK — credentials valid")
                try:
                    rows = atlan_table_preview(tenant, catalog_name, client_id,
                                                secret_value, oauth_scope)
                    if rows:
                        st.dataframe(rows, use_container_width=True)
                    else:
                        st.info(f"No tables found in the `{target_schema or 'gold'}` namespace of `{catalog_name}`.")
                except Exception as e:
                    st.error(f"Preview failed: {str(e)[:300]}")

st.subheader("Recurring schedule (optional)")
schedule_it = st.checkbox("Schedule recurring syncs", value=False)
if schedule_it:
    freq = st.selectbox("How often", ["Daily", "Weekly", "Monthly"])
    n_times = int(st.number_input("How many times per period", min_value=1, max_value=12,
                                  value=2, step=1))
    start_time = st.time_input("First update time", value=dtime(6, 0))
    tz = st.selectbox("Timezone", TIMEZONES, index=0)
    start_dow = 0
    start_dom = 1
    if freq == "Weekly":
        start_dow = int(st.selectbox("Start day of week", range(7),
                                     format_func=lambda i: WEEKDAY_NAMES[i]))
    if freq == "Monthly":
        start_dom = int(st.number_input("Start day of month (1-28)", min_value=1,
                                        max_value=28, value=1, step=1))
    st.caption("Additional runs are spaced evenly across the period — e.g. daily twice "
               "at 06:00 also runs at 18:00; monthly twice from the 5th also runs on the "
               "20th (a month is approximated as 30 days). Resubmitting the form for the "
               "same client replaces its schedule.")
    runs_preview = compute_run_times(freq, n_times, start_time, start_dow, start_dom)
    if freq == "Monthly" and any(r.day > 28 for r in runs_preview):
        st.error("The computed run dates fall after day 28 (months differ in length). "
                 "Pick an earlier start date or fewer runs.")
    else:
        st.info(f"Will run: {freq.lower()} — {describe_runs(runs_preview, freq)} ({tz})")

    preview_catalog = (target_catalog or f"{tenant}_atlan_lakehouse").strip() if tenant else ""
    if preview_catalog:
        try:
            existing = scheduled_jobs_for(catalog=preview_catalog)
        except Exception:
            existing = []
        if existing:
            st.warning(f"Scheduled sync already present for catalog `{preview_catalog}` — "
                       "submitting will replace it.")
        else:
            st.info(f"No scheduled sync for catalog `{preview_catalog}` yet — one will be created.")

submitted = st.button("Sync", type="primary")

if submitted:
    if not all([client, tenant, client_id]):
        st.error("Client name, tenant and client ID are required.")
        st.stop()
    stored_secret = get_stored_secret(client) if client else None
    if client_secret:
        secret_value, using_stored = client_secret, False
    elif stored_secret:
        secret_value, using_stored = stored_secret, True
        st.info("Secret left blank — reusing the stored secret for this client.")
    else:
        st.error("Enter the OAuth client secret, or leave it blank only when a secret "
                 "is already stored for this client.")
        st.stop()
    email_list = [e.strip() for e in (notify_emails or "").split(",") if e.strip()]
    for addr in email_list:
        if not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", addr):
            st.error(f"'{addr}' doesn't look like a valid email address.")
            st.stop()
    with st.status("Testing Atlan connection...", expanded=True) as test:
        err = test_atlan_connection(tenant, client_id, secret_value, oauth_scope)
        if err:
            test.update(label="Connection test failed", state="error")
            st.error(f"Nothing was changed — Atlan rejected the credentials: {err}")
            st.stop()
        test.write("OAuth token issued by Atlan — credentials valid")
        test.update(label="Connection OK", state="complete")
    if not re.fullmatch(r"[A-Za-z0-9_-]+", client):
        st.error("Client name may only contain letters, numbers, - and _.")
        st.stop()
    if not re.fullmatch(r"[a-z0-9-]+", tenant):
        st.error("Tenant may only contain lowercase letters, numbers and hyphens.")
        st.stop()
    if not run_now and not schedule_it:
        st.error("Choose at least one action: run immediately, or a recurring schedule.")
        st.stop()

    # Default target: <tenant>_atlan_lakehouse / gold. Anything explicitly entered
    # under Advanced always wins and is created if missing - even if this client
    # already has a lakehouse under a different default name.
    resolved_catalog = (target_catalog or f"{tenant}_atlan_lakehouse").strip()
    resolved_schema = (target_schema or "gold").strip()
    for label, value in (("catalog", resolved_catalog), ("schema", resolved_schema)):
        if not re.fullmatch(r"[a-zA-Z0-9_]+", value):
            st.error(f"Target {label} '{value}' is not a valid name (letters, numbers, _ only).")
            st.stop()

    extra_grantees = sorted({*sel_users, *sel_groups, *manual_list})
    for grantee in extra_grantees:
        if not re.fullmatch(r"[A-Za-z0-9@._\- ]+", grantee):
            st.error(f"Grantee '{grantee}' may only contain letters, numbers, @ . _ - and spaces.")
            st.stop()
    # each grantee travels to the job as "name:level"; the embedded notebook
    # treats a plain name (or an unrecognized level) as edit. Users selected
    # with the admin level travel via the admin_users parameter instead (full
    # edit access on the target catalog, matching the old Admin users field).
    grantee_levels = {g: user_levels.get(g) or manual_levels.get(g) or "edit"
                     for g in extra_grantees}
    admin_selected = sorted(g for g, lvl in grantee_levels.items() if lvl == "admin")
    grantees_with_level = [f"{g}:{lvl}" for g, lvl in sorted(grantee_levels.items())
                           if lvl in ("edit", "manage")]

    runs = crons = None
    if schedule_it:
        runs = compute_run_times(freq, n_times, start_time, start_dow, start_dom)
        if freq == "Monthly" and any(r.day > 28 for r in runs):
            st.error("The computed run dates fall after day 28 (months differ in length). "
                     "Pick an earlier start date or fewer runs.")
            st.stop()
        crons = build_crons(runs, freq)

    # Wording for the messages below: unchecked scheduling means a one-time
    # sync, so never call it a "sync job" in that mode.
    run_noun = ("the recurring sync job" if schedule_it
                else "the one-time sync run" if run_now else "a later sync run")

    # Materialize the embedded sync code BEFORE anything else happens, so a
    # failed write never leaves half-configured jobs or grants behind.
    with st.status("Writing the app's embedded sync code...", expanded=True) as codest:
        try:
            NOTEBOOK = materialize_sync_code()
            codest.write(f"Sync logic materialized at `{NOTEBOOK}` — owned by the app's "
                         "service principal, not visible or editable by workspace users.")
            codest.update(label="Embedded code ready", state="complete")
        except Exception as e:
            codest.update(label="Embedded code failed", state="error")
            st.error(f"The app could not write its bundled sync notebook to its service "
                     f"principal home directory: {e}. Ask a workspace admin to make sure "
                     f"the app can manage its home folder under /Workspace/Users/, then retry.")
            st.stop()

    with st.status("Preparing target catalog and schema...", expanded=True) as prep:
        try:
            if catalog_exists(resolved_catalog):
                prep.write(f"Catalog `{resolved_catalog}` already exists")
            else:
                prep.write(f"Catalog `{resolved_catalog}` does not exist yet — it will be created now (the app will own it)")
        except Exception:
            prep.write(f"Catalog `{resolved_catalog}` could not be checked — validating access before the sync starts")
        try:
            if schema_exists(resolved_catalog, resolved_schema):
                prep.write(f"Schema `{resolved_catalog}.{resolved_schema}` already exists")
            else:
                prep.write(f"Schema `{resolved_catalog}.{resolved_schema}` is not present — it will be created by {run_noun}")
        except Exception:
            prep.write(f"Schema `{resolved_catalog}.{resolved_schema}` is not visible to this app — {run_noun} will create it if missing")
        prep.update(label="Target ready", state="complete")

    # The sync job runs as this app's service principal, so make sure it can
    # actually use the target catalog BEFORE launching anything. A missing
    # catalog is created here (the app then owns it and the job can build
    # schemas and tables inside). One that exists but belongs to someone else
    # cannot be self-granted — stop with the exact command a metastore admin
    # needs to run.
    try:
        me = w.current_user.me()
        sp_label = getattr(me, "user_name", None) or str(getattr(me, "id", ""))
        sp_id = str(getattr(me, "id", "")) or None
    except Exception:
        sp_label = "the app's service principal"
        sp_id = None
    sp_identities = {x for x in (sp_label, sp_id) if x}

    def _permission_denied(err):
        s = str(err)
        return ("PERMISSION_DENIED" in s or "42501" in s or "does not have" in s
                or type(err).__name__ == "PermissionDenied")

    def _my_privs(securable_type, full_name):
        """The app's own effective privileges on a securable; None when this
        workspace will not tell us (never block the sync on that)."""
        for principal in (sp_label, sp_id):
            if not principal:
                continue
            try:
                resp = w.api_client.do(
                    "GET",
                    f"/api/2.1/unity-catalog/effective-permissions/{securable_type}/{full_name}"
                    f"?principal={principal}")
                privs = set()
                for a in resp.get("privilege_assignments", []):
                    if (a.get("principal") or "") not in sp_identities:
                        continue
                    for p in (a.get("privileges") or []):
                        privs.add(p.get("privilege"))
                return privs
            except Exception:
                continue
        return None

    try:
        cat_present = catalog_exists(resolved_catalog)
        cat_inaccessible = False
    except Exception as e:
        cat_present = False
        if _permission_denied(e):
            cat_inaccessible = True
        else:
            cat_inaccessible = False
    if cat_inaccessible:
        st.error(f"Catalog `{resolved_catalog}` already exists, but the app doesn't have "
                 "permission to edit or add to that catalog — nothing was run. Either "
                 "change the target catalog name, or have the catalog's owner (or a "
                 "metastore admin) grant the app access by running:")
        st.code(f"ALTER CATALOG {resolved_catalog} OWNER TO `{sp_label}`")
        st.stop()
    if cat_present:
        try:
            schema_names = {s.name for s in w.schemas.list(catalog_name=resolved_catalog)}
        except Exception as e:
            if _permission_denied(e):
                st.error(f"Catalog `{resolved_catalog}` already exists, but the app doesn't "
                         "have permission to edit or add to that catalog — nothing was run. "
                         "Either change the target catalog name, or have the catalog's owner "
                         "(or a metastore admin) grant the app access by running:")
                st.code(f"ALTER CATALOG {resolved_catalog} OWNER TO `{sp_label}`")
                st.stop()
            schema_names = None  # other errors: let the job surface them

        if schema_names is not None:
            # The catalog is usable — now make sure the app can actually build
            # in it BEFORE submitting the job. CREATE ... IF NOT EXISTS on
            # things that already exist is a privilege-free no-op, so missing
            # CREATE SCHEMA / CREATE TABLE / MODIFY would only surface
            # mid-run (e.g. MODIFY on a pre-existing _sync_log table).
            if resolved_schema in schema_names:
                writable = None  # None = undetermined -> do not block
                try:
                    si = w.schemas.get(f"{resolved_catalog}.{resolved_schema}")
                    if getattr(si, "owner", None) in sp_identities:
                        writable = True  # the app owns the schema
                except Exception as e:
                    if _permission_denied(e):
                        writable = False  # the schema exists but is not usable
                if writable is None:
                    privs = _my_privs("SCHEMA", f"{resolved_catalog}.{resolved_schema}")
                    if privs is not None:
                        writable = {"CREATE_TABLE", "MODIFY"} <= privs
                if writable is False:
                    st.error(f"Schema `{resolved_catalog}.{resolved_schema}` already exists, "
                             "but the app doesn't have permission to edit or add to that "
                             "schema or its tables — nothing was run. Either change the "
                             "target catalog or schema name, or have the schema's owner (or "
                             "a metastore admin) grant the app access by running:")
                    st.code(f"ALTER SCHEMA {resolved_catalog}.{resolved_schema} OWNER TO `{sp_label}`;\n"
                            f"GRANT USE CATALOG ON CATALOG {resolved_catalog} TO `{sp_label}`")
                    st.stop()
                # _sync_log is the one table every run must write to; if it
                # exists but belongs to someone else the run dies on its append.
                try:
                    ti = w.tables.get(f"{resolved_catalog}.{resolved_schema}._sync_log")
                    ti_owner = getattr(ti, "owner", None)
                    if ti_owner and ti_owner not in sp_identities:
                        privs = _my_privs("TABLE", f"{resolved_catalog}.{resolved_schema}._sync_log")
                        if privs is not None and "MODIFY" not in privs:
                            st.error(f"Table `{resolved_catalog}.{resolved_schema}._sync_log` "
                                     "already exists, but the app doesn't have permission to "
                                     "edit or add to that table — nothing was run. Either "
                                     "change the target catalog or schema name, or have the "
                                     "table's owner (or a metastore admin) grant the app "
                                     "access by running:")
                            st.code(f"ALTER TABLE {resolved_catalog}.{resolved_schema}._sync_log "
                                    f"OWNER TO `{sp_label}`")
                            st.stop()
                except Exception:
                    pass  # table missing (the job creates it) or undetermined
            else:
                # schema missing: creating it needs CREATE_SCHEMA on the catalog
                can_create = None
                try:
                    ci = w.catalogs.get(resolved_catalog)
                    if getattr(ci, "owner", None) in sp_identities:
                        can_create = True  # the app owns the catalog
                except Exception:
                    pass
                if can_create is None:
                    privs = _my_privs("CATALOG", resolved_catalog)
                    if privs is not None:
                        can_create = "CREATE_SCHEMA" in privs
                if can_create is False:
                    st.error(f"Schema `{resolved_schema}` doesn't exist yet in catalog "
                             f"`{resolved_catalog}` and the app doesn't have permission to "
                             "create schemas there — nothing was run. Either change the "
                             "target catalog or schema name, or have the catalog's owner (or "
                             "a metastore admin) grant the app access by running:")
                    st.code(f"GRANT USE CATALOG, CREATE SCHEMA ON CATALOG {resolved_catalog} TO `{sp_label}`")
                    st.stop()
    else:
        try:
            w.catalogs.create(name=resolved_catalog)
            st.info(f"Catalog `{resolved_catalog}` did not exist — created it; the app owns "
                    "it, so the sync job can create schemas and tables inside.")
        except Exception as e:
            s = str(e)
            if _permission_denied(e):
                st.error(f"Could not create catalog `{resolved_catalog}`: the app lacks "
                         "CREATE CATALOG on the metastore — nothing else was run. Ask a "
                         "metastore admin to run:")
                st.code(f"CREATE CATALOG {resolved_catalog};\n"
                        f"ALTER CATALOG {resolved_catalog} OWNER TO `{sp_label}`")
                st.stop()
            elif "ALREADY_EXISTS" in s or "already exists" in s.lower():
                st.error(f"Catalog `{resolved_catalog}` already exists, but the app doesn't "
                         "have permission to edit or add to that catalog — nothing was run. "
                         "Either change the target catalog name, or have the catalog's owner "
                         "(or a metastore admin) grant the app access by running:")
                st.code(f"ALTER CATALOG {resolved_catalog} OWNER TO `{sp_label}`")
                st.stop()
            elif "storage root" in s.lower() or "default storage" in s.lower():
                # workspaces with Default Storage and no metastore root refuse
                # API catalog creates — the sync job's CREATE CATALOG SQL works
                st.info(f"Catalog `{resolved_catalog}` will be created by {run_noun}.")
            # other errors (e.g. invalid name): let the job surface them

    secret_key = f"{client}-secret"
    if not using_stored:
        if not ensure_secret_scope():
            st.error(f"Secret scope '{SCOPE_NAME}' is missing and could not be created "
                     "by the app. Ask a workspace admin to create it, then retry.")
            st.stop()
        w.secrets.put_secret(scope=SCOPE_NAME, key=secret_key, string_value=secret_value)

    base_parameters = {
        "client": client,
        "tenant": tenant,
        "client_id": client_id,
        "catalog_name": catalog_name,
        "oauth_scope": oauth_scope,
        "secret_scope": SCOPE_NAME,
        "secret_key": secret_key,
        "target_catalog": resolved_catalog,
        "target_schema": resolved_schema,
        "extra_grantees": ", ".join(grantees_with_level),
        "admin_users": ", ".join(admin_selected),
        "public_read": "true" if public_read else "false",
    }

    if schedule_it:
        with st.status("Creating scheduled job...", expanded=True) as sched:
            try:
                existing = scheduled_jobs_for(catalog=resolved_catalog)
                if existing:
                    sched.write(f"Removing {len(existing)} old scheduled job(s) for `{resolved_catalog}` — creating it")
                created, runs, crons = replace_schedule(
                    client, resolved_catalog, freq, n_times, tz, start_time, start_dow,
                    start_dom, base_parameters, notify_emails=email_list,
                    notebook_path=NOTEBOOK)
                sched.write(f"Schedule: {freq.lower()} — {describe_runs(runs, freq)} ({tz})")
                for job_id, job_name in created:
                    sched.write(f"Job '{job_name}' created — "
                                f"[{w.config.host}/jobs/{job_id}]({w.config.host}/jobs/{job_id})")
                sched.update(label="Schedule created", state="complete")
            except Exception as e:
                sched.update(label="Schedule creation failed", state="error")
                st.error(f"Could not create the scheduled job: {e}")
                st.stop()

    if run_now:
        run = w.jobs.submit(
            run_name=f"atlan-sync-{client}",
            tasks=[jobs.SubmitTask(
                task_key="sync",
                notebook_task=jobs.NotebookTask(
                    notebook_path=NOTEBOOK,
                    base_parameters=base_parameters,
                ),
            )],
        )
        st.session_state["sync_run_id"] = run.run_id
        st.session_state["sync_target"] = f"{resolved_catalog}.{resolved_schema}"

    if not schedule_it and not run_now:
        st.info("One-time sync is not set to run immediately and no recurring schedule "
                "was selected — nothing was run. Check 'Run first sync immediately' "
                "or 'Schedule recurring syncs', then click Sync again.")

# Live status of the last "run now" sync, kept in session state so it survives
# Streamlit reruns (any click used to wipe the old polling panel mid-run — the
# job itself always kept running in the background).
# Streamlit >= 1.37 fragments let this panel re-poll the run on its own every
# few seconds while the browser tab is open, so completion shows up without
# clicking anything; older runtimes fall back to click-to-refresh.
STATUS_POLL_SECONDS = 10


def _render_sync_status():
    sync_run_id = st.session_state.get("sync_run_id")
    if not sync_run_id:
        return
    sync_target = st.session_state.get("sync_target", "")
    r = None
    # terminal results are cached: a fragment keeps ticking while the tab is
    # open, and re-polling a finished run forever would waste API calls
    final = st.session_state.get("sync_final")
    if final is not None and final.get("run_id") != sync_run_id:
        final = None
    if final is None:
        try:
            r = w.jobs.get_run(run_id=sync_run_id)
            state = (r.state.life_cycle_state.value if r.state and r.state.life_cycle_state
                     else "UNKNOWN")
        except Exception as e:
            state = None
            st.caption(f"Could not fetch status of run {sync_run_id}: {e}")
        if state in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
            result = (r.state.result_state.value if r.state and r.state.result_state
                      else state)
            final = {"run_id": sync_run_id, "result": result,
                     "msg": (r.state.state_message if r.state else "") or result,
                     "url": r.run_page_url if r and r.run_page_url else None}
            st.session_state["sync_final"] = final
    if final is not None:
        if final["result"] == "SUCCESS":
            st.success(f"Sync complete (run {final['run_id']}) — "
                       f"tables loaded into {sync_target}")
        else:
            st.error(f"Sync failed (run {final['run_id']}): {final['msg']}")
        if final["url"]:
            st.link_button("Open run details", final["url"])
        if st.button("Dismiss sync status"):
            st.session_state.pop("sync_run_id", None)
            st.session_state.pop("sync_target", None)
            st.session_state.pop("sync_final", None)
            try:
                st.rerun(scope="fragment")
            except TypeError:
                st.rerun()
        return
    if r is not None:
        with st.status(f"Sync running (run {sync_run_id})...", expanded=True) as status:
            st.write("You can keep using this page — the sync runs as a job and "
                     "survives interactions and refreshes. This panel refreshes "
                     "itself every few seconds; open the run page for live logs.")
        if r.run_page_url:
            st.link_button("Open run details", r.run_page_url)
        st.button("Refresh status now")  # manual fallback: clicking re-polls


if hasattr(st, "fragment"):
    _render_sync_status = st.fragment(run_every=STATUS_POLL_SECONDS)(_render_sync_status)
_render_sync_status()

st.subheader("Scheduled syncs")
lookup_client = st.text_input("Client name to look up", placeholder="cymetrix")
if lookup_client.strip():
    lookup_client = lookup_client.strip()
    managed = scheduled_jobs_for(client=lookup_client)
    # surface the client's default app catalog even when it has no schedule
    default_cat = f"{lookup_client}_atlan_lakehouse"
    scheduled_cats = {cat for cat in (_job_catalog(j, fetch_full=True)[0] for j in managed) if cat}
    try:
        has_default = catalog_exists(default_cat)
    except Exception:
        has_default = False
    if has_default and default_cat not in scheduled_cats:
        st.write(f"**{default_cat}** — exists, no recurring sync scheduled")
    if not managed:
        st.caption(f"No scheduled syncs found for client '{lookup_client}'.")
    for j in managed:
        s = j.settings
        if not (s.tasks or []):
            try:  # list results may omit tasks/schedule — read the full job
                s = w.jobs.get(j.job_id).settings
            except Exception:
                pass
        job_catalog, tags = _job_catalog(j, fetch_full=True)
        sch = getattr(s, "schedule", None)
        cron_txt = getattr(sch, "quartz_cron_expression", "") if sch else ""
        tz_txt = getattr(sch, "timezone_id", "") if sch else ""
        paused = getattr(sch, "pause_status", None)
        paused_val = getattr(paused, "value", paused) if paused is not None else ""
        active = paused_val != "PAUSED"
        period = " ".join(x for x in (tags.get("atlan_sync_freq", "").lower(),
                                      f"x{tags.get('atlan_sync_times', '')}" if tags.get("atlan_sync_times") else "") if x)
        schema_txt = ""
        try:
            for t in (s.tasks or []):
                if t.notebook_task and t.notebook_task.base_parameters:
                    schema_txt = t.notebook_task.base_parameters.get("target_schema", "")
                    break
        except Exception:
            pass
        status_txt = "Active — refreshing periodically" if active else "Paused — not refreshing"
        c1, c2, c3, c4, c5, c6 = st.columns([3, 4, 1, 1, 1, 1])
        cat_label = job_catalog or getattr(s, "name", "") or str(j.job_id)
        c1.write(f"**{cat_label}**" + (f".{schema_txt}" if schema_txt else ""))
        c2.write(f"`{cron_txt}` ({tz_txt})" + (f" — {period}" if period else "") + f" — **{status_txt}**")
        if c3.button("Pause" if active else "Resume", key=f"tog-{j.job_id}"):
            try:
                w.jobs.update(job_id=j.job_id, new_settings=jobs.JobSettings(
                    schedule=jobs.CronSchedule(
                        quartz_cron_expression=cron_txt,
                        timezone_id=tz_txt,
                        pause_status=PAUSE_PAUSED if active else PAUSE_UNPAUSED)))
                st.rerun()
            except Exception as e:
                st.error(f"Could not update job {j.job_id}: {e}")
        if c4.button("Delete", key=f"del-{j.job_id}"):
            try:
                w.jobs.delete(j.job_id)
                st.rerun()
            except Exception as e:
                st.error(f"Could not delete job {j.job_id}: {e}")
        c5.link_button("Open", f"{w.config.host}/jobs/{j.job_id}")
        if c6.button("Run now", key=f"run-{j.job_id}"):
            try:
                r = w.jobs.run_now(job_id=j.job_id)
                rid = getattr(r, "run_id", None)
                if rid:
                    # track it in the auto-refreshing status panel above
                    st.session_state["sync_run_id"] = rid
                    st.session_state["sync_target"] = (f"{job_catalog}.{schema_txt}"
                                                      if job_catalog
                                                      else "the scheduled job's target")
                    st.session_state.pop("sync_final", None)
                st.rerun()
            except Exception as e:
                st.error(f"Could not start run: {e}")

st.caption(f"Jobs listed here are managed by this app (tag created_by={APP_TAG}); the "
           "sync code they run lives inside the app package and is not editable "
           "from the workspace.")
