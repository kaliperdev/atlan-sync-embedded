"""Source of truth for the sync logic, shipped INSIDE the app package.

The app materializes this notebook source into its service principal's
private workspace home (/Workspace/Users/<sp>/atlan_sync/atlan_sync) right
before creating or running any sync job. Workspace users never get edit
access to that materialized copy — only the app's service principal owns it
— and redeploying the app refreshes it from this file, so publisher updates
reach consumers automatically on the next submit.
"""

SYNC_NOTEBOOK_SOURCE = '''# Databricks notebook source
# MAGIC %md
# MAGIC # Atlan Lakehouse → Databricks Sync (embedded)
# MAGIC
# MAGIC Shipped inside the Atlan Sync app package and materialized by the app into
# MAGIC its service principal's private home directory. Loads all `gold` tables
# MAGIC from an Atlan Lakehouse tenant into a Databricks catalog and logs every run
# MAGIC to `_sync_log`.
# COMMAND ----------

# MAGIC %pip install pyiceberg pyarrow
# MAGIC dbutils.library.restartPython()
# COMMAND ----------

from pyiceberg.catalog import load_catalog
import re

def _ident(name):
    """Strict Unity Catalog identifier segment (catalog/schema/table name).
    Interpolated identifiers must never contain quotes or whitespace."""
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}", str(name or "")):
        raise ValueError("Invalid SQL identifier: %r" % (name,))
    return str(name)

def _principal(name):
    """Validate a grantee principal (user email or group name); no backticks
    or SQL metacharacters allowed."""
    n = str(name or "").strip()
    if not n or "`" in n or ";" in n or not re.fullmatch(r"[A-Za-z0-9._@ -]{1,255}", n):
        raise ValueError("Invalid grantee principal: %r" % (name,))
    return n

def _qid(name):
    """Backtick-quoted, validated identifier for interpolation into SQL."""
    return "`" + _ident(name) + "`"

def q(sql, **params):
    """Run SQL safely: identifiers are strictly validated and backtick-quoted
    before interpolation, and literal values are bound as named parameters
    (:name) — never interpolated into the SQL text."""
    return spark.sql(sql, args=params)

keys = ["client","tenant","client_id","catalog_name","oauth_scope",
        "secret_scope","secret_key","target_catalog","target_schema","extra_grantees",
        "admin_users","public_read"]
defaults = {"catalog_name":"context_store","oauth_scope":"PRINCIPAL_ROLE:lake_readers",
            "secret_scope":"atlan-sync","target_catalog":"atlan_lakehouse","target_schema":"gold",
            "extra_grantees":"","admin_users":"","public_read":"true"}
for k in keys:
    dbutils.widgets.text(k, defaults.get(k, ""))
p = {k: dbutils.widgets.get(k) for k in keys}

# The tenant is interpolated into the REST catalog URI below — restrict it to
# a plain hostname label so it can never point anywhere but *.atlan.com.
_tenant = str(p["tenant"] or "").strip()
if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]{0,62}", _tenant):
    raise ValueError("Invalid Atlan tenant: %r" % (p["tenant"],))

CLIENT_SECRET = dbutils.secrets.get(p["secret_scope"], p["secret_key"])
catalog = load_catalog(p["catalog_name"], **{
    "type": "rest",
    "uri": f"https://{_tenant}.atlan.com/api/polaris/api/catalog",
    "warehouse": p["catalog_name"],
    "credential": f"{p['client_id']}:{CLIENT_SECRET}",
    "scope": p["oauth_scope"],
})
print("Connected to Atlan Lakehouse.")
# COMMAND ----------

from pyspark.sql.types import ArrayType, NullType, StringType
from pyspark.sql import functions as F

TC, TS = _qid(p["target_catalog"]), _qid(p["target_schema"])
q(f"CREATE CATALOG IF NOT EXISTS {TC}")
q(f"CREATE SCHEMA IF NOT EXISTS {TC}.{TS}")
q(f"""CREATE TABLE IF NOT EXISTS {TC}.{TS}._sync_log (
    run_ts TIMESTAMP, client STRING, table_name STRING,
    status STRING, row_count BIGINT, detail STRING)""")

SCHEMA_GRANT_PERMS = {
    "read": "USE SCHEMA, SELECT",
    "edit": "USE SCHEMA, CREATE TABLE, SELECT, MODIFY",
}

def grant_on_schema(pr, perms):
    """GRANT on the target schema. The SQL is assembled from the validated,
    backtick-quoted schema (TC.TS), a validated principal (pr), and a fixed
    permission set (perms) — never from unvalidated input."""
    q("GRANT " + perms + " ON SCHEMA " + TC + "." + TS + " TO `" + pr + "`")

# run correlation id, per-table duration, source row counts.
# (ADD COLUMN IF NOT EXISTS is not valid SQL - check information_schema instead.)
try:
    _log_cols = {r[0] for r in q(
        "SELECT column_name FROM system.information_schema.columns "
        "WHERE table_catalog = :tc AND table_schema = :ts AND table_name = '_sync_log'",
        tc=_ident(p["target_catalog"]), ts=_ident(p["target_schema"])
    ).collect()}
    for _col, _typ in (("run_id", "STRING"), ("duration_s", "DOUBLE"), ("source_rows", "BIGINT")):
        if _col not in _log_cols:
            q(f"ALTER TABLE {TC}.{TS}._sync_log ADD COLUMN {_col} {_typ}")
except Exception as e:
    print(f"sync log column add skipped: {e}")

# Optional: make the client catalog visible and queriable by every account user
# ('account users' is the account-level group; workspace-local groups such
# as 'users' cannot hold Unity Catalog grants).
if p.get("public_read", "true").strip().lower() in ("true", "yes", "1"):
    try:
        q(f"GRANT USE CATALOG ON CATALOG {TC} TO `account users`")
        grant_on_schema("account users", SCHEMA_GRANT_PERMS["read"])
    except Exception as e:
        print(f"account users grants skipped: {e}")

# Admin users chosen in the sync app get full edit access.
for admin in [a.strip() for a in p.get("admin_users", "").split(",") if a.strip()]:
    try:
        _pr = _principal(admin)
        q(f"GRANT USE CATALOG, CREATE SCHEMA ON CATALOG {TC} TO `{_pr}`")
        grant_on_schema(_pr, SCHEMA_GRANT_PERMS["edit"])
    except Exception as e:
        print(f"admin grant skipped for {admin}: {e}")

# Extra grantees chosen in the sync app get full edit access on the catalog
# and schema (tables inherit SELECT/MODIFY from the schema). An entry may be
# "name:manage" to also grant MANAGE (grant/revoke permissions) on the
# catalog and schema; plain names still mean edit.
for entry in [g for g in p.get("extra_grantees", "").split(",") if g.strip()]:
    name, _, level = entry.strip().rpartition(":")
    if not name or level not in ("edit", "manage"):
        name, level = entry.strip(), "edit"
    try:
        _pr = _principal(name)
        q(f"GRANT USE CATALOG, CREATE SCHEMA ON CATALOG {TC} TO `{_pr}`")
        grant_on_schema(_pr, SCHEMA_GRANT_PERMS["edit"])
        if level == "manage":
            q(f"GRANT MANAGE ON CATALOG {TC} TO `{_pr}`")
            q(f"GRANT MANAGE ON SCHEMA {TC}.{TS} TO `{_pr}`")
    except Exception as e:
        print(f"extra grantee skipped: {name} ({str(e).splitlines()[0]})")

def fix_null_array_columns(sdf):
    for f in sdf.schema.fields:
        if isinstance(f.dataType, ArrayType) and isinstance(f.dataType.elementType, NullType):
            sdf = sdf.withColumn(f.name, F.col(f.name).cast(ArrayType(StringType())))
    return sdf
# COMMAND ----------

from datetime import datetime, timezone
import time, uuid

run_ts = datetime.now(timezone.utc)
sync_run_id = str(uuid.uuid4())
t_start = time.time()

source_tables = [n for (_, n) in catalog.list_tables("gold")]
LOG_SCHEMA = ("run_ts timestamp, client string, table_name string, status string, "
              "row_count long, detail string, run_id string, duration_s double, source_rows long")
log_rows = []
for table_name in source_tables:
    _ident(table_name)  # fail fast on source names that are not valid SQL identifiers
    t0 = time.time()
    try:
        it = catalog.load_table(("gold", table_name))
        # Source row count from the current Iceberg snapshot summary (no data load).
        try:
            snap = it.current_snapshot()
            source_rows = int(snap.summary.get("total-records")) if snap else None
        except Exception:
            source_rows = None
        df = it.scan().to_pandas()
        duration = round(time.time() - t0, 1)
        if df.empty:
            log_rows.append((run_ts, p["client"], table_name, "skipped_empty", 0,
                             "source has 0 rows", sync_run_id, duration, source_rows))
            continue
        sdf = fix_null_array_columns(spark.createDataFrame(df))
        sdf.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{TC}.{TS}.{table_name}")
        log_rows.append((run_ts, p["client"], table_name, "ok", len(df), None,
                         sync_run_id, duration, source_rows))
    except Exception as e:
        log_rows.append((run_ts, p["client"], table_name, "failed", None, str(e),
                         sync_run_id, round(time.time() - t0, 1), None))

# Flag previously synced tables that no longer exist in Atlan. They are kept
# in Databricks (never dropped automatically); check _sync_log to decide.
try:
    prev = {r.table_name for r in q(
        "SELECT DISTINCT table_name FROM " + TC + "." + TS + "._sync_log "
        "WHERE client = :client AND status IN ('ok', 'skipped_empty')",
        client=p["client"]).collect()}
    missing = prev - set(source_tables) - {"_sync_log"}
    for table_name in sorted(missing):
        log_rows.append((run_ts, p["client"], table_name, "missing_in_source", None,
                         "table no longer exists in Atlan - kept in Databricks, not dropped",
                         sync_run_id, None, None))
    if missing:
        print("Missing in Atlan (flagged, not dropped):", sorted(missing))
except Exception as e:
    print("missing-table check skipped:", str(e).splitlines()[0])

log_df = spark.createDataFrame(log_rows, schema=LOG_SCHEMA)
try:
    log_df.write.mode("append").saveAsTable(f"{TC}.{TS}._sync_log")
except Exception:
    # schema evolution fallback when ALTER TABLE ADD COLUMN was not permitted
    log_df.write.mode("append").option("mergeSchema", "true").saveAsTable(f"{TC}.{TS}._sync_log")

# Keep the freshly loaded tables compact (non-fatal).
try:
    for table_name in [r[2] for r in log_rows if r[3] == "ok"]:
        q(f"OPTIMIZE {TC}.{TS}.{table_name}")
    print("OPTIMIZE complete on loaded tables")
except Exception as e:
    print("OPTIMIZE skipped:", str(e).splitlines()[0])

# Manage-level grantees also get MANAGE on the schema's tables (including
# the ones this run just loaded).
for entry in [g for g in p.get("extra_grantees", "").split(",") if g.strip()]:
    name, _, level = entry.strip().rpartition(":")
    if not name or level != "manage":
        continue
    try:
        _pr = _principal(name)
        for r in q(f"SHOW TABLES IN {TC}.{TS}").collect():
            q(f"GRANT MANAGE ON TABLE {TC}.{TS}.{_qid(r.tableName)} TO `{_pr}`")
    except Exception as e:
        print(f"manage table grants skipped: {name} ({str(e).splitlines()[0]})")

print(f"Sync run {sync_run_id}: {len(log_rows)} table row(s) logged in {round(time.time() - t_start, 1)}s")
if any(r[3] == "failed" for r in log_rows):
    raise Exception("One or more tables failed. Check _sync_log.")
'''
