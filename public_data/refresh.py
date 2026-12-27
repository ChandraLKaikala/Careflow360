"""Stage one public observation window, then publish via the existing SQL warehouse."""
import hashlib
import json
import math
import os
import stat
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

if __package__:
    from . import source
else:
    import source

SCHEMA = "workspace.careflow360_public"
WORKSPACE = "https://dbc-11dcf304-ed66.cloud.databricks.com"
WAREHOUSE = "0b79d2324706010c"
SQL_POLL_BUDGET_SECONDS = 120
SQL_REQUEST_TIMEOUT_SECONDS = 40
SQL_POLL_INTERVAL_SECONDS = 3
MAX_ROWS = 456
MAX_SIZE = 900_000
CDC_PATHS = frozenset({
    "/resource/ua7e-t2fy.json", "/resource/rhwp-grxi.json",
    "/api/views/ua7e-t2fy.json", "/api/views/rhwp-grxi.json",
})
MARKER = "Public source window v1 " + source.HOST
BRONZE = """
SELECT explode(from_json(payload, 'array<string>')) AS record_json,
       observed_at, snapshot_id, source_name, source_url, source_revision
FROM (SELECT * FROM {table} ORDER BY observed_at DESC, snapshot_id DESC LIMIT 1)
"""
# Compare the proposed window and both typed projections before making it visible.
QUALITY = """SELECT (SELECT count(*) FROM {p}bronze), (SELECT count(*) FROM {p}silver), count(*),
       (count(*) = count(DISTINCT jurisdiction) AND count_if(jurisdiction = 'USA') = 1
        AND count(week_ending) = count(*) AND min(week_ending) = max(week_ending)
        AND max(week_ending) = (SELECT max(week_ending) FROM {p}silver)
        AND count(*) = (SELECT count(*) FROM {p}silver WHERE week_ending =
                        (SELECT max(week_ending) FROM {p}silver))) AS valid FROM {p}gold"""


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def encode(value):
    return json.dumps(value, ensure_ascii=True, allow_nan=False, sort_keys=True, separators=(",", ":"))


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def unique_fields(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON field")
        result[key] = value
    return result


def invalid_constant(_):
    raise ValueError("Non-finite JSON constant")


def finite_float(value):
    parsed = float(value)
    if not math.isfinite(parsed):
        raise ValueError("Non-finite JSON number")
    return parsed


def open_staged(path):
    """Only consume ordinary runner files. Avoid following links or waiting on pipes."""
    if path.is_symlink() or not path.is_file():
        raise ValueError("Expected a regular public staging file")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    handle = os.open(path, flags)
    try:
        if not stat.S_ISREG(os.fstat(handle).st_mode):
            raise ValueError("Expected a regular public staging file")
        return os.fdopen(handle, "rb")
    except BaseException:
        os.close(handle)
        raise


def request_json(request, limit, *, timeout=SQL_REQUEST_TIMEOUT_SECONDS, parse_float=finite_float):
    with build_opener(NoRedirect()).open(request, timeout=timeout) as response:
        data = response.read(limit + 1)
        lengths = response.headers.get_all("Content-Length", [])
        if (response.status != 200 or len(data) > limit
                or lengths and (len(lengths) != 1 or not re.fullmatch(r"[0-9]+", lengths[0])
                                or int(lengths[0]) != len(data))):
            raise ValueError("Unexpected response status or size")
        return json.loads(data, object_pairs_hook=unique_fields, parse_constant=invalid_constant, parse_float=parse_float)


def fetch(url):
    parsed = urlsplit(url)
    if (parsed.scheme != "https" or parsed.netloc != source.HOST or parsed.fragment
            or parsed.path not in CDC_PATHS):
        raise ValueError("Unexpected public endpoint")
    return request_json(Request(url, headers={
        "User-Agent": "DatabricksFreeEditionStudy/1.0 (github.com/ChandraLKaikala/Careflow360)",
        "Accept": "application/json",
    }), 8_000_000, parse_float=Decimal)


def pack(rows):
    if not isinstance(rows, list) or not 1 <= len(rows) <= MAX_ROWS:
        raise ValueError("Missing or oversized observation window")
    if any(not isinstance(row, dict) or not row for row in rows):
        raise ValueError("Missing record")
    records = sorted(map(encode, rows))
    payload = encode(records)
    if len(set(records)) != len(records) or len(payload) > MAX_SIZE:
        raise ValueError("Duplicate record or excessive payload")
    return payload


def statement_rows(envelope):
    def valid_int(container, key, allowed):
        value = container.get(key)
        return key not in container or (type(value) is int and value in allowed)

    manifest = envelope.get("manifest", {})
    data = envelope.get("result", {})
    if not isinstance(manifest, dict) or not isinstance(data, dict) or manifest.get("truncated", False) is not False:
        raise RuntimeError("Warehouse result is incomplete. Inspect the statement in query history.")
    rows = data.get("data_array", [])
    if not isinstance(rows, list) or any(not isinstance(row, list) for row in rows) or len(rows) > 20:
        raise RuntimeError("Warehouse result is incomplete. Inspect the statement in query history.")
    width = len(rows[0]) if rows else None
    schema = manifest.get("schema")
    if (width == 0 or manifest.get("format", "JSON_ARRAY") != "JSON_ARRAY"
            or any(len(row) != width or any(cell is not None and not isinstance(cell, str) for cell in row)
            for row in rows)
            or ("schema" in manifest and (not isinstance(schema, dict)
                or type(schema.get("column_count")) is not int
                or schema["column_count"] < 0
                or (width is not None and schema["column_count"] != width)))):
        raise RuntimeError("Warehouse result is incomplete. Inspect the statement in query history.")
    chunks = manifest.get("chunks")
    if "chunks" in manifest:
        if not isinstance(chunks, list) or len(chunks) != int(bool(rows)):
            raise RuntimeError("Warehouse result is incomplete. Inspect the statement in query history.")
        if chunks and (not isinstance(chunks[0], dict)
                       or any(type(chunks[0].get(key)) is not int or chunks[0][key] != value
                              for key, value in (("row_count", len(rows)), ("row_offset", 0), ("chunk_index", 0)))):
            raise RuntimeError("Warehouse result is incomplete. Inspect the statement in query history.")
    sizes = [manifest["total_byte_count"]] if "total_byte_count" in manifest else []
    if "byte_count" in data:
        sizes.append(data["byte_count"])
    if chunks and "byte_count" in chunks[0]:
        sizes.append(chunks[0]["byte_count"])
    if any(type(size) is not int or size < 0 or size != sizes[0] for size in sizes):
        raise RuntimeError("Inconsistent inline warehouse byte counts")
    if (not valid_int(manifest, "total_row_count", {len(rows)})
            or not valid_int(manifest, "total_chunk_count", {int(bool(rows))})
            or not valid_int(data, "row_count", {len(rows)})
            or not valid_int(data, "row_offset", {0})
            or not valid_int(data, "chunk_index", {0})
            or data.get("external_links") not in (None, [])
            or any(data.get(key) is not None for key in ("next_chunk_index", "next_chunk_internal_link"))):
        raise RuntimeError("Warehouse result is incomplete. Inspect the statement in query history.")
    if "schema" in manifest and "columns" in schema:
        columns = schema["columns"]
        if (not isinstance(columns, list) or len(columns) != schema["column_count"]
                or any(not isinstance(column, dict) or ("position" in column and (
                    type(column["position"]) is not int or column["position"] != index))
                       for index, column in enumerate(columns))):
            raise RuntimeError("Warehouse result schema is incomplete. Inspect the statement in query history.")
    return rows


def statement(sql, params=None):
    if os.environ.get("DATABRICKS_HOST", "").rstrip("/") != WORKSPACE or not os.getenv("DATABRICKS_TOKEN"):
        raise ValueError("Expected the bound workspace and its protected credentials")

    def api(path, body=None, *, timeout=SQL_REQUEST_TIMEOUT_SECONDS):
        return request_json(Request(WORKSPACE + "/api/2.0/sql/statements" + path,
            data=encode(body).encode() if body else None,
            headers={"Authorization": "Bearer " + os.environ["DATABRICKS_TOKEN"],
                     "Content-Type": "application/json"}), 2_000_000, timeout=timeout)

    result = api("", {"warehouse_id": WAREHOUSE, "statement": sql,
                      "parameters": [{"name": key, "value": value} for key, value in (params or {}).items()],
                      "wait_timeout": "20s", "on_wait_timeout": "CONTINUE", "row_limit": 20})
    sid = result.get("statement_id") if isinstance(result, dict) else None
    if not isinstance(sid, str) or not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", sid):
        raise ValueError("Unexpected statement ID")
    terminal = False
    try:
        deadline = time.monotonic() + SQL_POLL_BUDGET_SECONDS
        while result["status"]["state"] in {"PENDING", "RUNNING"}:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(remaining, SQL_POLL_INTERVAL_SECONDS))
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            result = api("/" + sid, timeout=min(remaining, SQL_REQUEST_TIMEOUT_SECONDS))
            if not isinstance(result, dict) or result.get("statement_id") != sid:
                raise RuntimeError("Warehouse polling returned a different statement identity")
        state = result["status"]["state"]
        terminal = state in {"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"}
        if terminal and time.monotonic() >= deadline:
            raise RuntimeError("Warehouse response exceeded the polling budget. Check query history.")
        if state == "SUCCEEDED" and result["status"].get("error") is not None:
            raise RuntimeError("Warehouse statement returned contradictory status evidence.")
        if not terminal:
            raise RuntimeError(
                f"Warehouse statement {sid} did not finish. Verify its final state before retrying."
            )
    finally:
        if not terminal:
            # A cancellation request can race a commit. It does not attest rollback.
            # The cancel endpoint can return an empty body.
            cancel = Request(WORKSPACE + "/api/2.0/sql/statements/" + sid + "/cancel",
                headers={"Authorization": "Bearer " + os.environ["DATABRICKS_TOKEN"]},
                method="POST")
            try:
                with build_opener(NoRedirect()).open(cancel, timeout=10):
                    pass
            except (OSError, ValueError):
                print(f"Could not confirm cancellation request for statement {sid}", file=sys.stderr)
    print("Warehouse statement", sid, state, flush=True)
    if state != "SUCCEEDED":
        raise RuntimeError("Warehouse execution failed or incomplete. Inspect the statement in query history.")
    return statement_rows(result)


def definitions(prefix):
    return {
        "bronze": BRONZE.format(table=prefix + "snapshots"),
        "silver": source.SILVER_SQL.format(bronze=prefix + "bronze"),
        "gold": source.GOLD_SQL.format(silver=prefix + "silver"),
    }


def preflight(params):
    candidate = """SELECT :payload AS payload, :id AS snapshot_id,
        CAST(:observed AS TIMESTAMP) AS observed_at, :name AS source_name,
        :url AS source_url, :revision AS source_revision"""
    views = ", ".join(f"{k} AS ({sql})" for k, sql in definitions("").items())
    return statement(f"WITH snapshots AS ({candidate}), {views} " + QUALITY.format(p=""), params)


def verify(result, count):
    if (len(result) != 1 or len(result[0]) != 4 or result[0][0:2] != [str(count)] * 2
            or not isinstance(result[0][2], str) or not re.fullmatch(r"[1-9][0-9]{0,2}", result[0][2])
            or not 0 < int(result[0][2]) <= count or result[0][3] != "true"):
        raise ValueError("Bronze, Silver and Gold projection checks failed")


def install():
    # Existing unrelated objects must never be replaced, even on a retry.
    statement(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA} COMMENT '{MARKER}'")
    owner = statement("SELECT comment FROM workspace.information_schema.schemata WHERE schema_name = :schema",
                      {"schema": SCHEMA.split(".")[1]})
    if owner != [[MARKER]]:
        raise ValueError("Public schema ownership marker missing")
    objects = definitions(SCHEMA + ".")
    expected = {"snapshots": [MARKER, "MANAGED", "DELTA"]}
    expected.update({key: [MARKER + " " + digest(query), "VIEW", "UNKNOWN_DATA_SOURCE_FORMAT"]
                     for key, query in objects.items()})
    inventory = statement(
        "SELECT table_name, comment, table_type, data_source_format FROM workspace.information_schema.tables "
        "WHERE table_schema = :schema", {"schema": SCHEMA.split(".")[1]},
    )
    current = set()
    for row in inventory:
        if len(row) != 4 or not isinstance(row[0], str) or row[0] in current or expected.get(row[0]) != row[1:]:
            raise ValueError("Unrecognized object or view revision. Review migration before publishing.")
        current.add(row[0])
    existing_views = current & objects.keys()
    if existing_views:
        views = statement(
            "SELECT table_name, view_definition FROM workspace.information_schema.views "
            "WHERE table_schema = :schema", {"schema": SCHEMA.split(".")[1]},
        )
        expected_views = sorted([key, objects[key].strip()] for key in existing_views)
        if (len(views) != len(expected_views) or any(
                len(row) != 2 or not all(isinstance(value, str) for value in row) for row in views
        ) or sorted(views) != expected_views):
            raise ValueError("Existing public view definition differs from the reviewed SQL.")
    if "snapshots" not in current:
        statement(f"""CREATE TABLE {SCHEMA}.snapshots (
            snapshot_id STRING NOT NULL, observed_at TIMESTAMP NOT NULL, payload STRING NOT NULL,
            source_name STRING NOT NULL, source_url STRING NOT NULL, source_revision STRING NOT NULL
        ) USING DELTA COMMENT '{MARKER}'""")
    for key, query in objects.items():
        if key not in current:
            marker = expected[key][0]
            statement(f"CREATE VIEW {SCHEMA}.{key} COMMENT '{marker}' AS {query}")


def parameters(rows, observed, revision):
    if not re.fullmatch("[a-f0-9]{40}", revision):
        raise ValueError("Missing source commit")
    payload = pack(rows)
    return dict(id=digest(payload), observed=observed, payload=payload, revision=revision,
                name=source.SOURCE_NAME, url=source.SOURCE_URL)


def staged_digest(observed, revision, payload):
    return digest(encode([observed, revision, payload]))


def utc_timestamp(value):
    if not isinstance(value, str) or not re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?(?:Z|\+00:00)", value):
        raise ValueError("Invalid UTC fetch timestamp")
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def publish(rows, observed, revision):
    instant = utc_timestamp(observed)
    now = datetime.now(timezone.utc)
    if instant.utcoffset() != timedelta(0) or not now - timedelta(minutes=30) <= instant <= now:
        raise ValueError("Stale or invalid fetch timestamp")
    params = parameters(rows, observed, revision)
    before = preflight(params)
    verify(before, len(rows))
    install()
    # One serialized writer. A retry with the same content does not create another window.
    statement(f"""INSERT INTO {SCHEMA}.snapshots
        SELECT :id, CAST(:observed AS TIMESTAMP), :payload, :name, :url, :revision
        WHERE NOT EXISTS (
          SELECT 1 FROM (SELECT snapshot_id, observed_at FROM {SCHEMA}.snapshots
                         ORDER BY observed_at DESC, snapshot_id DESC LIMIT 1)
          WHERE snapshot_id = :id OR observed_at >= CAST(:observed AS TIMESTAMP)
        ) AND NOT EXISTS (
          SELECT 1 FROM {SCHEMA}.gold WHERE week_ending > CAST(:latest_week AS DATE)
        )""", {**params, "latest_week": max(row["week_ending"] for row in rows)})
    after = statement(QUALITY.format(p=SCHEMA + "."))
    verify(after, len(rows))
    receipt = statement(f"""SELECT snapshot_id, sha2(payload, 256), source_revision, observed_at, source_name, source_url,
        COUNT(*) OVER (PARTITION BY observed_at)
        FROM {SCHEMA}.snapshots ORDER BY observed_at DESC, snapshot_id DESC LIMIT 1""")
    if (after != before or len(receipt) != 1 or len(receipt[0]) != 7
            or receipt[0][:2] != [params["id"]] * 2
            or not isinstance(receipt[0][2], str) or not re.fullmatch(r"[0-9a-f]{40}", receipt[0][2])
            or receipt[0][4:] != [source.SOURCE_NAME, source.SOURCE_URL, "1"]):
        raise ValueError("Current snapshot readback did not match the validated window")
    try:
        recorded_at = utc_timestamp(receipt[0][3])
    except (TypeError, ValueError) as exc:
        raise ValueError("Current snapshot readback has an invalid origin timestamp") from exc
    if recorded_at.utcoffset() != timedelta(0) or recorded_at > instant:
        raise ValueError("Current snapshot readback has an invalid origin timestamp")
    if recorded_at == instant and receipt[0][2] != revision:
        raise ValueError("Current snapshot readback has an unexpected origin revision")
    print(SCHEMA, "snapshot", params["id"], "origin", receipt[0][2], receipt[0][3],
          "Bronze / Silver / Gold", *after[0][:3])


def record_fetch(data):
    """Store the digest separately from the staged files in GitHub Actions."""
    if os.environ.get("GITHUB_ACTIONS") == "true":
        with Path(os.environ["GITHUB_OUTPUT"]).open("a", encoding="utf-8") as output:
            print("receipt_sha256=" + hashlib.sha256(data).hexdigest(), file=output)


def verify_fetch(data, variable):
    if (os.environ.get("GITHUB_ACTIONS") == "true"
            and os.environ.get(variable) != hashlib.sha256(data).hexdigest()):
        raise ValueError("Missing or mismatched protected fetch digest")


def main(command):
    if command == "fetch":
        stage_dir = os.getenv("RUNNER_TEMP")
        revision = os.getenv("GITHUB_SHA", "")
        if stage_dir and (os.getenv("GITHUB_REF") != "refs/heads/main"
                          or not re.fullmatch(r"[0-9a-f]{40}", revision)):
            raise ValueError("Unexpected source revision or branch")
        now = datetime.now(timezone.utc)
        rows = source.feed(fetch, now.date())
        source.verify_window(rows, now.date())
        source.verify_observations(rows)
        payload = pack(rows)
        print(source.SOURCE_NAME, len(rows), "validated records", digest(payload))
        if stage_dir:
            path = Path(stage_dir) / "public-window.json"
            observed = now.isoformat()
            staged = encode([observed, rows, revision, staged_digest(observed, revision, payload)]).encode()
            with path.open("xb") as output:
                output.write(staged)
            record_fetch(staged)
    elif command == "publish":
        path = Path(os.environ["RUNNER_TEMP"]) / "public-window.json"
        with open_staged(path) as input_file:
            staged = input_file.read(2 * MAX_SIZE + 201)
        if len(staged) > 2 * MAX_SIZE + 200:
            raise ValueError("Oversized staged public CDC snapshot")
        observed, rows, revision, fingerprint = json.loads(
            staged, object_pairs_hook=unique_fields, parse_constant=invalid_constant, parse_float=finite_float,
        )
        if revision != os.environ["GITHUB_SHA"] or os.environ["GITHUB_REF"] != "refs/heads/main":
            raise ValueError("Unexpected source revision or branch")
        if fingerprint != staged_digest(observed, revision, pack(rows)):
            raise ValueError("Staged public CDC snapshot does not match its validation digest")
        observed_at = utc_timestamp(observed)
        if observed_at.utcoffset() != timedelta(0):
            raise ValueError("Invalid staged CDC observation timestamp")
        source.verify_window(rows, observed_at.date())
        source.verify_observations(rows)
        verify_fetch(staged, "CDC_SNAPSHOT_DIGEST")
        publish(rows, observed, revision)
    else:
        raise ValueError("Specify fetch or publish")


if __name__ == "__main__":
    try:
        main(sys.argv[1])
    except HTTPError as exc:
        sys.exit(f"HTTP {exc.code} during public refresh")
    except (OSError, KeyError, ValueError, TypeError, IndexError) as exc:
        sys.exit(f"Public refresh stopped during {sys.argv[1:2]} ({type(exc).__name__})")
