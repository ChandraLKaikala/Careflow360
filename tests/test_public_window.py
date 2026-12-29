"""Publication tests use generated rows and a simulated SQL transport, with no secrets."""
import json
import os
import sqlite3
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from public_data import refresh as runner

SHA = "c" * 40
ROWS = [{"code": code, "week_ending": "2026-12-12"} for code in ("a", "b")]
OK = [["2", "2", "2", "true"]]


def window(fetch, today):
    first = today - timedelta(weeks=8)
    saturday = first + timedelta(days=(5 - first.weekday()) % 7)
    return [{**dict.fromkeys(runner.source._FIELDS), "week_ending": str(saturday), "jurisdiction": state,
             "icu_beds": 5, "icu_reporting_pct": 95.0}
            for state in runner.source._JURISDICTIONS]


class PublicWindowTests(unittest.TestCase):
    def test_later_fetch_cannot_regress_gold_week(self):
        # Exercise the actual insertion predicate with ISO dates in local SQL.
        now = datetime.now(timezone.utc).isoformat()
        for current, inserted in [(None, 1), ("2026-12-05", 1), ("2026-12-12", 1), ("2026-12-19", 0)]:
            with self.subTest(current=current), sqlite3.connect(":memory:") as db:
                db.execute("CREATE TABLE snapshots(snapshot_id, observed_at, payload, name, url, revision)")
                db.execute("CREATE TABLE gold(week_ending)")
                if current:
                    db.execute("INSERT INTO gold VALUES (?)", (current,))

                def execute(statement, params=None):
                    if statement.startswith("INSERT INTO"):
                        sql = statement.replace(runner.SCHEMA + ".", "").replace(" AS TIMESTAMP)", " AS TEXT)")
                        sql = sql.replace(" AS DATE)", " AS TEXT)")
                        db.execute(sql, params)
                        return []
                    if statement.startswith("SELECT snapshot_id, sha2"):
                        return [list(row) for row in db.execute(
                            "SELECT snapshot_id, snapshot_id, revision, observed_at, name, url, '1' FROM snapshots")]
                    return OK

                with patch.object(runner, "install"), patch.object(runner, "statement", side_effect=execute):
                    if inserted:
                        runner.publish(ROWS, now, SHA)
                        runner.publish(ROWS, now, SHA)
                    else:
                        with self.assertRaisesRegex(ValueError, "readback"):
                            runner.publish(ROWS, now, SHA)
                self.assertEqual(db.execute("SELECT count(*) FROM snapshots").fetchone()[0], inserted)

    def test_partial_geography_cannot_be_staged(self):
        with TemporaryDirectory() as scratch, patch.dict(os.environ, {
                "RUNNER_TEMP": scratch, "GITHUB_SHA": SHA, "GITHUB_REF": "refs/heads/main",
        }), patch.object(runner.source, "feed", side_effect=lambda f, d: window(f, d)[1:]):
            with self.assertRaisesRegex(ValueError, "Incomplete"):
                runner.main("fetch")
            self.assertFalse((Path(scratch) / "public-window.json").exists())

    def test_no_unreviewed_network_target(self):
        with patch.object(runner, "request_json") as send:
            for url in ("http://" + runner.source.HOST, "https://user@" + runner.source.HOST,
                        "https://" + runner.source.HOST + ".invalid"):
                with self.assertRaises(ValueError):
                    runner.fetch(url)
            with patch.dict(os.environ, {"DATABRICKS_HOST": "https://example.invalid"}):
                with self.assertRaises(ValueError):
                    runner.statement("SELECT 1")
            send.assert_not_called()

    def test_reordering_does_not_issue_another_snapshot(self):
        self.assertEqual(runner.pack(ROWS), runner.pack(ROWS[::-1]))
        self.assertNotEqual(runner.pack(ROWS), runner.pack(ROWS[:1]))
        for rows in [[], [None], [{}], ROWS * 2, [{"n": float("nan")}], ROWS * runner.MAX_ROWS]:
            with self.assertRaises(ValueError):
                runner.pack(rows)

    def test_incomplete_or_stale_candidate_is_never_installed(self):
        now = datetime.now(timezone.utc)
        with patch.object(runner, "install") as install, patch.object(runner, "statement") as sql:
            for offset in (-31, 4):
                with self.assertRaises(ValueError):
                    runner.publish(ROWS, (now + timedelta(minutes=offset)).isoformat(), SHA)
            sql.assert_not_called()
            for invalid in ([], [["2", "1", "1", "true"]], [["2", "2", "0", "true"]],
                            [["2", "2", "2", "false"]], OK * 2):
                sql.return_value = invalid
                with self.assertRaises(ValueError):
                    runner.publish(ROWS, now.isoformat(), SHA)
            install.assert_not_called()

    def test_foreign_objects_stop_bootstrap(self):
        for existing in (([], [["another project"]]), ([], [[runner.MARKER]], [["gold", None]])):
            with patch.object(runner, "statement", side_effect=existing) as sql:
                with self.assertRaises(ValueError):
                    runner.install()
                self.assertEqual(sql.call_count, len(existing))

    def test_sql_bindings_and_post_commit_reconciliation(self):
        now = datetime.now(timezone.utc).isoformat()
        rows = [{"week_ending": "2026-12-12", "value": "'; SELECT 9 --"}]
        expected = [["1", "1", "1", "true"]]
        snapshot = runner.digest(runner.pack(rows))
        for observed in (snapshot, "incorrect"):
            proof = [[snapshot, observed, SHA, now, runner.source.SOURCE_NAME, runner.source.SOURCE_URL, "1"]]
            with patch.object(runner, "install"), patch.object(runner, "statement",
                    side_effect=[expected, [], expected, proof]) as sql:
                if observed == snapshot:
                    runner.publish(rows, now, SHA)
                else:
                    with self.assertRaises(ValueError):
                        runner.publish(rows, now, SHA)
                insert, parameters = sql.call_args_list[1].args
                self.assertNotIn("SELECT 9", insert)
                self.assertEqual(parameters["id"], snapshot)
                self.assertEqual(json.loads(json.loads(parameters["payload"])[0]), rows[0])

    def test_publish_rechecks_staged_size_and_fetch_payload_digest(self):
        with (
            TemporaryDirectory() as scratch,
            patch.dict(os.environ, {"RUNNER_TEMP": scratch, "GITHUB_SHA": SHA, "GITHUB_REF": "refs/heads/main"}),
            patch.object(runner.source, "feed", side_effect=window),
            patch.object(runner, "publish") as publish,
        ):
            runner.main("fetch")
            path = Path(scratch) / "public-window.json"
            content = path.read_text()
            os.environ["CDC_SNAPSHOT_DIGEST"] = runner.hashlib.sha256(path.read_bytes()).hexdigest()
            runner.main("publish")
            publish.assert_called_once()
            publish.reset_mock()
            path.write_text(content.replace('"icu_beds":5', '"icu_beds":6'))
            with self.assertRaisesRegex(ValueError, "validation digest"):
                runner.main("publish")
            path.write_text(" " * (2 * runner.MAX_SIZE + 201))
            with self.assertRaisesRegex(ValueError, "Oversized staged"):
                runner.main("publish")
            publish.assert_not_called()

    def test_dashboard_sources_are_local_public_views(self):
        paths = [path for path in Path(runner.__file__).parent.glob("*.lvdash.json")
                 if not path.name.endswith("_history.lvdash.json")]
        self.assertEqual(len(paths), 1)
        dashboard = json.loads(paths[0].read_text())
        datasets = {item["name"]: item for item in dashboard["datasets"]}
        referenced = set()
        for page in dashboard["pages"]:
            source = {"Current": runner.SCHEMA + ".gold",
                      "History": runner.SCHEMA + "_history.observations"}[page["displayName"]]
            for entry in page["layout"]:
                for widget_query in entry["widget"].get("queries", []):
                    name = widget_query["query"]["datasetName"]
                    referenced.add(name)
                    query = "".join(datasets[name]["queryLines"]).replace("`", "")
                    self.assertIn(source, query)
                    self.assertTrue(query.startswith(("SELECT ", "WITH ")))
        self.assertEqual(referenced, set(datasets))

    def test_marked_external_objects_and_duplicate_inventory_are_rejected(self):
        marker = runner.MARKER
        candidates = [
            [["snapshots", marker, "EXTERNAL", "DELTA"]],
            [["snapshots", marker, "MANAGED", "PARQUET"]],
            [["snapshots", marker, "MANAGED", "DELTA"]] * 2,
            [["gold", marker + " " + runner.digest(runner.definitions(runner.SCHEMA + ".")["gold"]),
              "MANAGED", "DELTA"]],
        ]
        for inventory in candidates:
            with self.subTest(inventory=inventory), patch.object(runner, "statement", side_effect=[[], [[marker]], inventory]) as sql:
                with self.assertRaises(ValueError):
                    runner.install()
                self.assertEqual(sql.call_count, 3)

    def test_public_refresh_rejects_missing_or_invalid_attribution(self):
        now = datetime.now(timezone.utc).isoformat()
        snapshot = runner.digest(runner.pack(ROWS))
        valid = [snapshot, snapshot, SHA, now, runner.source.SOURCE_NAME, runner.source.SOURCE_URL, "1"]
        for receipt in (valid[:4], [*valid[:2], "wrong", *valid[3:]],
                        [*valid[:3], "invalid-time", *valid[4:]],
                        [*valid[:4], "foreign", *valid[5:]], [*valid[:5], "https://example.invalid", valid[-1]]):
            with self.subTest(receipt=receipt), patch.object(runner, "install"), patch.object(
                    runner, "statement", side_effect=[OK, [], OK, [receipt]]):
                with self.assertRaisesRegex(ValueError, "readback"):
                    runner.publish(ROWS, now, SHA)

    def test_current_managed_table_and_reviewed_views_are_reused(self):
        inventory = [["snapshots", runner.MARKER, "MANAGED", "DELTA"]]
        inventory.extend([key, runner.MARKER + " " + runner.digest(query), "VIEW", "UNKNOWN_DATA_SOURCE_FORMAT"]
                         for key, query in runner.definitions(runner.SCHEMA + ".").items())
        definitions = [[name, sql.strip()] for name, sql in runner.definitions(runner.SCHEMA + ".").items()]
        with patch.object(runner, "statement", side_effect=[[], [[runner.MARKER]], inventory, definitions]) as sql:
            runner.install()
        self.assertEqual(sql.call_count, 4)

    def test_identical_content_replay_keeps_its_original_audit_time_and_revision(self):
        now = datetime.now(timezone.utc)
        old = (now - timedelta(days=5)).isoformat()
        snapshot = runner.digest(runner.pack(ROWS))
        receipt = [[snapshot, snapshot, "b" * 40, old, runner.source.SOURCE_NAME, runner.source.SOURCE_URL, "1"]]
        with patch.object(runner, "install"), patch.object(runner, "statement", side_effect=[OK, [], OK, receipt]):
            runner.publish(ROWS, now.isoformat(), SHA)

    def test_duplicate_staged_observation_cannot_match_normalized_digest(self):
        fixture = '{"code":"wrong","code":"a"}'
        observed = datetime.now(timezone.utc).isoformat()
        digest = runner.digest(runner.pack([ROWS[0]]))
        stage = f'[{json.dumps(observed)},[{fixture}],{json.dumps(SHA)},{json.dumps(digest)}]'
        with TemporaryDirectory() as scratch, patch.dict(os.environ, {
                "RUNNER_TEMP": scratch, "GITHUB_SHA": SHA, "GITHUB_REF": "refs/heads/main",
        }), patch.object(runner, "publish") as publish:
            (Path(scratch) / "public-window.json").write_text(stage)
            with self.assertRaisesRegex(ValueError, "Duplicate JSON field"):
                runner.main("publish")
            publish.assert_not_called()

    def test_matching_comment_does_not_authorize_drifted_view_sql(self):
        definitions = runner.definitions(runner.SCHEMA + ".")
        inventory = [["snapshots", runner.MARKER, "MANAGED", "DELTA"]]
        inventory.extend([name, runner.MARKER + " " + runner.digest(query), "VIEW", "UNKNOWN_DATA_SOURCE_FORMAT"]
                         for name, query in definitions.items())
        witnessed = [[name, query.strip()] for name, query in definitions.items()]
        witnessed[0][1] += " WHERE false"
        with patch.object(runner, "statement", side_effect=[[], [[runner.MARKER]], inventory, witnessed]) as sql:
            with self.assertRaisesRegex(ValueError, "view definition"):
                runner.install()
            self.assertEqual(sql.call_count, 4)

    def test_sql_projection_evidence_needs_canonical_decimal_count(self):
        for gold in (" 2", "02", "+2", 2):
            with self.subTest(gold=gold), self.assertRaisesRegex(ValueError, "projection checks"):
                runner.verify([["2", "2", gold, "true"]], 2)

    def test_fetch_does_not_reach_unreviewed_cdc_resources(self):
        with patch.object(runner, "request_json") as send:
            with self.assertRaisesRegex(ValueError, "public endpoint"):
                runner.fetch("https://data.cdc.gov/resource/unreviewed.json")
            send.assert_not_called()

    def test_snapshot_stage_requires_protected_ref_before_fetching(self):
        with TemporaryDirectory() as scratch, patch.dict(os.environ, {
                "RUNNER_TEMP": scratch, "GITHUB_SHA": SHA, "GITHUB_REF": "refs/heads/other",
        }), patch.object(runner.source, "feed") as fetch:
            with self.assertRaisesRegex(ValueError, "source revision or branch"):
                runner.main("fetch")
            fetch.assert_not_called()

    def test_staged_timestamp_is_covered_by_the_digest(self):
        with TemporaryDirectory() as scratch, patch.dict(os.environ, {
                "RUNNER_TEMP": scratch, "GITHUB_SHA": SHA, "GITHUB_REF": "refs/heads/main",
        }), patch.object(runner.source, "feed", side_effect=window), patch.object(runner, "publish") as publish:
            runner.main("fetch")
            path = Path(scratch) / "public-window.json"
            envelope = json.loads(path.read_text())
            envelope[0] = "2026-12-25T00:00:00+00:00"
            path.write_text(json.dumps(envelope))
            with self.assertRaisesRegex(ValueError, "validation digest"):
                runner.main("publish")
            publish.assert_not_called()

    def test_new_snapshot_cannot_claim_an_unrelated_revision(self):
        now = datetime.now(timezone.utc).isoformat()
        snapshot = runner.digest(runner.pack(ROWS))
        receipt = [[snapshot, snapshot, "b" * 40, now, runner.source.SOURCE_NAME, runner.source.SOURCE_URL, "1"]]
        with patch.object(runner, "install"), patch.object(runner, "statement", side_effect=[OK, [], OK, receipt]):
            with self.assertRaisesRegex(ValueError, "origin revision"):
                runner.publish(ROWS, now, SHA)

    def test_fetch_supports_both_reviewed_cdc_history_feeds_and_metadata(self):
        with patch.object(runner, "request_json", return_value=[]) as send:
            for dataset in ("ua7e-t2fy", "rhwp-grxi"):
                runner.fetch(f"https://data.cdc.gov/resource/{dataset}.json?%24limit=1")
                runner.fetch(f"https://data.cdc.gov/api/views/{dataset}.json")
        self.assertEqual(send.call_count, 4)

    def test_duplicate_latest_receipts_cannot_certify_a_snapshot(self):
        now = datetime.now(timezone.utc).isoformat()
        snapshot = runner.digest(runner.pack(ROWS))
        receipt = [[snapshot, snapshot, SHA, now, runner.source.SOURCE_NAME, runner.source.SOURCE_URL, "2"]]
        with patch.object(runner, "install"), patch.object(runner, "statement", side_effect=[OK, [], OK, receipt]) as sql:
            with self.assertRaisesRegex(ValueError, "readback"):
                runner.publish(ROWS, now, SHA)
            self.assertIn("COUNT(*) OVER (PARTITION BY observed_at)", sql.call_args.args[0])

    def test_publish_rechecks_complete_rows_even_with_matching_envelope_digest(self):
        now = datetime.now(timezone.utc)
        rows = window(None, now.date())
        for invalid in (rows[:-1], [{**rows[0], "week_ending":rows[0]["week_ending"].replace("-", "")}, *rows[1:]]):
            with self.subTest(rows=len(invalid)), TemporaryDirectory() as scratch, patch.dict(os.environ, {
                "RUNNER_TEMP": scratch, "GITHUB_SHA": SHA, "GITHUB_REF": "refs/heads/main",
            }), patch.object(runner, "publish") as publish:
                observed = now.isoformat()
                envelope = [observed, invalid, SHA, runner.staged_digest(observed, SHA, runner.pack(invalid))]
                (Path(scratch) / "public-window.json").write_text(json.dumps(envelope))
                with self.assertRaisesRegex(ValueError, "CDC reporting window"):
                    runner.main("publish")
                publish.assert_not_called()
