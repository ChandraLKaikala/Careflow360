"""Check schedule reporting without yielding to unrelated manual successes."""

from datetime import datetime, timedelta, timezone
import json
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from databricks_schedule_status import latest_daily_tick, recent_runs, scheduled_task_timings, summarize


UTC = timezone.utc


def fake_run(run_id, when, trigger="PERIODIC", state="TERMINATED", result="SUCCESS"):
    return {
        "run_id": run_id,
        "start_time": int(when.timestamp() * 1000),
        "trigger": trigger,
        "state": {"life_cycle_state": state, "result_state": result},
    }


class ScheduleStatusTests(unittest.TestCase):
    def test_reported_duration_must_fit_the_observation_interval(self):
        run = fake_run(101, self.tick)
        end = run["start_time"] + 1000
        for invalid in (dict(run, end_time=end, run_duration=3600000),
                        dict(run, run_duration=86400000)):
            with self.subTest(run=invalid):
                self.assertEqual(summarize(self.schedule, [invalid], self.now)["status"], "HISTORY_NOT_EVALUATED")
        valid = dict(run, end_time=end, run_duration=1000)
        self.assertEqual(summarize(self.schedule, [valid], self.now)["status"], "SUCCEEDED")

    def setUp(self):
        self.tick = datetime(2026, 12, 10, 2, tzinfo=UTC)
        self.now = self.tick + timedelta(hours=3)
        self.schedule = {"quartz_cron_expression": "0 0 2 * * ?", "timezone_id": "UTC", "pause_status": "UNPAUSED"}


    @patch("databricks_schedule_status.subprocess.run")
    def test_history_uses_exact_utc_window_across_dst(self, cli):
        from zoneinfo import ZoneInfo
        now = datetime(2026, 11, 3, 12, tzinfo=ZoneInfo("America/Chicago"))
        cli.return_value = SimpleNamespace(stdout="[]")
        recent_runs("42", now)
        command = cli.call_args.args[0]
        start = int(command[command.index("--start-time-from") + 1])
        end = int(command[command.index("--start-time-to") + 1])
        self.assertEqual(end - start, 8 * 86400000)

    @patch("databricks_schedule_status.subprocess.run")
    def test_invalid_observer_never_queries_local_machine_time(self, cli):
        with self.assertRaises(ValueError):
            recent_runs("42", self.now.replace(tzinfo=None))
        cli.assert_not_called()

    @patch("databricks_schedule_status.subprocess.run")
    def test_wrong_window_or_oversized_history_cannot_supply_evidence(self, cli):
        run = dict(fake_run(1, self.tick), job_id=42)
        for records in ([dict(run, start_time=1)], [dict(run, run_id=i+1) for i in range(26)]):
            cli.return_value = SimpleNamespace(stdout=json.dumps(records))
            with self.assertRaises(SystemExit):
                recent_runs("42", self.now)

    def test_dst_gap_and_second_occurrence_do_not_certify_yesterday(self):
        schedule = dict(self.schedule, timezone_id="America/Chicago")
        for hour, instant in ((2, datetime(2026, 3, 8, 8, 10, tzinfo=UTC)),
                              (1, datetime(2026, 11, 1, 7, 10, tzinfo=UTC))):
            schedule["quartz_cron_expression"] = f"0 30 {hour} * * ?"
            self.assertIsNone(latest_daily_tick(schedule, instant))

    def test_impossible_numeric_metadata_never_reaches_report_formatting(self):
        run = fake_run(1, self.tick)
        for item in (dict(run, run_id=2**63), dict(run, run_duration=10**400),
                     dict(run, end_time=0), dict(run, run_duration=-1)):
            self.assertEqual(summarize(self.schedule, [item], self.now)["status"], "HISTORY_NOT_EVALUATED")

    def test_invalid_zone_cannot_crash_schedule_report(self):
        for key in ("a" * 512, "right/UTC", "localtime"):
            self.assertIsNone(latest_daily_tick(dict(self.schedule, timezone_id=key), self.now))

    def test_equal_success_times_have_no_unique_latest_identity(self):
        runs = [fake_run(100, self.tick), fake_run(101, self.tick)]
        for group in (runs, runs[::-1]):
            report = summarize(self.schedule, group, self.now)
            self.assertIsNone(report["latest_scheduled_success"])
            self.assertIsNone(report["latest_success"])
            self.assertEqual(report["status"], "SCHEDULED_ORDER_AMBIGUOUS")

    def test_pause_and_missing_schedule_do_not_claim_a_missed_run(self):
        self.assertEqual(summarize({**self.schedule, "pause_status": "PAUSED"}, [], self.now)["status"], "PAUSED")
        self.assertEqual(summarize({}, [], self.now)["status"], "SCHEDULE_NOT_EVALUATED")

    def test_only_manual_success_and_grace_window(self):
        manual = [fake_run(99, self.tick, trigger="ONE_TIME")]
        self.assertEqual(summarize(self.schedule, manual, self.now)["status"], "NO_SCHEDULED_RUN_OBSERVED")
        early = self.tick + timedelta(minutes=30)
        self.assertEqual(summarize(self.schedule, manual, early)["status"], "AWAITING_SCHEDULED_RUN")

    def test_scheduled_failure_is_retained_when_a_later_scheduled_run_succeeds(self):
        fail = fake_run(100, self.tick, result="FAILED")
        manual = fake_run(101, self.tick + timedelta(minutes=5), trigger="ONE_TIME")
        result = summarize(self.schedule, [manual, fail], self.now)
        self.assertEqual(result["status"], "UNSUCCESSFUL")
        self.assertEqual(result["latest_success"]["run_id"], 101)
        retry = fake_run(102, self.tick + timedelta(minutes=10))
        recovered = summarize(self.schedule, [retry, manual, fail], self.now)
        self.assertEqual(recovered["status"], "LATER_SCHEDULED_SUCCESS")
        self.assertEqual(recovered["last_failure"]["run_id"], 100)

    def test_manual_success_cannot_replace_latest_scheduled_success(self):
        scheduled = fake_run(70, self.tick - timedelta(days=1))
        manual = fake_run(71, self.tick + timedelta(minutes=20), trigger="ONE_TIME")
        snapshot = summarize(self.schedule, [manual, scheduled], self.now)
        self.assertEqual(snapshot["status"], "NO_SCHEDULED_RUN_OBSERVED")
        self.assertEqual(snapshot["latest_success"]["run_id"], 71)
        self.assertEqual(snapshot["latest_scheduled_success"]["run_id"], 70)
        manual_only = summarize(self.schedule, [manual], self.now)
        self.assertIsNone(manual_only["latest_scheduled_success"])

    def test_late_periodic_starts_are_not_attributed_to_the_expected_slot(self):
        edge = fake_run(100, self.tick + timedelta(hours=2))
        late = fake_run(101, self.tick + timedelta(hours=2, milliseconds=1))
        early = fake_run(102, self.tick + timedelta(minutes=1))
        self.assertEqual(summarize(self.schedule, [edge], self.now)["status"], "SUCCEEDED")
        self.assertEqual(summarize(self.schedule, [late], self.now)["status"],
                         "LATE_SCHEDULED_RUN_UNATTRIBUTED")
        result = summarize(self.schedule, [late, early], self.now)
        self.assertEqual(result["status"], "SUCCEEDED")
        self.assertEqual(result["latest_scheduled_success"]["run_id"], late["run_id"])
        late_active = fake_run(103, self.tick + timedelta(hours=2, seconds=1),
                               state="RUNNING", result=None)
        self.assertEqual(summarize(self.schedule, [late_active], self.now)["status"],
                         "LATE_SCHEDULED_RUN_UNATTRIBUTED")

    def test_tied_periodic_start_times_do_not_invent_recovery_order(self):
        fail = fake_run(100, self.tick, result="FAILED")
        success = fake_run(101, self.tick)
        for runs in ([fail, success], [success, fail]):
            snapshot = summarize(self.schedule, runs, self.now)
            self.assertEqual(snapshot["status"], "SCHEDULED_ORDER_AMBIGUOUS")
            self.assertEqual(snapshot["last_failure"]["run_id"], 100)
            self.assertEqual(snapshot["latest_scheduled_success"]["run_id"], 101)

    def test_active_periodic_run_and_history_limit(self):
        active = fake_run(21, self.tick, state="RUNNING", result=None)
        self.assertEqual(summarize(self.schedule, [active], self.now)["status"], "IN_PROGRESS")
        manuals = [fake_run(1, self.tick + timedelta(minutes=5), trigger="ONE_TIME")]
        self.assertEqual(summarize(self.schedule, manuals, self.now, history_limit=1)["status"],
                         "HISTORY_LIMIT_REACHED")

    def test_ambiguous_or_future_history_never_certifies_success(self):
        valid = fake_run(101, self.tick)
        future = fake_run(102, self.now + timedelta(seconds=1))
        for records in ([future], [valid, valid], [{**valid, "run_id": True}],
                        [{**valid, "start_time": None}], [{**valid, "state": None}],
                        [{**valid, "trigger": None}], [None]):
            with self.subTest(records=records):
                report = summarize(self.schedule, records, self.now)
                self.assertEqual(report["status"], "HISTORY_NOT_EVALUATED")
                self.assertIsNone(report["latest_success"])
        self.assertEqual(summarize(self.schedule, [valid], self.now)["status"], "SUCCEEDED")
        self.assertEqual(summarize(self.schedule, [valid, fake_run(102, self.tick)],
                                   self.now, history_limit=1)["status"], "HISTORY_NOT_EVALUATED")

    def test_result_before_termination_does_not_certify_success(self):
        previous = fake_run(101, self.tick - timedelta(days=1))
        finishing = fake_run(102, self.tick, state="TERMINATING")
        report = summarize(self.schedule, [previous, finishing], self.now)
        self.assertEqual(report["status"], "IN_PROGRESS")
        self.assertEqual(report["latest_success"]["run_id"], 101)

        for lifecycle in ("SKIPPED", "INTERNAL_ERROR", "UNKNOWN"):
            with self.subTest(lifecycle=lifecycle):
                invalid = fake_run(103, self.tick, state=lifecycle)
                report = summarize(self.schedule, [invalid], self.now)
                self.assertEqual(report["status"], "HISTORY_NOT_EVALUATED")
                self.assertIsNone(report["latest_success"])

    @patch("databricks_schedule_status.subprocess.run")
    def test_history_must_belong_to_the_requested_job(self, cli):
        record = {**fake_run(101, self.tick), "job_id": 42}
        cli.return_value = SimpleNamespace(stdout=json.dumps([record]))
        self.assertEqual(recent_runs("42", self.now), [record])
        self.assertIn("--job-id", cli.call_args.args[0])
        self.assertEqual(cli.call_args.args[0][4], "42")
        command = cli.call_args.args[0]
        self.assertEqual(command[command.index("--start-time-to") + 1], str(int(self.now.timestamp() * 1000)))

        for invalid in ({**record, "job_id": 43}, {**record, "job_id": True}, fake_run(101, self.tick)):
            with self.subTest(invalid=invalid):
                cli.return_value = SimpleNamespace(stdout=json.dumps([record, invalid]))
                with self.assertRaisesRegex(SystemExit, "requested job"):
                    recent_runs("42", self.now)

    @patch("databricks_schedule_status.subprocess.run")
    def test_task_timings_require_exact_successful_scheduled_run(self, cli):
        selected = fake_run(101, self.tick)
        successful = {"life_cycle_state": "TERMINATED", "result_state": "SUCCESS"}
        tasks = [{"task_key": "generate", "state": successful, "execution_duration": 10},
                 {"task_key": "validate", "state": successful, "execution_duration": 0},
                 {"task_key": "optional", "state": {"life_cycle_state": "SKIPPED"}}]
        detail = {**selected, "job_id": 42, "tasks": tasks}
        cli.return_value = SimpleNamespace(stdout=json.dumps(detail))
        self.assertEqual(scheduled_task_timings("42", selected), [("generate", 10), ("validate", 0)])
        self.assertEqual(cli.call_args.args[0], ["databricks", "jobs", "get-run", "101", "-o", "json"])
        for changed in (
            {"job_id": 43}, {"run_id": 102}, {"start_time": 1}, {"trigger": "ONE_TIME"},
            {"next_page_token": "another-page"}, {"state": {}},
            {"tasks": [tasks[0], tasks[0]]},
            {"tasks": [{**tasks[0], "execution_duration": True}]},
            {"tasks": [{**tasks[0], "task_key": "free form\nnot metadata"}]},
        ):
            with self.subTest(changed=changed):
                cli.return_value = SimpleNamespace(stdout=json.dumps({**detail, **changed}))
                self.assertIsNone(scheduled_task_timings("42", selected))

    @patch("databricks_schedule_status.subprocess.run")
    def test_recovered_attempt_preserves_final_timing_and_reports_failure(self, cli):
        selected = fake_run(101, self.tick)
        failed = {"task_key": "validate", "attempt_number": 0,
                  "state": {"life_cycle_state": "INTERNAL_ERROR", "result_state": "FAILED"}}
        succeeded = {"task_key": "validate", "attempt_number": 1, "execution_duration": 123,
                     "state": {"life_cycle_state": "TERMINATED", "result_state": "SUCCESS"}}
        detail = {**selected, "job_id": 42, "tasks": [succeeded, failed]}
        cli.return_value = SimpleNamespace(stdout=json.dumps(detail))
        recovered = []
        self.assertEqual(scheduled_task_timings("42", selected, recovered=recovered), [("validate", 123)])
        self.assertEqual(recovered, [("validate", 1)])
        for old in ({**failed, "attempt_number": 1}, {**failed, "attempt_number": False},
                    {**failed, "state": {"life_cycle_state": "RUNNING"}}):
            cli.return_value = SimpleNamespace(stdout=json.dumps({**detail, "tasks": [succeeded, old]}))
            self.assertIsNone(scheduled_task_timings("42", selected))

    def test_full_history_at_the_tick_cannot_prove_the_trigger_was_missing(self):
        manual = [fake_run(101, self.tick, trigger="ONE_TIME")]
        self.assertEqual(summarize(self.schedule, manual, self.now, history_limit=1)["status"],
                         "HISTORY_LIMIT_REACHED")

    def test_nontyped_schedule_metadata_does_not_abort_the_status_report(self):
        for change in ({"quartz_cron_expression": None}, {"timezone_id": None},
                       {"timezone_id": "/invalid"}):
            with self.subTest(change=change):
                snapshot = summarize({**self.schedule, **change}, [], self.now)
                self.assertEqual(snapshot["status"], "SCHEDULE_NOT_EVALUATED")

    def test_malformed_schedule_object_retains_observed_failure(self):
        failed = fake_run(91, self.tick, result="FAILED")
        for schedule in (None, False, 0, "invalid", [], ["invalid"]):
            with self.subTest(schedule=schedule):
                self.assertIsNone(latest_daily_tick(schedule, self.now))
                snapshot = summarize(schedule, [failed], self.now)
                self.assertEqual(snapshot["status"], "SCHEDULE_NOT_EVALUATED")
                self.assertEqual(snapshot["last_failure"], failed)
                self.assertIsNone(snapshot["latest_scheduled_success"])

    def test_date_rollover_and_dst_in_schedule_timezone(self):
        schedule = {**self.schedule, "quartz_cron_expression": "0 0 0 * * ?", "timezone_id": "America/Chicago"}
        self.assertEqual(latest_daily_tick(schedule, datetime(2026, 3, 9, 5, 1, tzinfo=UTC)),
                         datetime(2026, 3, 9, 5, 0, tzinfo=UTC))
        self.assertEqual(latest_daily_tick(schedule, datetime(2026, 3, 9, 4, 59, tzinfo=UTC)),
                         datetime(2026, 3, 8, 6, 0, tzinfo=UTC))
        exotic = {**schedule, "quartz_cron_expression": "0 30 2 * * ?"}
        self.assertIsNone(latest_daily_tick(exotic, datetime(2026, 3, 8, 15, tzinfo=UTC)))

    def test_host_clock_requires_an_explicit_timezone(self):
        naive = self.now.replace(tzinfo=None)
        self.assertIsNone(latest_daily_tick(self.schedule, naive))
        self.assertEqual(summarize(self.schedule, [], naive)["status"], "HISTORY_NOT_EVALUATED")

    def test_non_utc_observer_uses_elapsed_time_across_clock_change(self):
        schedule = {**self.schedule, "quartz_cron_expression": "0 30 0 * * ?",
                    "timezone_id": "America/Chicago"}
        # The clock falls back from 02:00 to 01:00. 01:45 CST is
        # two hours and fifteen minutes after the 00:30 CDT tick.
        tick = datetime(2026, 11, 1, 5, 30, tzinfo=UTC)
        from zoneinfo import ZoneInfo
        observed = (tick + timedelta(hours=2, minutes=15)).astimezone(ZoneInfo("America/Chicago"))
        self.assertEqual(summarize(schedule, [], observed)["status"], "NO_SCHEDULED_RUN_OBSERVED")

    def test_unicode_digits_are_not_quartz_cron_tokens(self):
        schedule = {**self.schedule, "quartz_cron_expression": "0 ٠ ٢ * * ?"}
        self.assertIsNone(latest_daily_tick(schedule, self.now))

    def test_terminated_run_without_result_does_not_prove_failure(self):
        run = fake_run(101, self.tick, result=None)
        report = summarize(self.schedule, [run], self.now)
        self.assertEqual(report["status"], "RUN_STATE_NOT_EVALUATED")
        self.assertIsNone(report["last_failure"])
        skipped = fake_run(102, self.tick, state="SKIPPED", result=None)
        self.assertEqual(summarize(self.schedule, [skipped], self.now)["status"], "UNSUCCESSFUL")

    def test_blank_or_malformed_history_enum_cannot_certify_a_missing_run(self):
        for run in (fake_run(101, self.tick, trigger=" "),
                    fake_run(102, self.tick, state=""),
                    fake_run(103, self.tick, result=False)):
            with self.subTest(run=run):
                self.assertEqual(summarize(self.schedule, [run], self.now)["status"],
                                 "HISTORY_NOT_EVALUATED")


class ScheduleEvidenceStrictness(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 12, 10, 5, tzinfo=UTC)
        self.tick = self.now - timedelta(hours=3)
        self.schedule = {"quartz_cron_expression": "0 0 2 * * ?", "timezone_id": "UTC", "pause_status": "UNPAUSED"}

    def test_unknown_triggers_prevent_false_absence(self):
        for trigger in (" PERIODIC ", "Unrecognized"):
            with self.subTest(trigger=trigger):
                run = fake_run(42, self.tick, trigger=trigger)
                self.assertEqual(summarize(self.schedule, [run], self.now)["status"], "HISTORY_NOT_EVALUATED")

    def test_unknown_terminal_result_is_not_labeled_observed_failure(self):
        run = fake_run(101, self.tick, result="NEW_UNRECOGNIZED_RESULT")
        report = summarize(self.schedule, [run], self.now)
        self.assertIsNone(report["last_failure"])
        self.assertEqual(report["status"], "RUN_STATE_NOT_EVALUATED")

    def test_unknown_lifecycle_cannot_certify_timing_or_missing_run(self):
        run = fake_run(43, self.tick, state=" UNRECOGNIZED ", result=None)
        self.assertEqual(summarize(self.schedule, [run], self.now)["status"], "HISTORY_NOT_EVALUATED")

    def test_run_must_finish_between_its_start_and_the_observation(self):
        run = fake_run(42, self.tick)
        for end in (True, 0, run["start_time"] - 1, int(self.now.timestamp() * 1000) + 1):
            with self.subTest(end=end):
                result = summarize(self.schedule, [{**run, "end_time": end}], self.now)
                self.assertIsNone(result["latest_success"])

    def test_reported_run_duration_must_be_nonnegative_integer(self):
        run = fake_run(42, self.tick)
        for duration in (-1, True, "10", 2.5):
            with self.subTest(duration=duration):
                result = summarize(self.schedule, [{**run, "run_duration": duration}], self.now)
                self.assertIsNone(result["latest_success"])

    def test_partial_success_is_reported_without_certifying_full_success(self):
        partial = fake_run(42, self.tick, result="SUCCESS_WITH_FAILURES")
        result = summarize(self.schedule, [partial], self.now)
        self.assertEqual(result["status"], "SUCCEEDED_WITH_FAILURES")
        self.assertIsNone(result["latest_scheduled_success"])
        self.assertEqual(result["last_failure"], partial)

    @patch("databricks_schedule_status.subprocess.run")
    def test_completed_parent_with_active_task_cannot_certify_timings(self, cli):
        selected = fake_run(101, self.tick)
        detail = {**selected, "job_id": 42, "tasks": [
            {"task_key": "generate", "state": {"life_cycle_state": "TERMINATED", "result_state": "SUCCESS"}, "execution_duration": 10},
            {"task_key": "validate", "state": {"life_cycle_state": "RUNNING"}},
        ]}
        cli.return_value = SimpleNamespace(stdout=json.dumps(detail))
        self.assertIsNone(scheduled_task_timings("42", selected))

    @patch("databricks_schedule_status.subprocess.run")
    def test_duplicate_job_history_json_does_not_hide_original_trigger(self, cli):
        run = {**fake_run(101, self.tick), "job_id": 42}
        cli.return_value = SimpleNamespace(stdout=json.dumps([run]).replace('"trigger": "PERIODIC"', '"trigger": "ONE_TIME", "trigger": "PERIODIC"'))
        with self.assertRaises(SystemExit):
            recent_runs("42", self.now)


if __name__ == "__main__":
    unittest.main()
