"""Generated Jobs API snapshots; no Databricks request or pipeline execution."""
from contextlib import ExitStack
import copy
import unittest
from unittest.mock import patch

from test_bounded_state_lifecycle import fixture, NOW
import bounded_state_lifecycle as lifecycle


def active_run(*, modern=False):
    plan = lifecycle.build_lifecycle_plan(*fixture(), now=NOW)
    job = {"job_id": int(lifecycle.BOUND_JOB_ID), "settings": plan["apply_job_settings"]["new_settings"]}
    run = {"job_id": int(lifecycle.BOUND_JOB_ID), "run_id": 123, "original_attempt_run_id": 123,
           "attempt_number": 0, "repair_history": [], "start_time": 1000,
           "tasks": copy.deepcopy(job["settings"]["tasks"])}
    set_phase(run, "RUNNING", modern=modern)
    for index, task in enumerate(run["tasks"]):
        task.update(run_id=200 + index, attempt_number=0)
        phase = "RUNNING" if task["task_key"] == "create_presentation_views" else "PENDING"
        set_phase(task, phase, modern=modern)
        if task["task_key"] in {"generate_sample_events", "refresh_lakehouse"}:
            set_phase(task, "TERMINATED", "SUCCESS", modern=modern)
    return plan, job, run


def set_phase(value, phase, result=None, *, modern=False):
    value.pop("state", None)
    value.pop("status", None)
    if modern:
        value["status"] = {"state": phase}
        if result:
            value["status"]["termination_details"] = {"code": result, "type": "SUCCESS"}
    else:
        value["state"] = {"life_cycle_state": phase}
        if result:
            value["state"]["result_state"] = result


def task(run, key="create_presentation_views"):
    return next(value for value in run["tasks"] if value["task_key"] == key)


class BoundedRunContextTests(unittest.TestCase):
    def verify(self, plan, job, run):
        calls = []
        def cli(*args):
            calls.append(args)
            return job if args[:2] == ("jobs", "get") else run
        self.assertEqual(lifecycle.verify_run_context(cli, plan["contract"], "123"), "123")
        self.assertEqual(calls[-1], ("api", "get", "/api/2.2/jobs/runs/get?run_id=123&include_history=true"))

    def test_active_original_context_accepts_current_and_legacy_api_status(self):
        for modern in (False, True):
            with self.subTest(modern=modern):
                self.verify(*active_run(modern=modern))

    def test_closed_pending_missing_or_contradictory_states_reject_before_pipeline_reads(self):
        for modern in (False, True):
            for role in ("parent", "presentation", "refresh"):
                states = ("PENDING", "QUEUED", "TERMINATING", "TERMINATED", "UNKNOWN", None)
                if role == "refresh":
                    states = ("PENDING", "RUNNING", "TERMINATING", "UNKNOWN", None)
                for phase in states:
                    with self.subTest(modern=modern, role=role, phase=phase):
                        plan, job, run = active_run(modern=modern)
                        target = run if role == "parent" else task(run, "refresh_lakehouse" if role == "refresh" else "create_presentation_views")
                        if phase is None:
                            target.pop("status" if modern else "state")
                        else:
                            set_phase(target, phase, "SUCCESS" if phase == "TERMINATED" else None, modern=modern)
                        cli = lambda *args: job if args[:2] == ("jobs", "get") else run
                        with patch.object(lifecycle, "latest_completed_update") as read_pipeline, \
                             patch.object(lifecycle, "start_incremental") as submit:
                            with self.assertRaisesRegex(ValueError, "run state|run status"):
                                lifecycle.refresh_candidate(cli, None, plan["contract"], lambda *args: None, job_run_id="123")
                            read_pipeline.assert_not_called()
                            submit.assert_not_called()

    def test_contradictory_current_and_deprecated_statuses_fail_closed(self):
        for role in ("parent", "presentation", "refresh"):
            for malformed in (None, [], {}, {"state": "TERMINATED", "termination_details": {"code": "SUCCESS"}}):
                with self.subTest(role=role, malformed=malformed):
                    plan, job, run = active_run()
                    target = run if role == "parent" else task(run, "refresh_lakehouse" if role == "refresh" else "create_presentation_views")
                    target["status"] = copy.deepcopy(malformed)
                    if role == "refresh" and isinstance(malformed, dict) and malformed:
                        target["status"] = {"state": "RUNNING"}
                    with self.assertRaisesRegex(ValueError, "run state|run status"):
                        self.verify(plan, job, run)
        plan, job, run = active_run(modern=True)
        task(run)["status"]["termination_details"] = {"code": "CANCELED"}
        with self.assertRaisesRegex(ValueError, "run state|run status"):
            self.verify(plan, job, run)

    def test_consistent_current_and_deprecated_statuses_are_accepted(self):
        plan, job, run = active_run(modern=True)
        _, _, old = active_run()
        run["state"] = old["state"]
        for current, legacy in zip(run["tasks"], old["tasks"]):
            current["state"] = legacy["state"]
        self.verify(plan, job, run)

    def test_retries_repairs_and_unknown_attempt_evidence_are_rejected(self):
        for role in ("parent", "presentation"):
            for number in (1, -1, True, "0", None, "missing"):
                with self.subTest(role=role, attempt=number):
                    plan, job, run = active_run()
                    target = run if role == "parent" else task(run)
                    if number == "missing":
                        target.pop("attempt_number")
                    else:
                        target["attempt_number"] = number
                    with self.assertRaisesRegex(ValueError, "original|repair|retry|attempt"):
                        self.verify(plan, job, run)
        for change in ({"original_attempt_run_id": 122}, {"repair_history": None},
                       {"repair_history": [{"type": "REPAIR"}]},
                       {"repair_history": [{"type": "ORIGINAL"}, {"type": "REPAIR"}]},
                       {"repair_history": [{}]}, {"repair_history": ["unknown"]}):
            with self.subTest(change=change):
                plan, job, run = active_run()
                run.update(change)
                with self.assertRaisesRegex(ValueError, "original|repair|retry|attempt"):
                    self.verify(plan, job, run)
        plan, job, run = active_run()
        run["repair_history"] = [{"type": "ORIGINAL"}]
        self.verify(plan, job, run)

    def test_cancel_flag_on_running_metadata_cannot_authorize_refresh(self):
        for role in ("parent", "presentation"):
            with self.subTest(role=role):
                plan, job, run = active_run()
                target = run if role == "parent" else task(run)
                target["state"]["user_cancelled_or_timedout"] = True
                with self.assertRaisesRegex(ValueError, "run state|run status"):
                    self.verify(plan, job, run)

    def test_run_context_is_rechecked_before_submission_and_success_evidence(self):
        for cancelled_read in (None, 2, 3):
            with self.subTest(cancelled_read=cancelled_read):
                plan, job, run = active_run()
                contract = plan["contract"]
                cutover, native, _, _, _ = fixture()
                source = {s: {"name": f"workspace.careflow360.bronze_{s}", "table_id": identity, "version": 5}
                          for s, identity in contract["source_table_ids"].items()}
                specs = {
                    lifecycle.LEGACY_PIPELINE_ID: {"catalog": "workspace", "schema": "careflow360", "continuous": False, "serverless": True, "configuration": {}},
                    contract["candidate_pipeline_id"]: {"catalog": "workspace", "schema": "careflow_probe_state_v2", "continuous": False, "serverless": True,
                        "configuration": {"careflow.schema": "careflow_probe_state_v2", "careflow.streaming_state_profile": "isolated_v2", "careflow.bronze_source_schema": "careflow360"}},
                }
                reads, submissions, stages = [], [], []
                def cli(*args):
                    if args[:2] == ("jobs", "get"):
                        return job
                    reads.append(args)
                    current = copy.deepcopy(run)
                    if cancelled_read is not None and len(reads) >= cancelled_read:
                        set_phase(current, "TERMINATING")
                    return current
                def latest(_cli, pipeline):
                    update = cutover["legacy_update_id"] if pipeline == lifecycle.LEGACY_PIPELINE_ID else cutover["candidate_update_id"]
                    return specs[pipeline], update
                def bindings(_cli, _spec, paths):
                    role = "legacy" if len(paths) == 3 else "candidate"
                    return [{k: v for k, v in b.items() if k != "role"} for b in contract["deployed_sources"] if b["role"] == role]
                def submit(*args, **kwargs):
                    submissions.append(args)
                    return {"update_id": cutover["candidate_update_id"]}
                fixtures = {
                    "latest_completed_update": latest, "source_bindings": bindings,
                    "checked_update": lambda *args: native["selected_update"],
                    "selected_bronze_flows": lambda *args: native["selected_flow_names"],
                    "retained_state_snapshot": lambda *args: contract["retained_legacy_state"],
                    "source_snapshot": lambda *args: source,
                    "verify_consumer_routes": lambda *args: None, "verify_vital_alias": lambda *args: None,
                    "verify_deployed_sources": lambda *args: None, "verify_candidate_objects": lambda *args: {},
                    "start_incremental": submit,
                    "reconcile_retained_history": lambda *args: {s: {"bronze": 20} for s in lifecycle.STREAMS},
                }
                with ExitStack() as stack:
                    for name, value in fixtures.items():
                        stack.enter_context(patch.object(lifecycle, name, side_effect=value))
                    call = lambda: lifecycle.refresh_candidate(cli, None, contract, lambda stage, data: stages.append(stage), job_run_id="123")
                    if cancelled_read is None:
                        self.assertEqual(call(), contract["candidate_schema"])
                        self.assertEqual(len(reads), 3)
                        self.assertEqual(stages, ["CYCLE_VERIFIED"])
                    else:
                        with self.assertRaisesRegex(ValueError, "run state|run status"):
                            call()
                        self.assertNotIn("CYCLE_VERIFIED", stages)
                self.assertEqual(len(submissions), 0 if cancelled_read == 2 else 1)


if __name__ == "__main__":
    unittest.main()
