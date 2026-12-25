"""Opt-in native acceptance of an already provisioned isolated CareFlow candidate.

Default invocation prints the protocol and makes no workspace request. Execution
requires separate operator approval, a paused idle bound job, and an existing
candidate. It never creates resources, edits graphs, switches views or resets
checkpoints. Every submission intent is recorded before the one permitted POST.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

from bounded_state_lifecycle import (
    private_json, source_snapshot, retained_state_snapshot, selected_bronze_flows,
    start_incremental, source_bindings, verify_deployed_sources,
    single_update_post,
)
from prepare_bounded_state_cutover import validate_bound_job, validate_generator_landing
from verify_bounded_state_candidate import (
    BOUND_JOB_ID, LEGACY_PIPELINE_ID, STREAMS, UUID, canonical_digest, identifier,
    latest_completed_update, read_query, read_receipt, reviewed_source_manifest,
    validate_pipeline_routing, validate_receipt, validate_repeat,
)

ROOT = Path(__file__).resolve().parents[1]


def command_adapter(executable, *, native_updates=False):
    # An explicit common host keeps the CLI reads and SDK credential provider
    # on the same workspace. Never read or print a credential value.
    client = None
    if native_updates:
        host = os.environ.get("DATABRICKS_HOST", "").rstrip("/")
        if not host:
            raise ValueError("Native protocol requires an explicit DATABRICKS_HOST for CLI/SDK identity agreement")
        from databricks.sdk import WorkspaceClient
        client = WorkspaceClient(host=host)
        if client.config.host.rstrip("/") != host:
            raise ValueError("CLI and SDK workspace hosts differ")
    def invoke(*command, payload=None):
        if command[:2] == ("pipelines", "start-update"):
            if client is None:
                raise ValueError("This adapter is read-only")
            return single_update_post(client, command[2], payload)
        args = [executable, *command, "-o", "json"]
        options = {}
        if payload is not None:
            args.extend(["--json", "@-"])
            options["input"] = json.dumps(payload, allow_nan=False)
        try:
            return json.loads(subprocess.run(args, text=True, capture_output=True,
                                             check=True, timeout=45, **options).stdout)
        except (OSError, ValueError, subprocess.SubprocessError):
            raise RuntimeError("Native acceptance CLI request failed; private journal retains the stage") from None
    return invoke


def require_idle_job(cli, reference):
    job = cli("jobs", "get", BOUND_JOB_ID)
    validate_bound_job(job, BOUND_JOB_ID, reference["candidate_pipeline_id"], expected_presentation={
        "catalog": reference["catalog"], "pipeline_schema": reference["live_schema"],
        "silver_schema": reference["live_silver_schema"], "gold_schema": reference["gold_schema"],
    })
    active = cli("api", "get", f"/api/2.2/jobs/runs/list?job_id={BOUND_JOB_ID}&active_only=true&limit=25")
    if (not isinstance(active, dict) or not isinstance(active.get("runs", []), list)
            or active.get("runs") or active.get("next_page_token") or active.get("has_more")):
        raise ValueError("The bound job must be paused with no active run")
    return job


def preflight(cli, reference):
    for key in ("catalog", "live_schema", "live_silver_schema", "gold_schema", "candidate_schema"):
        identifier(reference[key])
    if (not UUID.fullmatch(reference["candidate_pipeline_id"])
            or reference["candidate_pipeline_id"] == LEGACY_PIPELINE_ID
            or not reference["candidate_schema"].endswith("_state_v2")
            or reference["candidate_schema"].casefold() in
            {reference["live_schema"].casefold(), reference["live_silver_schema"].casefold(),
             reference["gold_schema"].casefold()}):
        raise ValueError("Use an existing distinct isolated v2 candidate")
    job = require_idle_job(cli, reference)
    legacy, _ = latest_completed_update(cli, LEGACY_PIPELINE_ID)
    candidate = cli("pipelines", "get", reference["candidate_pipeline_id"])
    if (candidate.get("pipeline_id") != reference["candidate_pipeline_id"] or candidate.get("state") != "IDLE"
            or candidate.get("spec", {}).get("continuous") is not False):
        raise ValueError("Existing candidate must be idle and triggered")
    candidate = candidate["spec"]
    for spec, schema, profile, bronze in (
        (legacy, reference["live_schema"], "legacy", ""),
        (candidate, reference["candidate_schema"], "isolated_v2", reference["live_schema"]),
    ):
        config = validate_pipeline_routing(spec, reference["catalog"], schema, profile, bronze)
        if spec.get("serverless") is not True:
            raise ValueError("Pipeline serverless configuration differs")
        if profile == "legacy":
            validate_generator_landing(job, config, reference["catalog"], reference["live_schema"])
    bindings = []
    for role, spec, paths in (
        ("legacy", legacy, ["src/pipelines/01_bronze.py", "src/pipelines/02_silver.py", "src/pipelines/03_gold.py"]),
        ("candidate", candidate, ["src/pipelines/02_silver.py", "src/pipelines/03_gold.py"]),
    ):
        bindings.extend({**item, "role": role} for item in source_bindings(cli, spec, paths))
    view_task = next(t for t in job["settings"]["tasks"] if t["task_key"] == "create_presentation_views")
    bindings.append({"role": "presentation", "local_path": "src/notebooks/03_create_views.py",
                     "workspace_path": view_task["notebook_task"]["notebook_path"], "format": "SOURCE",
                     "sha256": hashlib.sha256((ROOT / "src/notebooks/03_create_views.py").read_bytes()).hexdigest()})
    verify_deployed_sources(cli, bindings)
    return {"job_settings_sha256": canonical_digest(job["settings"]), "deployed_sources": bindings,
            "reviewed_source_sha256": reviewed_source_manifest(),
            "pipeline_spec_sha256": {"legacy": canonical_digest(legacy), "candidate": canonical_digest(candidate)}}


def run_protocol(cli, query, reference, verify, record):
    """Injected adapters permit offline failure tests without native side effects."""
    frozen = preflight(cli, reference)
    source = source_snapshot(cli, query, reference["catalog"], reference["live_schema"])
    retained = retained_state_snapshot(cli, query, reference["catalog"], reference["live_schema"])
    record("PREFLIGHT", {**frozen, "source_snapshot": source, "retained_legacy_state": retained})
    selection = [source[stream]["name"] for stream in STREAMS]
    selected = start_incremental(cli, LEGACY_PIPELINE_ID, selection, record)
    flows = selected_bronze_flows(query, reference["catalog"], reference["live_schema"], selected["update_id"])
    if (source != source_snapshot(cli, query, reference["catalog"], reference["live_schema"])
            or retained != retained_state_snapshot(cli, query, reference["catalog"], reference["live_schema"])):
        raise ValueError("Bronze-only rehearsal changed frozen input or retained legacy Silver evidence")
    receipts = []
    for index in (1, 2):
        if preflight(cli, reference) != frozen:
            raise ValueError("Job, pipeline source, code or specification changed before candidate update")
        update = start_incremental(cli, reference["candidate_pipeline_id"], [], record)
        receipt = verify(index, receipts[0] if receipts else None)
        validate_receipt(receipt)
        if (any(receipt[key] != reference[key] for key in
                ("catalog", "live_schema", "live_silver_schema", "candidate_schema", "candidate_pipeline_id"))
                or receipt["candidate_update_id"] != update["update_id"]
                or receipt["legacy_update_id"] != selected["update_id"]
                or receipt["source_table_ids"] != {key: value["table_id"] for key, value in source.items()}
                or receipt["source_versions"] != {key: value["version"] for key, value in source.items()}
                or receipt["pipeline_spec_sha256"] != frozen["pipeline_spec_sha256"]
                or receipt["reviewed_source_sha256"] != frozen["reviewed_source_sha256"]):
            raise ValueError("Verification receipt did not bind the executed update and frozen inputs")
        receipts.append(receipt)
        record(f"VERIFIED_{index}", {"verification_sha256": canonical_digest(receipt)})
    validate_repeat(*receipts)
    if (preflight(cli, reference) != frozen
            or source != source_snapshot(cli, query, reference["catalog"], reference["live_schema"])
            or retained != retained_state_snapshot(cli, query, reference["catalog"], reference["live_schema"])):
        raise ValueError("Native acceptance inputs or retained state changed before final receipt")
    result = {"format_version": 1, "status": "PASS_NATIVE_PROTOCOL", "verified_at": datetime.now(timezone.utc).isoformat(),
              "candidate_pipeline_id": reference["candidate_pipeline_id"], "legacy_pipeline_id": LEGACY_PIPELINE_ID,
              "source_table_ids": {key: value["table_id"] for key, value in source.items()},
              "source_versions": {key: value["version"] for key, value in source.items()},
              "reviewed_source_sha256": reviewed_source_manifest(), "deployed_sources": frozen["deployed_sources"],
              "selected_update": selected, "selected_flow_names": flows,
              "retained_legacy_state_before": retained, "retained_legacy_state_after": retained,
              "verification_digests": [canonical_digest(value) for value in receipts],
              "limits": ["This protocol proves its recorded native selections and two parity snapshots only.",
                         "Separate native late-event/restart, operator state metrics, consumer apply/rollback and Free Edition capacity evidence remain required.",
                         "No consumer switch, model promotion, graph change or deletion was performed."]}
    result["sha256"] = canonical_digest(result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cli", default="databricks")
    parser.add_argument("--execute-approved-protocol", action="store_true")
    parser.add_argument("--approval-reference", help="Private operator approval reference; not a permission grant")
    parser.add_argument("--warehouse-id")
    parser.add_argument("--catalog", default="workspace", type=identifier)
    parser.add_argument("--live-schema", default="careflow360", type=identifier)
    parser.add_argument("--live-silver-schema", default="careflow360_silver", type=identifier)
    parser.add_argument("--gold-schema", default="careflow360_gold", type=identifier)
    parser.add_argument("--candidate-schema", type=identifier)
    parser.add_argument("--candidate-pipeline-id")
    parser.add_argument("--evidence-directory", type=Path)
    args = parser.parse_args()
    if not args.execute_approved_protocol:
        print("INACTIVE: verify exact deployed code and paused job; rehearse only four Bronze flows; run two candidate incremental updates; use the existing strict verifier. No workspace request made.")
        return
    if (not args.approval_reference or len(args.approval_reference) > 200 or not args.warehouse_id
            or not args.candidate_schema or not args.candidate_pipeline_id or not args.evidence_directory):
        parser.error("Execution requires explicit approval reference, warehouse, existing candidate and new private evidence directory")
    args.evidence_directory.mkdir(mode=0o700, parents=False, exist_ok=False)
    sequence = 0
    def record(stage, data):
        nonlocal sequence
        sequence += 1
        private_json(args.evidence_directory / f"{sequence:02d}-{stage}.json",
                     {"stage": stage, "recorded_at": datetime.now(timezone.utc).isoformat(), "evidence": data})
    record("APPROVAL_REFERENCE", {"reference": args.approval_reference,
                                   "warning": "An operator reference is not a permission grant or independent attestation"})
    cli = command_adapter(args.cli, native_updates=True)
    query = lambda statement: read_query(cli, args.warehouse_id, statement)
    reference = {key: getattr(args, key) for key in ("catalog", "live_schema", "live_silver_schema", "gold_schema",
                                                   "candidate_schema", "candidate_pipeline_id")}
    def verify(index, previous):
        output = args.evidence_directory / f"verification-{index}.json"
        command = [sys.executable, str(ROOT / "scripts/verify_bounded_state_candidate.py"), "--cli", args.cli,
                   "--warehouse-id", args.warehouse_id, "--catalog", args.catalog,
                   "--live-schema", args.live_schema, "--live-silver-schema", args.live_silver_schema,
                   "--candidate-schema", args.candidate_schema, "--candidate-pipeline-id", args.candidate_pipeline_id,
                   "--output", str(output)]
        if previous is not None:
            command += ["--previous-verification", str(args.evidence_directory / "verification-1.json")]
        # Preserve private failure evidence; never launch another pipeline update after failure.
        with (args.evidence_directory / f"verification-{index}.log").open("x", encoding="utf-8") as log:
            subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=1800)
        return read_receipt(output)
    try:
        result = run_protocol(cli, query, reference, verify, record)
    except Exception as error:
        record("STOPPED", {"error_type": type(error).__name__, "status": "NO_ACCEPTANCE",
                            "instruction": "Retain all evidence and reconcile recorded update IDs; do not reset or resubmit an uncertain update"})
        raise
    private_json(args.evidence_directory / "native-acceptance.json", result)
    print("Native protocol completed; private receipts retained. No cutover or deployment performed.")


if __name__ == "__main__":
    main()
