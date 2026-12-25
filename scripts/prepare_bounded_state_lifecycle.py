"""Prepare inactive seven-task lifecycle requests and exact inverses from native evidence.

This command is read-only in Databricks. It writes new private local artifacts.
Applying job settings, creating the candidate-only alias, changing views and
resuming a schedule each require separate explicit operator approval.
"""
from __future__ import annotations

import argparse
import os
from pathlib import Path

from bounded_state_lifecycle import (
    build_lifecycle_plan, checked_update, private_json, quote_path, retained_state_snapshot,
    selected_bronze_flows, source_snapshot, verify_deployed_sources,
)
from prepare_bounded_state_cutover import canonical_location_definition, consumer_change, validate_generator_landing, validate_plan
from run_bounded_state_acceptance import command_adapter, require_idle_job
from verify_bounded_state_candidate import (
    LEGACY_PIPELINE_ID, OUTPUTS, canonical_digest, latest_completed_update, output_snapshot,
    read_query, read_receipt, validate_pipeline_routing,
)


def prepare(cli, query, cutover, native):
    validate_plan(cutover)
    second = cutover["verifications"][1]
    reference = {"catalog": second["catalog"], "live_schema": second["live_schema"],
                 "live_silver_schema": second["live_silver_schema"], "gold_schema": cutover["gold_schema"],
                 "candidate_schema": second["candidate_schema"], "candidate_pipeline_id": second["candidate_pipeline_id"]}
    def snapshot():
        job = require_idle_job(cli, reference)
        for role, pipeline, expected_update in (
            ("legacy", LEGACY_PIPELINE_ID, second["legacy_update_id"]),
            ("candidate", second["candidate_pipeline_id"], second["candidate_update_id"]),
        ):
            spec, update_id = latest_completed_update(cli, pipeline)
            if update_id != expected_update or canonical_digest(spec) != second["pipeline_spec_sha256"][role]:
                raise ValueError("Pipeline update or specification changed before lifecycle preparation")
            config = validate_pipeline_routing(
                spec, second["catalog"], second["live_schema"] if role == "legacy" else second["candidate_schema"],
                "legacy" if role == "legacy" else "isolated_v2", "" if role == "legacy" else second["live_schema"],
            )
            if role == "legacy":
                validate_generator_landing(job, config, second["catalog"], second["live_schema"])
        sources = source_snapshot(cli, query, second["catalog"], second["live_schema"])
        if ({s: v["table_id"] for s, v in sources.items()} != second["source_table_ids"]
                or {s: v["version"] for s, v in sources.items()} != second["source_versions"]):
            raise ValueError("Retained Bronze changed before lifecycle preparation")
        if output_snapshot(cli, query, second) != second["output_snapshots"]:
            raise ValueError("Certified producer/consumer snapshots changed before lifecycle preparation")
        # The parity snapshot includes only the canonical history consumer.
        # Re-read every cutover view and its ACL so the captured inverse remains
        # exact, including column metadata and semantically equivalent SQL text.
        for output, captured in zip((*OUTPUTS, "silver_patient_location_history"), cutover["changes"]):
            history = output == "silver_patient_location_history"
            source = "silver_adt" if history else output
            destination = captured["view"]
            table = cli("tables", "get", destination)
            if not isinstance(table, dict):
                raise ValueError("Consumer metadata is missing before lifecycle preparation")
            current = consumer_change(
                table, cli("grants", "get", "table", destination), destination,
                f"{second['catalog']}.{second['candidate_schema']}.{source}",
                f"{second['catalog']}.{second['live_schema']}.{source}",
                definition_factory=canonical_location_definition if history else None,
            )
            if current != captured:
                raise ValueError("Consumer identity, owner, grants, columns or exact definition changed before lifecycle preparation")
        if retained_state_snapshot(cli, query, second["catalog"], second["live_schema"]) != native["retained_legacy_state_after"]:
            raise ValueError("Legacy streaming state changed after the selected-flow rehearsal")
        selection = [item["name"] for item in sources.values()]
        update = checked_update(cli, LEGACY_PIPELINE_ID, second["legacy_update_id"], selection)
        if update != native["selected_update"]:
            raise ValueError("Recorded native selection does not match the live update")
        if selected_bronze_flows(query, second["catalog"], second["live_schema"], second["legacy_update_id"]) != native["selected_flow_names"]:
            raise ValueError("Selected-flow proof changed")
        verify_deployed_sources(cli, native["deployed_sources"])
        listing = cli("api", "get", "/api/2.1/unity-catalog/tables?catalog_name=" + quote_path(second["catalog"])
                      + "&schema_name=" + quote_path(second["candidate_schema"]) + "&max_results=1000")
        if (not isinstance(listing, dict) or not isinstance(listing.get("tables"), list)
                or listing.get("next_page_token") or listing.get("has_more") or any(not isinstance(v, dict) or not isinstance(v.get("full_name"), str)
                                                        for v in listing["tables"])):
            raise ValueError("Incomplete candidate alias collision inventory")
        names = sorted(item["full_name"] for item in listing["tables"])
        bronze = cli("tables", "get", f"{second['catalog']}.{second['live_schema']}.bronze_vitals")
        return job, bronze, names
    before = snapshot()
    plan = build_lifecycle_plan(cutover, native, *before)
    if before != snapshot():
        raise ValueError("Live lifecycle preparation evidence drifted")
    return plan


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cli", default="databricks")
    parser.add_argument("--warehouse-id", required=True)
    parser.add_argument("--cutover-plan", type=Path, required=True)
    parser.add_argument("--native-acceptance", type=Path, required=True)
    parser.add_argument("--output-directory", type=Path, required=True)
    args = parser.parse_args()
    cutover = read_receipt(args.cutover_plan, max_bytes=1048576)
    native = read_receipt(args.native_acceptance, max_bytes=1048576)
    cli = command_adapter(args.cli)
    query = lambda statement: read_query(cli, args.warehouse_id, statement)
    plan = prepare(cli, query, cutover, native)
    args.output_directory.mkdir(mode=0o700, parents=False, exist_ok=False)
    private_json(args.output_directory / "lifecycle-plan.json", plan)
    private_json(args.output_directory / "job-apply.json", plan["apply_job_settings"])
    private_json(args.output_directory / "job-inverse.json", plan["inverse_job_settings"])
    for filename, statements in (("consumer-apply.sql", [plan["alias_sql"], *plan["apply_views"]]),
                                  ("consumer-inverse.sql", plan["inverse_views"])):
        descriptor = os.open(args.output_directory / filename, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "w", encoding="utf-8") as output:
            output.write("-- INACTIVE. Explicit approval and current live revalidation required.\n")
            output.write(";\n".join(statements) + ";\n")
    print("Prepared exact job settings and inverses; seven task keys, original IDs, paused 02:00 UTC schedule and all checkpoints retained. Nothing applied.")


if __name__ == "__main__":
    main()
