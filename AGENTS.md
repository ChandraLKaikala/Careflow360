# CareFlow360 contributor guidance

Update affected README sections, runbooks, and release notes in the same change when behavior, configuration, deployment, operation, or data contracts change.

Date historical observations. Distinguish offline checks from verified workspace execution and use the bound CI target when documenting operations for the existing workspace. Verify changed documentation links and run the repository checks. Keep credentials and private data out of documentation and command output.

## Implementation and validation

- Use the existing Databricks Free Edition workspace and serverless compute. Verify platform-dependent choices against the current [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) and feature-specific documentation.
- Reproduce confirmed defects, implement focused changes, and add behavioral regression tests. Run the applicable local checks and inspect the entire diff. Keep credentials and private inputs out of tests, logs, documentation, and commits.
- Work on a feature branch and open a pull request against current `main`. Require the GitHub Actions `static-validation` job to pass on the latest pull request revision with the current base. Resolve conversations and any required check failures before merging through GitHub. Direct pushes to `main`, force pushes, administrative or automation bypasses, and suppressed mandatory checks are prohibited.
- After merging, check `static-validation` on the exact new `main` commit. Delete a merged branch once no further work depends on it. A skipped optional deployment has a different meaning from skipped required validation.
- Use verified revisions and reviewed bundle plans for deployments. Preserve resource bindings, protected jobs, models, dashboards, checkpoints, and live data. Use isolated synthetic inputs for disruptive recovery checks and preserve Marketplace authorization and retention gates.
- Record evidence for local tests, pull request and main CI, applied deployments, and runtime checks as separate stages. Keep unavailable evidence and external blockers explicit. Record cross-project audit findings in the [consolidated tracker](https://github.com/ChandraLKaikala/Careflow360/issues/112).
