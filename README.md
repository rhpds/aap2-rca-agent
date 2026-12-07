# aap2-rca-agent

Automated root-cause analysis for failed Ansible Automation Platform (AAP)
jobs on the Red Hat Demo Platform (RHDP). The Python package runs the batch
workflow and deterministic analysis; packaged prompt templates provide
per-job RCA, synthesis, and semantic aggregation guidance.

## Architecture

```mermaid
flowchart TD
    Start([OpenShift CronJob]) --> Runner[rca-batch]
    Runner --> Query[Query unprocessed jobs from PostgreSQL]
    Query --> AnyJobs{Jobs found?}
    AnyJobs -- No --> Done([Exit successfully])
    AnyJobs -- Yes --> Gate[Unified pre-analysis gate]
    Gate --> Known[Load recent high-confidence issues]
    Known --> Filter{Known-issue pre-filter enabled?}
    Filter -- Yes --> Prefilter[Cluster task-signature duplicates and match known issues]
    Filter -- No --> Analysis
    Prefilter --> Matched[Store pre-matched jobs]
    Prefilter --> Analysis[Bounded parallel Python analysis]
    subgraph PerJob[Per-job analysis]
      Parse[Parse AAP job log]
      LiveEvidence[Query Kubernetes API, falling back to Splunk]
      Correlation[Build correlation timeline]
      GitHub[Fetch AgnosticV config and AgnosticD code]
      Cost[Step 4c: estimate failure cost from similar successful provisions]
      Synthesis[Agent SDK investigates and returns structured summary]
      Upload[Upload analysis to Jumpbox]
      Parse --> LiveEvidence --> Correlation --> GitHub --> Cost --> Synthesis --> Upload
    end
    Analysis --> Parse
    ReportingDB[(Reporting database<br/>reporting-db-prod MCP server)]
    Cost --> ReportingDB
    Upload --> Aggregate[Semantic aggregation: historical matches and cross-job patterns]
    Known --> Aggregate
    Aggregate --> Write[Write report JSON]
    Write --> Store[Store one result per analyzed job and link canonical patterns]
    Store --> Jira[Step 6 placeholder: no Jira tickets created]
    Jira --> Done
```

## Installable Python package

The source tree uses the `src/rca` package layout. Runtime dependencies and
console entry points are declared in `pyproject.toml`; reusable modules are
installed once rather than copied into separate `common/` and batch-script
trees. `rca-batch` is the Python Agent SDK batch coordinator. The existing
packaged system prompt supplies per-job RCA guidance without an on-disk Skill.

```bash
python3 -m venv .venv
.venv/bin/pip install -e '.[dev]'
.venv/bin/pytest
```

`rca-analyze` preserves the manual single-job and debugging commands:

```bash
rca-analyze analyze --job-id 1234567 --fetch
rca-analyze analyze --job-log /path/to/job.json.gz
rca-analyze cost --job-id 1234567
rca-analyze cost --job-id 1234567 --provision-uuid <uuid> --baseline
rca-analyze parse --job-log /path/to/job.json.gz
rca-analyze query 'index=ocp_apps "x1234"' --earliest=-24h
rca-analyze status 1234567
rca-analyze upload --job-id 1234567
```

`analyze` runs the deterministic steps 1–4 and the Step 4c cost estimate (see
[Cost estimate](#cost-estimate-step-4c)). `cost` re-runs only the estimate for a
job that has already been analyzed; `--provision-uuid` overrides the UUID taken
from the job name and `--baseline` also shows the catalog baseline as a
cross-check.

The CronJob runs `rca-batch` directly. The legacy
`deploy/batch-rca-automation/batch_rca_headless.sh` path remains as a thin
compatibility wrapper that forwards arguments to `rca-batch`.

For a local batch run (after installing the package and configuring the
required settings):

```bash
rca-batch --limit 15
```

Use `--no-pre-filter` to skip matching jobs against recent known issues.
The pre-analysis gate extracts the first failed Ansible task and matches its
normalized signature. Analyzed results persist the failed task name in
`aap2_job_results.task_name` and its signature in the
`aap2_job_results.task_signature` JSONB column, so later batches can shortlist
historical failures by task and then compare signatures without reconstructing
them from local artifacts. When task context is unavailable, the gate falls back
to the catalog item and error text.
`RCA_MAX_PARALLEL_JOBS` sets the bound for parallel job pipelines and Agent SDK
queries (default `5`). The Step 6 Jira ticket preparation hook is intentionally
a no-op for now; no Jira integration or ticket creation is performed.

Per-job synthesis uses one Claude Agent SDK query to investigate artifacts,
verify GitHub evidence, and return the final summary. Python generates the
response schema from `AnalysisSummary.model_json_schema()`, constrains `job_id`
to the requested job, and passes it through the SDK's `output_format` option.
The SDK owns structured-output validation and
retries through its `StructuredOutput` tool. Python atomically writes the
successful `structured_output` to `step5_analysis_summary.json` and performs and
verifies upload. An SDK error or missing structured result fails the job.
See the [Agent SDK structured-output documentation](https://code.claude.com/docs/en/agent-sdk/structured-outputs)
for its validation and error behavior.
For GitHub configuration or code evidence with no event time in the supplied
artifacts, an empty `timestamp` string represents unavailable time.

All Claude model work uses the Agent SDK with the existing `CLAUDE_MODEL` and
backend configuration:
`CLAUDE_CODE_USE_VERTEX=1`, `CLOUD_ML_REGION`, `ANTHROPIC_VERTEX_PROJECT_ID`,
and optional `GOOGLE_APPLICATION_CREDENTIALS` for Vertex; otherwise
`ANTHROPIC_API_KEY` or `ANTHROPIC_AUTH_TOKEN` and optional `ANTHROPIC_BASE_URL`.
`CLAUDE_MODEL` is passed unchanged to the SDK; when it is unset, the SDK uses its
default model. The Helm deployment sets an explicit model. Token usage and cost
estimates come from the SDK's terminal result and model usage.

## Configuration and state

Configuration is read as data from `RCA_SETTINGS_FILE` (default discovery:
`./.claude/settings.json`, `./.claude/settings.local.json`, then
`~/.claude/settings.json`), `.env`, and the process environment. Precedence is
`.env` < `settings.json` < process environment. JSON values are parsed as
scalars and are not treated as shell code by Python.

Important settings include:

- `SOURCE_DB_*` for the AAP source and results tables.
- `JOB_LOGS_DIR`, `REMOTE_HOST`, and `REMOTE_DIR` for job-log retrieval.
- `SPLUNK_*` for fallback historical log evidence and `GITHUB_TOKEN` for
  deterministic enrichment.
- `REPORTING_MCP_TOKEN` (and optional `REPORTING_MCP_URL`) for the Step 4c cost
  estimate against the reporting database. Without a token the step is recorded
  as skipped. The Helm deployment does not set it by default.
  `rca-analyze setup` reports whether it is set but does not fail without it.
- `KUBECONFIG_PATH` or `K8S_CLUSTER_KUBECONFIG_MAP`, optional `K8S_CONTEXT`,
  and optional `K8S_CLUSTER_CONTEXT_MAP` for the Kubernetes live-evidence
  source, which is queried first. Splunk is used only when Kubernetes is
  unavailable. `K8S_CLUSTER_KUBECONFIG_MAP` is a JSON object from AAP cluster
  names to kubeconfig paths and takes precedence over `KUBECONFIG_PATH` when
  non-empty; `K8S_CLUSTER_CONTEXT_MAP` maps the same cluster names to
  kubeconfig context names.
- `JUMPBOX_URI` for uploading completed analysis when using a direct SSH target.
- Optional `SSH_JUMPBOX_ALIAS` to route uploads through a host configured in
  `~/.ssh/config` (the Helm cluster deployment uses `ci-jumpbox`). When set,
  SSH and rsync use the alias and take its host, user, and port from SSH config.
- `RCA_STATE_DIR` (default `~/.rca`) for writable reports and analysis state.
- `RCA_MAX_PARALLEL_JOBS` for bounded batch concurrency (default `5`).

Batch reports are written to `$RCA_STATE_DIR/reports/`. Per-job artifacts are
stored under `$RCA_STATE_DIR/.analysis/{job_id}/`.

`rca.models` provides Pydantic models for all eight JSON artifact contracts.
These define generated summaries, raw semantic aggregation responses, final
batch reports, assembled root-cause details, and the Step 4c cost estimate
(`CostEstimateArtifact`). Per-job synthesis and semantic
aggregation derive response schemas from `AnalysisSummary` and
`BatchSemanticOutput` with `model_json_schema()` and pass them to the Agent SDK. There are
no separately maintained JSON schema files. Models preserve rules for required
fields, nullable values, extra properties, and strict JSON types. Step 5 uses the
SDK's validated structured result directly; other model validation keeps the
original output dictionaries. Callers serializing
models should use `model_dump(exclude_unset=True)` to preserve omitted fields.
Stored root-cause validation retains its existing warning behavior, and invalid
semantic output uses the existing deterministic matching fallback.

## Performance

| Metric | Value |
|---|---:|
| Jobs analyzed | 50+ jobs/day |
| Success rate | ~95% |
| Init time | ~14 seconds |
| Analysis time | 2–3 minutes for 5–7 jobs (parallel) |

These figures describe the production workflow before packaging; the
package-layout change is intended to preserve its behavior.

## Output

Batch reports are written to
`$RCA_STATE_DIR/reports/batch_YYYYMMDD_HHMMSS.json`:

```json
{
  "batch_id": "batch_YYYYMMDD_HHMMSS",
  "generated_at": "2026-09-30T12:00:00Z",
  "total_jobs_requested": 4,
  "total_jobs_analyzed": 3,
  "total_jobs_failed": 1,
  "timing": {
    "agent_spawn": "2026-09-30T12:00:00Z",
    "agent_completion": {},
    "wall_clock_total_ms": 150000,
    "aggregation_completed_at": "2026-09-30T12:02:30Z"
  },
  "root_cause_category_breakdown": {
    "infrastructure": {
      "count": 3,
      "job_ids": ["1234567", "1234568", "1234569"],
      "description": "Infrastructure"
    }
  },
  "confidence_breakdown": {"high": 2, "medium": 1, "low": 0},
  "high_priority_recommendations": [],
  "job_summaries": [
    {
      "job_id": "1234567",
      "result_id": 42,
      "status": "analyzed",
      "historical_matches": [
        {
          "matched_result_id": 9,
          "recurrence_count": 3,
          "similarity_reasoning": "Same worker timeout signature.",
          "pattern_id": "9",
          "confidence": "high",
          "evidence": [
            {
              "statement_type": "observed",
              "kind": "error_signature",
              "description": "Both jobs report worker 7 timing out.",
              "source": "splunk"
            }
          ]
        }
      ]
    }
  ],
  "failed_analyses": [],
  "cross_job_patterns": [
    {
      "pattern": "Worker 7 timeout",
      "jobs": ["1234567", "1234568"],
      "description": "Both jobs time out in worker 7.",
      "source": "current_batch",
      "pattern_id": "9",
      "confidence": "high",
      "evidence": [
        {
          "statement_type": "observed",
          "kind": "component",
          "description": "Worker 7 is the failing component in both jobs.",
          "source": "splunk"
        }
      ]
    }
  ]
}
```

`pattern_id` is a report signal representing the canonical result ID for a
linked issue cluster. The durable relationship is stored in
`related_result_id`, with `related_result_confidence` annotating the link. The
anchor row has a null `related_result_id`; every other cluster member points
directly to that anchor.
`historical_matches` and `cross_job_patterns` remain report signals, but the
durable grouping is the canonical `related_result_id` anchor. Every analyzed
job gets its own result row. A cluster can therefore be read with a single
equality query on `related_result_id` and does not require recursion.

Per-job analysis files are saved under `$RCA_STATE_DIR/.analysis/{job_id}/`:
job context, selected Step 2 log evidence, the correlation timeline, GitHub
fetch history, the Step 4c cost estimate, and the Step 5 analysis summary. The
Step 2 filename `step2_splunk_logs.json` is retained for compatibility, but its
`datasource` field identifies whether it contains `splunk` or `k8s_live`
evidence.

## Cost estimate (Step 4c)

After the GitHub fetch, the pipeline estimates what the failing provision cost
and saves it as `step4c_cost_estimate.json`. The code is
`src/rca/analysis/cost_estimate.py`. It reads the reporting database through the
`reporting-db-prod` MCP server (read-only SQL over HTTP, see the architecture
diagram); every number comes from SQL and nothing is left to model judgement.

1. The provision UUID is taken from the job name in `step1_job_context.json`
   (or `--provision-uuid`).
2. `hours_failing` is `retired_at - provisioned_at` for that provision;
   `provisioned_at` is a proxy for when the failure began.
3. Comparable provisions are successful provisions of the same catalog item
   retired in the window before `provisioned_at`. The window widens from 7 to 14
   to 30 days until at least 3 match.
4. If none match, a catalog baseline is used: the median cost per lifetime hour
   of recent provisions of the catalog item, with outliers removed.
5. `estimated cost = median cost per hour × hours_failing`, with the range from
   the minimum and maximum cost per hour.

Confidence is `high` for 10 or more comparisons in the 7-day window, `medium`
for 3 to 9, and `low` for a wider window, fewer than 3, or the catalog baseline.
The result is an estimate, not billed cost (cost data can lag a day or more).
When the median equals the maximum it is flagged as skewed and the high end is
not a true upper bound.

The batch synthesis agent reads `step4c_cost_estimate.json` as optional context
and quotes it verbatim in its summary; it never computes a cost itself and the
estimate does not influence the root cause or confidence.

The step never fails the analysis: with no UUID, no `REPORTING_MCP_TOKEN`, or an
MCP error, it saves `{"skipped": true, "reason": ...}` and continues.

## Deployment and tests

The Docker image uses `python:3.12-slim` and installs the package, including
the pinned Claude Agent SDK. The CronJob prepares SSH/GCP credentials in its
init container before running `rca-batch`.

The chart creates the credential Secrets by default. Set `secrets.create: false`
when they already exist in the namespace and are managed outside the chart, for
example by GitOps; the CronJob still reads them by the names in `secrets.names`.

Kubernetes live evidence is disabled by default; when disabled, Step 2 uses
Splunk. Set `k8s.enabled: true` and provide an existing Secret through
`k8s.existingSecret` containing the kubeconfig under `k8s.kubeconfigKey`. The
chart mounts it read-only at `k8s.mountPath` and sets `KUBECONFIG_PATH`.
Configure `k8s.context` as the default context and `k8s.clusterContexts` as a
cluster-to-context mapping when jobs span multiple clusters. When
`k8s.clusterContexts` is non-empty, every cluster being analyzed must be mapped
so the live-evidence client cannot query the wrong cluster. The supplied
credentials need read access to pods, pod logs, and events in the target sandbox
namespaces. Use a self-contained kubeconfig with embedded certificates or token
credentials; exec-based authentication plugins require their binary to be
present in the image.

For a multi-key Secret containing one kubeconfig per cluster, set
`k8s.clusterKubeconfigs` to a cluster-to-key mapping instead of
`k8s.kubeconfigKey`. The chart mounts the whole Secret read-only at
`k8s.clusterKubeconfigMountPath` and sets `K8S_CLUSTER_KUBECONFIG_MAP` to the
resolved file paths. All analyzed clusters must be present in that mapping.

Use `deploy/run-eval.sh <job-id>` to run the installed single-job entry point
inside the existing eval pod.

```bash
.venv/bin/pytest
tests/run_integration_tests.sh
helm lint deploy/helm -f deploy/helm/values.example.yaml
```

PostgreSQL integration tests use a separate local test database and skip when
it is unavailable. Never point the test database settings at production.

## License

Apache License 2.0 — see [LICENSE](LICENSE).
