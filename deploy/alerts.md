# `dataslip` Logging & Alerting Rules

`dataslip` writes structured JSON reports to `stdout` and human-readable error diagnostics to `stderr`. Route **both** streams to your centralized log aggregator (CloudWatch Logs, Datadog, Grafana Loki, Splunk).

## Exit Code Mapping

Matches `DataslipError::exit_code()` in [error.rs](../crates/dataslip-core/src/error.rs):

| Exit Code | Meaning | Alert Severity | Retry? |
|---:|---|---|---|
| `0` | Success (or `dataslip compare` without `--fail-on-drift`) | None | N/A |
| `1` | Runtime / IO / checkpoint error, or data drift with `dataslip compare --fail-on-drift` | **Warning / Page** (context-dependent) | Check cause |
| `2` | `ConfigInvalid`, `SchemaMismatch`, or `CapabilityUnsupported` | **Page (high)** | **No** (fix config/schema) |
| `3` | `AuthFailed` (expired/invalid credentials or IAM/RBAC denied) | **Page (high)** | **No** (rotate/fix auth) |
| `137` | Container killed by OOMKiller (`SIGKILL`) | **Page (critical)** | Lower `--max-arrow-memory-mb` or raise `mem_limit` |

---

## Alert Rule Templates

### 1. Prometheus / Alertmanager (Kubernetes Job or Batch Exporter)

```yaml
groups:
  - name: dataslip
    rules:
      - alert: DataslipJobFailed
        expr: kube_job_status_failed{job_name=~"dataslip-.*"} > 0
        for: 0m
        labels:
          severity: critical
        annotations:
          summary: "dataslip job {{ $labels.job_name }} exited non-zero"
          description: "Inspect structured stdout JSON and stderr logs; check exit code (1=runtime/drift, 2=config/schema, 3=auth, 137=OOM)."

      - alert: DataslipJobOOMKilled
        expr: kube_pod_container_status_last_terminated_reason{container="dataslip",reason="OOMKilled"} == 1
        for: 0m
        labels:
          severity: critical
        annotations:
          summary: "dataslip container OOMKilled in {{ $labels.pod }}"
          description: "Reduce --max-arrow-memory-mb or increase container mem_limit (keep Arrow cap <= 50% of mem_limit)."

      - alert: DataslipJobStale
        expr: time() - kube_job_status_completion_time{job_name=~"dataslip-.*"} > 86400
        for: 15m
        labels:
          severity: warning
        annotations:
          summary: "No successful dataslip completion in 24h for {{ $labels.job_name }}"
```

### 2. Grafana Loki (LogQL)

```logql
# Any ERROR emitted to stderr or JSON error report
sum by (job, env) (count_over_time({service="dataslip"} |~ "(?i)(error|failed|authfailed|oom)" [15m])) > 0
```

### 3. AWS CloudWatch Logs Metric Filter

- Filter pattern: `?"ERROR" ?"AuthFailed" ?"ConfigInvalid" ?"SchemaMismatch" ?"CheckpointCorrupt"`
- Metric namespace: `dataslip/Production`
- Alarm threshold: `Sum >= 1` within `5 minutes`

---

## Log Aggregation Checklist (Target Environment)

- [ ] Forward container `stdout` (JSON) and `stderr` (errors) to log aggregator without dropping `stderr`.
- [ ] Configure log rotation on Docker hosts (see `logging` block in [docker-compose.prod.yml](docker-compose.prod.yml)).
- [ ] Verify credentials are **never** logged (all secrets supplied via `uri_env`).
- [ ] Attach alert notifications (PagerDuty/Slack/Opsgenie) for exit codes `1`, `2`, `3`, and `137`.
