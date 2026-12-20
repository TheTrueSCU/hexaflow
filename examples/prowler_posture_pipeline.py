"""Prowler Multi-Target Security Posture Pipeline - Reference Hexaflow Workflow.

Notes/Architectural Intent:
    Demonstrates fanning out Prowler posture audits (GitHub org, Kubernetes, and
    cloud account targets) across concurrent DAG steps, normalizing OCSF/JSON
    findings per target, and joining on an aggregation gate that can alert or
    fail on high/critical findings.

    Defaults to safe local execution: when the ``prowler`` CLI is unavailable or
    ``PROWLER_DRY_RUN=1`` is set, each scan step returns a structured skipped
    payload instead of failing on missing cloud credentials.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from typing import Any

from hexaflow import RetryPolicy, StageExecutionMode, Workflow

wf = Workflow(
    name="prowler_posture_audit",
    version="1.0.0",
    description="Parallel Prowler security posture scans with OCSF/JSON aggregation and alerting.",
)


def _parse_ocsf_findings(raw_stdout: str) -> list[dict[str, Any]]:
    """Parse Prowler OCSF JSON (array or NDJSON) output into finding records.

    Args:
        raw_stdout: Raw standard output emitted by ``prowler``.

    Returns:
        A list of parsed finding dictionaries.

    Notes/Architectural Intent:
        Supports both a single JSON array and line-delimited JSON objects so
        the example mirrors the parsing behavior used by ``hexaqual iac posture``.
    """
    text = raw_stdout.strip()
    if not text:
        return []
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        findings: list[dict[str, Any]] = []
        for line in text.splitlines():
            stripped = line.strip()
            if not stripped:
                continue
            try:
                item = json.loads(stripped)
            except json.JSONDecodeError:
                continue
            if isinstance(item, dict):
                findings.append(item)
        return findings
    if isinstance(parsed, list):
        return [item for item in parsed if isinstance(item, dict)]
    if isinstance(parsed, dict):
        return [parsed]
    return []


def _run_prowler_target(
    *,
    provider: str,
    target_label: str,
    extra_args: list[str],
    severity: str,
    dry_run: bool,
) -> dict[str, Any]:
    """Execute a single Prowler target scan and normalize its result payload.

    Args:
        provider: Prowler provider subcommand (e.g. ``github``, ``kubernetes``, ``gcp``).
        target_label: Human-readable target identifier for reporting.
        extra_args: Additional CLI flags appended to ``prowler <provider>``.
        severity: Comma-separated Prowler severity filter (e.g. ``critical,high``).
        dry_run: When ``True``, skip subprocess execution and return a stub payload.

    Returns:
        Normalized scan summary containing status, target metadata, and findings.

    Notes/Architectural Intent:
        Never uses ``shell=True``; all target arguments are passed as an explicit
        argv list. Gracefully reports ``SKIPPED`` when ``prowler`` is not installed
        so the example remains runnable in offline or unauthenticated environments.
    """
    prowler_bin = shutil.which("prowler")
    if dry_run or prowler_bin is None:
        reason = "PROWLER_DRY_RUN enabled" if dry_run else "prowler binary not found on PATH"
        return {
            "provider": provider,
            "target": target_label,
            "status": "SKIPPED",
            "reason": reason,
            "findings": [],
        }

    cmd = [
        prowler_bin,
        provider,
        "--severity",
        *[item.strip() for item in severity.split(",") if item.strip()],
        "--output-modes",
        "json-ocsf",
        *extra_args,
    ]
    completed = subprocess.run(
        cmd,
        check=False,
        capture_output=True,
        text=True,
    )
    findings = _parse_ocsf_findings(completed.stdout)
    status = "PASS" if completed.returncode == 0 else "FINDINGS_OR_ERROR"
    return {
        "provider": provider,
        "target": target_label,
        "status": status,
        "returncode": completed.returncode,
        "findings": findings,
    }


def _count_by_severity(findings: list[dict[str, Any]]) -> dict[str, int]:
    """Tally parsed OCSF/JSON findings by lowercase severity label.

    Args:
        findings: Normalized list of finding dictionaries.

    Returns:
        Mapping of severity name (``critical``, ``high``, ``medium``, ``low``,
        ``informational``, ``unknown``) to finding count.
    """
    counts: dict[str, int] = {
        "critical": 0,
        "high": 0,
        "medium": 0,
        "low": 0,
        "informational": 0,
        "unknown": 0,
    }
    for finding in findings:
        raw_sev = finding.get("severity") or finding.get("Severity") or "unknown"
        key = str(raw_sev).strip().lower()
        if key not in counts:
            key = "unknown"
        counts[key] += 1
    return counts


# Stage 1: Resolve scan configuration and targets
@wf.stage("configure", description="Resolve Prowler targets, severity filter, and run mode.")
@wf.step("resolve_targets", retries=RetryPolicy(max_attempts=1))
def resolve_targets(ctx: Any) -> dict[str, Any]:
    """Resolve target metadata and severity thresholds from environment variables.

    Args:
        ctx: Hexaflow step execution context.

    Returns:
        Scan configuration dict consumed by all parallel scan steps.
    """
    _ = ctx
    dry_run = os.environ.get("PROWLER_DRY_RUN", "1").strip().lower() in {"1", "true", "yes"}
    fail_on_findings = os.environ.get("PROWLER_FAIL_ON_FINDINGS", "0").strip().lower() in {
        "1",
        "true",
        "yes",
    }
    return {
        "github_org": os.environ.get("PROWLER_GITHUB_ORG", "TheTrueSCU"),
        "kube_context": os.environ.get("PROWLER_KUBE_CONTEXT", "default"),
        "cloud_provider": os.environ.get("PROWLER_CLOUD_PROVIDER", "gcp"),
        "cloud_account": os.environ.get("PROWLER_CLOUD_ACCOUNT", "example-project"),
        "severity": os.environ.get("PROWLER_SEVERITY", "critical,high"),
        "dry_run": dry_run,
        "fail_on_findings": fail_on_findings,
    }


# Stage 2: Concurrent multi-target Prowler fan-out
@wf.stage(
    "scan",
    execution_mode=StageExecutionMode.CONCURRENT_ALL,
    description="Run Prowler posture scans concurrently across GitHub, Kubernetes, and cloud targets.",
)
@wf.step("scan_github", depends_on=["resolve_targets"])
def scan_github(ctx: Any) -> dict[str, Any]:
    """Scan a GitHub organization's security posture using ``prowler github``.

    Args:
        ctx: Hexaflow step execution context containing ``resolve_targets`` output.

    Returns:
        Normalized GitHub posture scan result.
    """
    cfg = ctx.inputs["resolve_targets"]
    org = str(cfg["github_org"])
    print(f"  [Scan 2A] Auditing GitHub org '{org}'...")
    return _run_prowler_target(
        provider="github",
        target_label=f"github:{org}",
        extra_args=["--organization", org],
        severity=str(cfg["severity"]),
        dry_run=bool(cfg["dry_run"]),
    )


@wf.stage("scan")
@wf.step("scan_kubernetes", depends_on=["resolve_targets"])
def scan_kubernetes(ctx: Any) -> dict[str, Any]:
    """Scan a Kubernetes cluster's posture using ``prowler kubernetes``.

    Args:
        ctx: Hexaflow step execution context containing ``resolve_targets`` output.

    Returns:
        Normalized Kubernetes posture scan result.
    """
    cfg = ctx.inputs["resolve_targets"]
    kube_context = str(cfg["kube_context"])
    print(f"  [Scan 2B] Auditing Kubernetes context '{kube_context}'...")
    return _run_prowler_target(
        provider="kubernetes",
        target_label=f"kubernetes:{kube_context}",
        extra_args=["--context", kube_context],
        severity=str(cfg["severity"]),
        dry_run=bool(cfg["dry_run"]),
    )


@wf.stage("scan")
@wf.step("scan_cloud", depends_on=["resolve_targets"])
def scan_cloud(ctx: Any) -> dict[str, Any]:
    """Scan a cloud provider account using ``prowler <cloud_provider>``.

    Args:
        ctx: Hexaflow step execution context containing ``resolve_targets`` output.

    Returns:
        Normalized cloud posture scan result.
    """
    cfg = ctx.inputs["resolve_targets"]
    provider = str(cfg["cloud_provider"])
    account = str(cfg["cloud_account"])
    print(f"  [Scan 2C] Auditing cloud target '{provider}:{account}'...")
    return _run_prowler_target(
        provider=provider,
        target_label=f"{provider}:{account}",
        extra_args=[],
        severity=str(cfg["severity"]),
        dry_run=bool(cfg["dry_run"]),
    )


# Stage 3: Aggregate OCSF/JSON results and apply alerting/failure gate
@wf.stage("report", description="Aggregate posture findings and fail on high/critical counts.")
@wf.step(
    "aggregate_findings",
    depends_on=["resolve_targets", "scan_github", "scan_kubernetes", "scan_cloud"],
)
def aggregate_findings(ctx: Any) -> dict[str, Any]:
    """Aggregate findings from all Prowler scan steps and evaluate severity thresholds.

    Args:
        ctx: Hexaflow step execution context containing all scan step outputs.

    Returns:
        Aggregated summary dictionary with per-target statuses and severity totals.

    Raises:
        RuntimeError: When ``PROWLER_FAIL_ON_FINDINGS=1`` and any high or critical
            findings are present.
    """
    cfg = ctx.inputs["resolve_targets"]
    results = [
        ctx.inputs["scan_github"],
        ctx.inputs["scan_kubernetes"],
        ctx.inputs["scan_cloud"],
    ]

    totals: dict[str, int] = {
        "critical": 0,
        "high": 0,
        "medium": 0,
        "low": 0,
        "informational": 0,
        "unknown": 0,
    }
    target_summaries: list[dict[str, Any]] = []
    for res in results:
        findings = list(res.get("findings", []))
        counts = _count_by_severity(findings)
        for key, value in counts.items():
            totals[key] += value
        target_summaries.append(
            {
                "target": res["target"],
                "status": res["status"],
                "finding_count": len(findings),
                "severity_counts": counts,
            }
        )

    blocking = totals["critical"] + totals["high"]
    print(
        f"  [Report 3] Aggregated {len(results)} target(s): "
        f"critical={totals['critical']}, high={totals['high']}, "
        f"medium={totals['medium']}, low={totals['low']}"
    )
    if bool(cfg["fail_on_findings"]) and blocking > 0:
        msg = f"Prowler posture gate failed with {blocking} high/critical finding(s)."
        raise RuntimeError(msg)

    return {
        "targets": target_summaries,
        "totals": totals,
        "blocking_findings": blocking,
    }


if __name__ == "__main__":
    print(f"Executing workflow '{wf.name}'...")
    state = wf.run()
    print(f"Workflow Status: {state.status.value} (Run ID: {state.run_id})")

    for step_name, chk in state.step_checkpoints.items():
        print(f"  - {step_name}: {chk.status.value} (took {chk.duration_seconds:.2f}s)")
