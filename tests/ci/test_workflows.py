"""GitHub Actions workflow validation tests for hexaflow.

Notes/Architectural Intent:
    Adopts ``WorkflowTestCase``, ``actionlint``, and ``wrkflw validate`` from
    ``hexaqual`` (``hexaflow#61``) to verify ``ci.yml``, ``fuzz.yml``,
    ``mutation_scheduled.yml``, and ``release.yml`` before pushing.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from hexaqual.adapters.runners.workflows_runner import (
    evaluate_workflow_cases,
    find_workflow_tool,
    run_actionlint,
    run_wrkflw_validate,
)
from hexaqual.domain.workflows import WorkflowTestCase


def _repo_root(request: pytest.FixtureRequest) -> Path:
    return Path(request.config.rootpath)


def test_actionlint_passes_all_workflows(request: pytest.FixtureRequest) -> None:
    """Verify actionlint passes with zero errors across hexaflow workflows."""
    if find_workflow_tool("actionlint") is None:
        pytest.skip("actionlint is not installed")
    res = run_actionlint(_repo_root(request))
    assert res.returncode == 0, f"actionlint failed:\n{res.stdout}\n{res.stderr}"


def test_wrkflw_validates_all_workflows(request: pytest.FixtureRequest) -> None:
    """Verify wrkflw validate accepts all hexaflow workflows."""
    if find_workflow_tool("wrkflw") is None:
        pytest.skip("wrkflw is not installed")
    res = run_wrkflw_validate(_repo_root(request))
    assert res.returncode == 0, f"wrkflw validate failed:\n{res.stdout}\n{res.stderr}"


WORKFLOW_CASES: tuple[WorkflowTestCase, ...] = (
    WorkflowTestCase(
        name="pr-ci-graph",
        workflow_file="ci.yml",
        event_name="pull_request",
        expected_jobs_run=(
            "quality-gate",
            "cluster-probe",
            "test-suite",
            "hypothesis-fuzzing",
            "plan-mutations",
            "mutation-verification",
            "ci-success",
        ),
    ),
    WorkflowTestCase(
        name="push-ci-graph",
        workflow_file="ci.yml",
        event_name="push",
        expected_jobs_run=(
            "quality-gate",
            "cluster-probe",
            "test-suite",
            "ci-success",
        ),
    ),
    WorkflowTestCase(
        name="repository-dispatch-triggers-ci-finalize",
        workflow_file="ci-finalize.yml",
        event_name="repository_dispatch",
        event_payload={
            "action": "hexaqueue-run-completed",
            "client_payload": {
                "gh_run_id": "12345",
                "head_sha": "d" * 40,
                "hexaqueue_run_id": "run-1",
                "status": "COMPLETED",
            },
        },
        expected_jobs_run=("ci-success",),
    ),
)


def test_act_dry_run_job_graph(tmp_path: Path, request: pytest.FixtureRequest) -> None:
    """Verify act -l schedules expected jobs for each WorkflowTestCase."""
    if find_workflow_tool("act") is None:
        pytest.skip("act is not installed")
    failures = evaluate_workflow_cases(_repo_root(request), WORKFLOW_CASES, tmp_path)
    assert failures == [], "\n".join(failures)
