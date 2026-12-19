# Architectural Decision Records (ADRs) & Infrastructure Invariants

> **Scope**: Authoritative historical log of foundational architectural decisions, structural constraints, and quality invariants governing **Hexaflow** and its embeddable DAG workflow engine.
>
> This document captures **why** specific paradigms were chosen, **what was rejected**, and the **machine gates** that physically prevent architectural drift. It serves as persistent memory across release cycles and AI pair-programming sessions.

---

## Decision Index

| ADR ID | Title | Date / Milestone | Status | Key Invariant |
|---|---|---|---|---|
| [**ADR-001**](#adr-001-strict-hexagonal-layer-boundaries-pure-domain-workflows) | Strict Hexagonal Layer Boundaries & Pure Domain Workflows | 2026-08-20 (`v0.1.0`) | **Accepted** | Core `domain/` has zero I/O or engine/storage framework dependencies; enforced via `import-linter`. |
| [**ADR-002**](#adr-002-reversible-step-execution-saga-compensation-pairings) | Reversible Step Execution & Saga Compensation Pairings | 2026-09-01 (`v0.2.0`) | **Accepted** | Steps pair forward execution with `compensation=` handlers that unwind in reverse completion order on explicit `abort()`. |
| [**ADR-003**](#adr-003-declarative-workflow-model-runtime-state-serialization) | Declarative Workflow Model & Runtime State Serialization | 2026-09-10 (`v0.3.0`) | **Accepted** | Runtime state and checkpoints serialize to JSON for resumption, while Pydantic v2 DAG schemas enable static analysis. |
| [**ADR-004**](#adr-004-anti-fake-pass-exercise-gates-boundary-mutation-auditing) | Anti-Fake-Pass Exercise Gates & Boundary Mutation Auditing | 2026-10-18 (`v0.4.0`) | **Accepted** | Zero test collection is a fatal failure; mutation testing audits workflow failure handler efficacy. |
| [**ADR-005**](#adr-005-topological-dag-pipeline-visualization-critical-path-analysis) | Topological DAG Pipeline Visualization & Critical Path Analysis | 2026-10-14 (`v0.4.0`) | **Accepted** | GitHub Actions and workflow DAGs render directly into Mermaid graphs and compute critical path bottlenecks. |
| [**ADR-006**](#adr-006-modularity-ceiling-800-lines-for-engine-dsl-modules) | Modularity Ceiling (`<= 800` Lines) for Engine & DSL Modules | 2026-12-16 (`v0.5.5`) | **Accepted** | `src/` modules stay `<= 800` lines; `local_async` engine and DSL builder are split with 1:1 test parity and unchanged public imports. |
| [**ADR-007**](#adr-007-any-free-domain-ports-typing) | `Any`-Free `domain/` & `ports/` Typing | 2026-12-18 (post-`v0.5.5`, PR #81) | **Accepted** | Bare `Any` is eliminated from `domain/` and `ports/`; enforced by the `hexaqual` AST `domain`/`ports` `Any` gate. |
| [**ADR-008**](#adr-008-locked-dependency-installs-pip-audit-update-cooldown) | Locked Dependency Installs, `pip-audit` & Update Cooldown | 2026-12-17 (post-`v0.5.5`, PRs #78, #80) | **Accepted** | CI uses `uv sync --locked` plus `pip-audit`; Dependabot/`uv` apply a 7-day cooldown exempting internal `hexa*` packages. |

---

### ADR-001: Strict Hexagonal Layer Boundaries & Pure Domain Workflows

- **Date & Milestone**: 2026-08-20 (`v0.1.0`)
- **Status**: Accepted
- **Context & Problem Statement**:
  Workflow engines frequently couple DAG scheduling, step definition, and business rules directly with external execution runners, multiprocessing pools, or storage backends. This entanglement makes it impossible to run workflows deterministically in memory during tests without spinning up databases or subprocesses.
- **Decision**:
  Enforce strict 3-layer Hexagonal boundaries (`adapters` -> `ports` -> `domain`) alongside declarative `dsl/` and driving `cli/` layers:
  - `domain/`: Workflow DAG models (`WorkflowDefinition`, `StageDefinition`, `StepDefinition` using Pydantic v2), `WorkflowGraph`, `RetryPolicy`, and state models with **0** disk/network I/O or execution engine dependencies.
  - `ports/`: Abstract interfaces defining execution (`WorkflowEnginePort`), persistence (`WorkflowStateStorePort`), graph rendering (`GraphRendererPort`), and middleware (`StepMiddlewarePort` `Protocol`).
  - `adapters/`: Concrete implementations (`AsyncioWorkflowEngine`, `InMemoryStateStore`, `SqliteStateStore`, step middlewares, and Mermaid/DOT/ASCII/JSON renderers + GitHub Actions YAML loader).
  - `dsl/`: Declarative builder API (`Workflow`) constructing validated domain DAGs without leaking implementation details.
  - `cli/`: Typer and Rich command dispatchers (`hexaflow` / `hf`) that render, validate, inspect, and execute workflows from terminal entrypoints.
- **The Invariant ("The Why")**:
  A workflow DAG is a pure mathematical graph. Step sequencing, condition branching, and state transitions must be completely testable in microsecond in-memory tests.
- **Alternatives Considered & Rejected**:
  - *Coupling steps to Celery / Airflow / Temporal tasks*: Rejected because an embeddable engine must function within single-process applications, CLI scripts, and hermetic CI pipelines without requiring external infrastructure daemons.
- **Enforcement Mechanism**:
  - Enforced by `[tool.importlinter]` via `uv run hexaqual deps linter`.

---

### ADR-002: Reversible Step Execution & Saga Compensation Pairings

- **Date & Milestone**: 2026-09-01 (`v0.2.0`)
- **Status**: Accepted
- **Context & Problem Statement**:
  Multi-step operations (such as payment processing, order dispatch, or multi-repo deployments) can fail at any stage. In distributed environments without two-phase commit (2PC), partial execution leaves systems in corrupt, half-finished states.
- **Decision**:
  Implement the distributed Saga pattern directly within step definitions. Each forward step execution can declare a `compensation` callable via `@wf.step(..., compensation=...)` or `@wf.map_step(...)`. When a DAG execution halts due to an unhandled step error, it transitions to `WorkflowStatus.SUSPENDED` preserving checkpoints; calling `wf.abort(run_id)` or `hexaflow abort` unwinds completed step compensations in reverse completion order (LIFO).
- **The Invariant ("The Why")**:
  Every side-effecting action modeled in a Hexaflow workflow must have an explicit compensation or declared point-of-no-return idempotency rule.
- **Alternatives Considered & Rejected**:
  - *Distributed transactions (XA/2PC)*: Rejected due to prohibitive latency, database locking, and failure in cross-service REST/gRPC environments.
- **Enforcement Mechanism**:
  - Compensation reversal verification tests in `tests/e2e/test_saga_compensation.py`, `tests/unit/adapters/engines/local_async/test_engine.py`, and `tests/properties/test_dag_oracle.py`.

---

### ADR-003: Declarative Workflow Model & Runtime State Serialization

- **Date & Milestone**: 2026-09-10 (`v0.3.0`)
- **Status**: Accepted
- **Context & Problem Statement**:
  Configuring workflows solely in imperative Python code prevents visualization tools, web DevTools, and AI coding assistants from inspecting or validating workflow structures prior to execution.
- **Decision**:
  Standardize the workflow DAG representation (`WorkflowDefinition`, `StageDefinition`, `StepDefinition`) and runtime state (`WorkflowExecutionState`, `CheckpointRecord`, `WorkflowMemento`) on Pydantic v2 models. While workflow definitions hold Python step/compensation callables, their graph structure (`WorkflowGraph`) is statically introspectable and exports cleanly to JSON/Mermaid/DOT/ASCII, runtime execution state and checkpoints serialize cleanly to JSON for checkpointing/resumption, and `GitHubActionsYamlLoader` imports GitHub Actions YAML workflows for DAG visualization.
- **The Invariant ("The Why")**:
  A workflow's graph structure must be introspectable, statically verifiable, and visualizable without executing any user step code, while runtime state serializes deterministically across restarts.
- **Alternatives Considered & Rejected**:
  - *Opaque Python generators / coroutines*: Rejected because inspecting execution graphs from arbitrary generator bytecodes is fragile and cannot be shared across polyglot tooling.
- **Enforcement Mechanism**:
  - Property-based Hypothesis equivalence and DAG invariant tests in `tests/properties/test_dag_oracle.py` and `tests/properties/test_dag_properties.py`.

---

### ADR-004: Anti-Fake-Pass Exercise Gates & Boundary Mutation Auditing

- **Date & Milestone**: 2026-10-18 (`v0.4.0`)
- **Status**: Accepted
- **Context & Problem Statement**:
  Workflow engines require high test reliability because subtle bugs in edge-case branching (e.g. split/join concurrency or error compensations) cause silent pipeline deadlocks. Handwritten mocks often result in fake-green tests where assertion coverage is near-zero.
- **Decision**:
  Enforce two strict exercise gates:
  1. `hexaqual test run` treats pytest exit code 5 (0 tests collected) as an immediate fatal error unless `--allow-empty` is explicitly passed.
  2. `hexaqual mutate run` executes mutation testing to verify that step condition assertions and compensation triggers are actively tested.
- **The Invariant ("The Why")**:
  Workflow branching logic and compensation sequences must kill boundary mutants. High code coverage without mutation resistance is invalid.
- **Alternatives Considered & Rejected**:
  - *Relying solely on line coverage*: Rejected because line coverage does not prove that assertions test failure states.
- **Enforcement Mechanism**:
  - Pre-commit quality gate and mutation test suites.

---

### ADR-005: Topological DAG Pipeline Visualization & Critical Path Analysis

- **Date & Milestone**: 2026-10-14 (`v0.4.0`)
- **Status**: Accepted
- **Context & Problem Statement**:
  Complex CI pipelines (such as GitHub Actions workflows) are difficult to comprehend from raw YAML files. Developers and autonomous agents struggle to understand stage dependencies, parallelism, and critical path bottlenecks.
- **Decision**:
  Provide native CLI and library capabilities (`hexaflow graph render <workflow.yml> --summary --critical-path`) that parse GitHub Actions workflows and Hexaflow DAGs, construct topological graphs, compute critical paths, and render Mermaid diagrams and summary tables in CI job summaries.
- **The Invariant ("The Why")**:
  Every CI pipeline in the Hexa- ecosystem must visually document its dependency graph and critical path in every CI run.
- **Alternatives Considered & Rejected**:
  - *External proprietary CI visualization services*: Rejected in favor of an open-source, local-first embeddable CLI command.
- **Enforcement Mechanism**:
  - Step `Visualize Pipeline DAG & Critical Path via Hexaflow` in all ecosystem `.github/workflows/ci.yml` files.

---

### ADR-006: Modularity Ceiling (`<= 800` Lines) for Engine & DSL Modules

- **Date & Milestone**: 2026-12-16 (`v0.5.5`, PR #75)
- **Status**: Accepted
- **Context & Problem Statement**:
  `adapters/engines/local_async.py` had grown to ~1,360 lines and `dsl/builder.py` was similarly oversized, mixing scheduling, step execution, map fan-out, and trampolines in single modules that were hard to review and inflated AI context windows.
- **Decision**:
  Split `local_async.py` into the `adapters/engines/local_async/` package (`engine.py`, `step_runner.py`, `map_runner.py`, `trampolines.py`) and extract `dsl/step_builder.py` from `dsl/builder.py`, keeping every `src/` module `<= 800` lines (per `hexaqual-modularity.md`) with 1:1 mirrored unit tests and unchanged public imports (`hexaflow.Workflow`, `AsyncioWorkflowEngine`).
- **The Invariant (\"The Why\")**:
  Production modules stay small and single-purpose without breaking downstream consumers (`hexastack-flow`, `hexaqueue-workflow`, `hexaqual`).
- **Alternatives Considered & Rejected**:
  - *Leaving the monolithic engine and documenting it*: Rejected because oversized modules degrade reviewability and invite merge conflicts.
- **Enforcement Mechanism**:
  - `hexaqual parity test` and the `hexaqual-modularity.md` agent rule.

---

### ADR-007: `Any`-Free `domain/` & `ports/` Typing

- **Date & Milestone**: 2026-12-18 (PR #81)
- **Status**: Accepted
- **Context & Problem Statement**:
  Bare `Any` annotations in `domain/` and `ports/` erase type information at the exact boundaries where adapters and consumers (`hexastack-flow`, `hexaqueue-workflow`) depend on precise contracts.
- **Decision**:
  Eliminate bare `Any` from `domain/` and `ports/` and rely on the `hexaqual` AST `domain`/`ports` `Any` gate (`hexaqual statements check-any`, `hexaqual-domain-any` hook) to keep it that way.
- **The Invariant (\"The Why\")**:
  Core workflow models and port contracts are fully typed; `Any` may appear only in adapters where third-party boundaries require it.
- **Alternatives Considered & Rejected**:
  - *Prose-only typing guidance*: Rejected because contributors and AI assistants reintroduce `Any` without a deterministic gate.
- **Enforcement Mechanism**:
  - `hexaqual statements check-any` in pre-commit and CI.

---

### ADR-008: Locked Dependency Installs, `pip-audit` & Update Cooldown

- **Date & Milestone**: 2026-12-17 (PRs #78, #80)
- **Status**: Accepted
- **Context & Problem Statement**:
  Unpinned installs and immediate adoption of freshly published upstream releases expose CI to supply-chain compromise and non-reproducible builds.
- **Decision**:
  CI installs with `uv sync --locked` and runs `pip-audit`; Dependabot and `uv` apply a 7-day update cooldown that exempts internal `hexa*` packages so ecosystem upgrades flow immediately.
- **The Invariant (\"The Why\")**:
  CI builds are reproducible from the lockfile and newly published third-party releases are not adopted before the community has had time to flag malicious versions.
- **Alternatives Considered & Rejected**:
  - *Floating `uv sync` without `--locked`*: Rejected because resolution drift can silently change tested dependencies.
- **Enforcement Mechanism**:
  - `.github/workflows/ci.yml` locked-sync and `pip-audit` steps; `.github/dependabot.yml` cooldown configuration.
