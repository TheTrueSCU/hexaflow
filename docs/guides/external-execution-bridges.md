# External Execution Bridges

> Keep DAG orchestration, checkpoints, and saga compensations inside **Hexaflow** while delegating heavy or isolated step payloads to external compute engines.

## Orchestrator vs. Distributed Worker Boundary

```mermaid
flowchart LR
    HF["Hexaflow<br/>(In-process DAG, Memento checkpoints, Sagas)"]
    HSF["hexastack-flow<br/>(CQRS bridge & hexaqueue_fanout runner)"]
    HQW["hexaqueue-workflow<br/>(Distributed HPC cluster execution & CAS staging)"]

    HF --> HSF --> HQW
```

- **Use Hexaflow directly** when steps run in-process (async coroutines or thread pool) with SQLite Memento crash recovery.
- **Add [`hexastack-flow`](https://dopplereffect.us/hexastack/developer-guide/hexastack-flow/)** when embedding Hexaflow inside a Hexagonal service with CQRS `CommandStep` / `QueryStep` dispatch or fanout delegation via `hexastack_flow.adapters.runners.hexaqueue_fanout`.
- **Add [`hexaqueue-workflow`](https://dopplereffect.us/hexaqueue/packages/)** when individual DAG steps require multi-node scheduling, GPU claims, CAS artifact staging, or fair-share queueing across a [**Hexaqueue**](https://dopplereffect.us/hexaqueue/) cluster.

## Design Invariants

1. **Pure Orchestrator State**: Checkpoints and reverse-topological compensations remain authoritative in Hexaflow's state store; remote executors only report step completion, outputs, or failure codes.
2. **Idempotent Remote Steps**: External steps must accept retries cleanly because Memento recovery or worker preemption may re-submit an incomplete step.
3. **Overlay-Agnostic Transport**: Submit step payloads over the configured runner adapter without leaking cluster transport details into workflow definitions.
