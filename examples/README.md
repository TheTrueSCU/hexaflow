# 📚 Hexaflow Examples

Practical reference implementations demonstrating the power and ergonomics of `hexaflow`.

---

## 1. E-Commerce Order Fulfillment (`order_pipeline.py`)

A full multi-stage pipeline demonstrating:
* **Stage 1 (Sequential)**: Cart validation and subtotal computation.
* **Stage 2 (Concurrent Fan-Out / Split)**: Parallel credit card authorization and inventory warehouse reservation.
* **Stage 3 (Join Barrier)**: Shipping label generation requiring both upstream parents to complete.
* **Resilience**: Transient retry policy with exponential backoff and persistent SQLite checkpointing.

### Running the Example

```bash
# Run directly with Python
python examples/order_pipeline.py

# Or execute with the hexaflow CLI
hexaflow run examples/order_pipeline.py:wf
# Or using the 'hf' shortcut:
hf run examples/order_pipeline.py:wf
```

### Inspecting Execution State

```bash
# View stages, steps, status badges, and timing
hf status <run_id>

# Inspect inputs, outputs, or error tracebacks for any step
hf inspect <run_id> create_shipment_label
```

---

## 2. Prowler Multi-Target Security Posture (`prowler_posture_pipeline.py`)

A fan-out / join-barrier security posture workflow demonstrating:
* **Stage 1 (Sequential)**: Resolve target identifiers, severity threshold, and run mode from environment variables.
* **Stage 2 (Concurrent Fan-Out / Split)**: Run Prowler audits in parallel across GitHub, Kubernetes, and cloud targets.
* **Stage 3 (Join Barrier)**: Aggregate OCSF/JSON findings by severity and optionally fail when high/critical findings exceed zero.

### Running the Example

```bash
# Safe dry-run (default when PROWLER_DRY_RUN=1 or prowler is not installed)
uv run python examples/prowler_posture_pipeline.py

# Live execution against configured targets
PROWLER_DRY_RUN=0 PROWLER_GITHUB_ORG=TheTrueSCU PROWLER_FAIL_ON_FINDINGS=1 \
  uv run hf run examples/prowler_posture_pipeline.py:wf
```
