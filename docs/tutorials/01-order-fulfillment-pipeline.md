# Tutorial: Order Fulfillment Pipeline

This tutorial walks through implementing an e-commerce order fulfillment pipeline with validation, concurrent processing (fan-out), join barrier synchronization, and error handling.

---

## 🎯 What We're Building

An order processing pipeline consisting of three distinct stages:

```mermaid
graph TD
    V[validate_cart\nStage: Validation] --> P1[authorize_payment\nStage: Processing]
    V --> P2[reserve_inventory\nStage: Processing]
    P1 --> F[create_shipment_label\nStage: Fulfillment]
    P2 --> F
```

1. **Stage 1 (Validation)**: Validates line items and totals sequentially.
2. **Stage 2 (Processing Split)**: Authorizes payment and reserves warehouse inventory **concurrently**.
3. **Stage 3 (Fulfillment Join)**: Issues courier shipping label only after **both** payment and inventory reservation complete.

---

## 🛠️ Complete Code

Create `order_pipeline.py` (embedded directly from [`examples/order_pipeline.py`](https://github.com/TheTrueSCU/hexaflow/blob/main/examples/order_pipeline.py)):

```python
--8<-- "examples/order_pipeline.py"
```

---

## 🏃 Running the Tutorial

Run the script directly:

```bash
python order_pipeline.py
```

Console Output:

```text
Executing workflow 'order_fulfillment'...
  [Step 1] Validating cart items...
  [Step 2A] Authorizing payment for $1850.0...
  [Step 2B] Reserving stock for items: ['laptop', 'docking_station']...
  [Step 3] Issuing shipping label from US-EAST-1 (Payment: tx_auth_4412)...

Workflow Status: COMPLETED (Run ID: run_a194bc02)
  - validate_cart: COMPLETED (took 0.001s)
  - authorize_payment: COMPLETED (took 0.002s)
  - reserve_inventory: COMPLETED (took 0.002s)
  - create_shipment_label: COMPLETED (took 0.001s)
```

---

## 🔍 Key Architectural Takeaways

1. **Explicit Data Contracts**: Steps do not share global variables. Data flows cleanly via `ctx.inputs["step_name"]`.
2. **Deterministic Join Barriers**: The `create_shipment_label` step cannot execute until **both** `authorize_payment` and `reserve_inventory` have successfully written checkpoints.
3. **Resilience**: If the courier API in Step 3 fails, the cart validation, credit card authorization, and warehouse reservations remain safely persisted. Resuming the run only executes Step 3.
