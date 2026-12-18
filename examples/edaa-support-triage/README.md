# EDAA Support-Triage Reference Example on Chaski

This runnable example demonstrates a complete **Event-Driven Agentic Architecture (EDAA)** support-triage pipeline running on top of a single Chaski binary:

1. **Schema-Enforced Stream + Self-Correction Reflection Loop**: a malformed agent classification is rejected (`422`) and automatically routed to `cases.repair` as `chaski.schema.repair_requested` with the exact validation error and expected schema, then retried cleanly.
2. **Two-Phase Budget Reservation & Settlement**: atomic USD/token reservation prevents a parallel fan-out burst from overrunning the tenant's budget (`402 Payment Required`), then settles with measured local echo usage and verifies gateway pricing.
3. **Event-Sourced Saga with Reverse Compensation**: runs `lookup_invoice → issue_refund → send_reply`, simulates a permanent reply failure, and executes LIFO reverse compensation (`reverse_refund`) persisted on `_sys.sagas`.
4. **Baseline vs Candidate Eval Drift Gate**: compares golden `cases.baseline` against a regressed `cases.candidate` and verifies that Chaski catches the field-level drift (`gate_passed: false`).

## Run Locally

```bash
# Terminal 1: start the single-binary Chaski broker
CHASKI_DATA_DIR="$(mktemp -d)" cargo run --locked -p chaski-server

# Terminal 2: run the zero-dependency Python reference workflow
python3 examples/edaa-support-triage/run_triage_demo.py
```

Open `http://127.0.0.1:8080/ui` to inspect the live streams, Sagas, Reflection policies, Eval history, and Budgets in the embedded Web Console.
