# Workflow acceptance reference

This is an original, runnable StackEndBox engineering reference using synthetic requests and Python's standard library. It models one reviewed request becoming one saved destination record, followed by a separate notification. It makes no network calls and includes no LLM, real connector, customer data or provider credentials.

## Context and implementation

Read the [technical walkthrough](https://dev.to/stackendbox/workflow-automation-testing-after-a-lost-response-585a) for the lost-response and notification-recovery example. The [published reference ZIP](https://www.stackendbox.com/services/workflow-automation-acceptance.zip) contains the same two Python files and the original documentation.

For an [AI automation implementation enquiry](https://www.stackendbox.com/services/ai-automation-services#service-enquiry), share the current tools, one intended business result and an important exception. Use the reference to discuss what your first workflow must demonstrate before a wider rollout. Keep the initial description non-confidential.

Use Python 3.9 or later. Run the checks from this folder:

```sh
python -m unittest -v test_workflow_acceptance.py
```

Run a fresh demonstration:

```sh
python workflow_acceptance.py --demo --directory demo-output
```

The demonstration creates `workflow.sqlite`, `destination.sqlite` and `evidence.json` in the new directory. It refuses an existing directory so an earlier run is preserved. Choose another new directory for a later run. The unit tests use temporary directories beside these files and remove those directories when finished.

## What the model does

`Workflow(workflow_db, SyntheticSystems(destination_db))` owns a durable workflow journal. The second SQLite database explicitly stands in for external CRM and notification services. Its primary keys and lookup behavior are part of this synthetic adapter contract.

- `receive(request_id, delivery_id, category, summary, revision=1)` validates a request and records `review_required`. A stable business request ID identifies the intended operation. Delivery IDs identify individual input deliveries. Reusing either identity with conflicting content is rejected.
- `approve(request_id, revision, queue, owner)` records an explicit local approval of the current input and destination mapping. `owner` is a synthetic assignee alias. This method implements no authenticated reviewer identity or role-based access control.
- `revise(request_id, category, summary)` increments the revision and clears its approval before a destination write. The changed request must be reviewed again. Post-save edits and cancellation are outside this model.
- `write(request_id)` persists `write_pending` before calling the synthetic destination. A successful result becomes `record_saved` with a destination receipt.
- `reconcile(request_id)` looks up a pending or uncertain result by its stable business request ID. A matching revision, payload and mapping can become `record_saved`. An absent record returns to `approved`. A conflicting record fails closed.
- `notify(request_id)` checks the saved destination and processes notification independently. Notification recovery does not call the CRM save method.

The known `before_write` fault happens before this synthetic adapter writes anything, so a direct retry can remain approved. The `lost_response` fault commits the destination record before discarding its response. It leaves `reconcile_required`, which rejects a blind write retry. An unexpected worker error leaves the durable pending journal for explicit reconciliation.

Use `write(request_id, fault="before_write")`, `write(request_id, fault="lost_response")` and `notify(request_id, fail=True)` to exercise these local faults. A real timeout or error does not automatically prove a destination write failed. The real provider's lookup and operation-identity contract must be established separately.

## Inspect the evidence

The demo's `trace` contains observed state snapshots and destination counts. Its `checks` compare the actual before-write, lost-response, reconciliation, notification-recovery and revised-mapping outcomes. The unit tests additionally reject invalid input, conflicting replays, stale or modified approvals and mismatched destination records. One test starts a fresh Python subprocess against the saved databases to verify recovery across a process boundary.

The `events` table records local state transitions. The `deliveries` table is separate from business requests. Use those records alongside the destination data rather than treating a successful workflow invocation as proof of a completed business outcome.

## Limits

This is a sequential local SQLite acceptance model, not a production workflow engine or a general promise of no duplicate side effects. Its synthetic destination uses a unique business request ID and exact-result lookup. Real APIs, connectors, CRMs and notification providers may not offer those properties. Two different business request IDs can create separate records even if they concern the same person. Contact matching is not implemented.

The reference does not implement authentication, authorization, real human approval, retries against real providers, distributed worker coordination, expiring leases, provider rate limits, a scheduler, email delivery, account or schema migration, a production retention policy or monitoring. SQLite files are not encrypted by this reference. Do not supply private records or credentials.

These checks demonstrate only the included synthetic model and fault cases. They do not establish a customer deployment, production reliability, delivery to a human recipient, cost savings or commercial results.
