# Temporal Order Service (Kotlin + Gradle KTS)

A Spring Boot service that **creates and modifies orders**. Each order runs as one Temporal workflow that:

1. validates and enriches the order (customer, pricing, inventory),
2. sends it to the **read system** (CQRS read model) and to the **decomposition system** (which drives further downstream steps),
3. places a **hold** and **waits for a payment event from the payments team**, or **orchestrates split-tender payments** itself,
4. **releases the hold**, publishes downstream events, and finishes,

and accepts **modifications** and **cancellations** at any point until payment.

The code doubles as a tour of Temporal: every file explains which feature it uses and why. The rest of this README is the guide.

---

## 1. Temporal in five minutes

| Concept | What it is | In this project |
|---|---|---|
| **Temporal Server** | Stores each workflow's *event history* and hands out tasks. It never runs your code. | `temporal server start-dev` locally, or Temporal Cloud |
| **Workflow** | Durable, deterministic code. If a worker crashes, another worker *replays* the history and continues exactly where it stopped. It can wait for days at no cost. | `OrderWorkflowImpl`, `PaymentOrchestrationWorkflowImpl` |
| **Activity** | Ordinary code with side effects (HTTP, DB, Kafka). Temporal retries it based on the workflow's policy. | `SimulatedActivities.kt` |
| **Worker** | Your process. It polls a task queue and runs workflows and activities. | `Workers.kt`, `TemporalConfig.kt` |
| **Task queue** | Routes work to a set of workers. | `orders-tq`, `payments-tq` |
| **Client** | Starts workflows and sends signals, updates and queries. | `OrderController`, `PaymentEventListener` |

The rule everything else follows from: **workflow code must be deterministic**, because it is re-executed on replay. All I/O goes in activities. Time, randomness and logging use the `Workflow.*` APIs.

```mermaid
sequenceDiagram
    participant C as Client (REST)
    participant T as Temporal Server
    participant W as Worker (this service)
    participant P as Payments team
    C->>T: start workflow order-{id}
    T->>W: workflow task
    W->>T: schedule activities (enrich, read system, decomposition, hold)
    T->>W: activity tasks (retried on failure)
    Note over W,T: workflow blocks on Workflow.await(30 min)
    P->>T: signal paymentEvent (via PaymentEventListener)
    T->>W: workflow task (replay + new signal)
    W->>T: releaseHold, publishOrderEvents
    W->>T: complete -> OrderSnapshot
```

---

## 2. The order lifecycle

```mermaid
stateDiagram-v2
    [*] --> RECEIVED
    RECEIVED --> REJECTED: validation failed
    RECEIVED --> VALIDATED
    VALIDATED --> ENRICHED: customer + pricing + inventory (parallel)
    ENRICHED --> SUBMITTED: read system + decomposition
    SUBMITTED --> ON_HOLD_AWAITING_PAYMENT: hold placed
    ON_HOLD_AWAITING_PAYMENT --> ON_HOLD_AWAITING_PAYMENT: modifyOrder (Update)
    ON_HOLD_AWAITING_PAYMENT --> PAYMENT_CONFIRMED: payment signal / child workflow ok
    ON_HOLD_AWAITING_PAYMENT --> CANCELLED: timeout / declined / cancel signal (saga compensation)
    PAYMENT_CONFIRMED --> RELEASED: hold released
    RELEASED --> COMPLETED: downstream events published
    SUBMITTED --> FAILED: activity retries exhausted (saga compensation)
```

---

## 3. Feature map: where each Temporal capability lives

| Capability | Where | Why it matters for orders |
|---|---|---|
| **Workflow ID = business key** | `WorkflowIds.order()`, `OrderController.create` | One workflow per order. The ID reuse policy `REJECT_DUPLICATE` makes order creation idempotent, and any service can reach the order knowing only `orderId`. |
| **Activities + RetryOptions** | Stubs at the top of `OrderWorkflowImpl` | Exponential backoff, `StartToClose` (per attempt) vs `ScheduleToClose` (total). The read system retries for up to an hour; enrichment gives up after 5 minutes. |
| **Non-retryable failures** | `ValidationActivitiesImpl`, `fraudScreen` | `ApplicationFailure.newNonRetryableFailure`: retrying a malformed order is pointless. |
| **`setDoNotRetry(type)`** | `PaymentOrchestrationWorkflowImpl.authorize` | The other way to stop retries: the caller decides that `PaymentDeclined` is final. |
| **Local activity** | `validation` stub | Fast, pure check, no task-queue round trip. |
| **Parallel activities** | `enrich()`: `Async.function` + `Promise.get()` | Customer lookup and inventory reservation run at the same time. |
| **Signals** | `paymentEvent`, `cancel` | Async events from other teams. Stored in history and applied in order. De-duplicated by `paymentId`, because event buses deliver at least once. |
| **Durable timer / await with timeout** | `awaitExternalPayment()` | `Workflow.await(30 min) { paid ∨ declined ∨ cancelled }`. Survives restarts, costs nothing while waiting, and has no race if the signal arrives early. |
| **Updates + validator** | `modifyOrder` / `validateModifyOrder` | Synchronous request/response into a running workflow. A rejected update leaves no history. An `ApplicationFailure` in the handler fails only the update. Idempotent via `modificationId`. |
| **Queries** | `getSnapshot`, `getStage` | Read live state without writing history. |
| **`WorkflowLock`** | `withLock {}` | The main flow and update handlers interleave at every blocking call. The lock keeps a modification from landing between "submit to decomposition" and "place hold". |
| **`isEveryHandlerFinished`** | `finish()` | Never complete while an update is still running. |
| **Saga / compensation** | `saga.addCompensation(...)`, `compensate()` | Undo steps run in reverse: release hold, cancel decomposition, release inventory. |
| **Child workflow** | `orchestratePayment()` | Split-tender payment has its own ID, history and task queue, and could be owned by another team. `ParentClosePolicy.REQUEST_CANCEL`. |
| **Cancellation scopes** | `newCancellationScope`, `newDetachedCancellationScope` | A business cancel stops the in-flight payment child. Compensation runs in a detached scope so it still works while the workflow itself is being cancelled. |
| **Signal vs Temporal cancel** | `/cancel` vs `/abort` | Graceful business cancel (signal) vs `WorkflowStub.cancel()`, which raises `CanceledFailure` inside the workflow. |
| **Heartbeats** | `DownstreamActivitiesImpl` | Long-running activity reports progress. A retry resumes from the last heartbeat. Heartbeats are also how an activity learns it was cancelled. |
| **Idempotency keys** | `idempotencyKey()` in activities | `workflowId/activityId` is stable across retries. Send it to downstream APIs. |
| **Versioning** | `Workflow.getVersion("add-fraud-screen", …)` | Changing workflow code while orders are in flight without breaking replay. |
| **Replay testing** | `history replays deterministically…` test | Catches non-deterministic changes in CI before they reach production. |
| **Custom search attributes** | `OrderSearchAttributes`, `transition()`, `GET /orders?status=` | "Show me every order stuck awaiting payment" from the UI, CLI or API. |
| **Task-queue routing + rate limiting** | `TemporalConfig` | Payments get their own worker pool and a server-side rate limit to protect the gateway. |
| **Custom DataConverter** | `TemporalDataConverter` | Kotlin data-class support. Add a `PayloadCodec` here for encryption. |
| **Time-skipping tests** | `OrderWorkflowTest` | The 30-minute timeout test finishes in milliseconds. |

### Workflow-task failure vs workflow failure

This is the most important failure-handling idea in Temporal:

- Throw an **`ApplicationFailure`** from workflow code and the **workflow fails** (a business outcome).
- Throw **any other exception** (an NPE, say) and the **workflow task** fails. Temporal retries the task indefinitely and the workflow stays *running*, so you can fix the bug, redeploy, and it carries on. No order is lost because of a code defect.

---

## 4. Running it

Prerequisites: JDK 21 and the [Temporal CLI](https://docs.temporal.io/cli).

```bash
# 1. Local Temporal server + UI (http://localhost:8233), with our search attribute registered
temporal server start-dev --search-attribute OrderStatus=Keyword

# 2. Tests (in-memory server, no step 1 needed)
./gradlew test

# 3. Service
./gradlew bootRun
```

Against an existing namespace, register the search attribute once:

```bash
temporal operator search-attribute create --name OrderStatus --type Keyword
```

### Try the flows

```bash
# Create an order (payment from the payments team)
curl -XPOST localhost:8080/orders -H 'Content-Type: application/json' -d '{
  "orderId":"1001","customerId":"C-100","channel":"WEB",
  "lines":[{"sku":"SKU-1","quantity":2},{"sku":"SKU-2","quantity":1}],
  "payment":{"mode":"EXTERNAL_EVENT"}}'

# Live state (Query)
curl localhost:8080/orders/1001

# Modify while on hold (Update) -> returns version 2
curl -XPUT localhost:8080/orders/1001 -H 'Content-Type: application/json' \
  -d '{"modificationId":"m-1","lines":[{"sku":"SKU-1","quantity":4}]}'

# Orders waiting for payment (search attribute)
curl 'localhost:8080/orders?status=ON_HOLD_AWAITING_PAYMENT'

# Payments team says "authorized" (Signal) -> hold released, order completes
curl -XPOST localhost:8080/payment-events -H 'Content-Type: application/json' \
  -d '{"orderId":"1001","paymentId":"pay-1","type":"AUTHORIZED","amount":100.00}'

# Split tender, orchestrated by us (child workflow); use reference "DECLINE-x" to see the saga
curl -XPOST localhost:8080/orders -H 'Content-Type: application/json' -d '{
  "orderId":"1002","customerId":"GOLD-7",
  "lines":[{"sku":"SKU-2","quantity":2}],
  "payment":{"mode":"ORCHESTRATED","tenders":[
     {"type":"GIFT_CARD","amount":30.00,"reference":"gc-1"},
     {"type":"CARD","amount":42.00,"reference":"card-1"}]}}'

# Cancel gracefully (Signal) / abort (Temporal cancellation)
curl -XPOST 'localhost:8080/orders/1003/cancel?reason=changed+mind'
curl -XPOST localhost:8080/orders/1003/abort
```

Open the Temporal UI at http://localhost:8233 and look at each workflow's **event history**: every activity, retry, timer, signal and update shows up there. Reading those histories is the fastest way to understand Temporal.

Try these experiments:

- **Kill the service while an order is on hold**, start it again, then send the payment event. The order carries on with nothing lost.
- **Call `backends.injectReadSystemFailures(5)`** and watch the retries with backoff in the history.
- **Remove the `getVersion` guard** and run the replay test to see a non-determinism error.

---

## 5. Project layout

```
build.gradle.kts / settings.gradle.kts / gradlew
src/main/kotlin/com/example/orders/
  model/Models.kt                       data classes crossing Temporal boundaries
  activities/Activities.kt              activity interfaces (one per downstream system)
  activities/SimulatedActivities.kt     implementations: replace with real clients
  activities/InMemoryBackends.kt        fake downstream systems + failure injection
  workflow/OrderWorkflow.kt             contract: workflow, signal, update, query
  workflow/OrderWorkflowImpl.kt         the order lifecycle  <- start reading here
  workflow/PaymentOrchestrationWorkflow.kt  split-tender saga (child workflow)
  workflow/Temporal.kt                  task queues, IDs, search attributes
  worker/Workers.kt                     worker registration + DataConverter
  config/TemporalConfig.kt              Spring wiring: service stubs, client, workers
  api/OrderController.kt                REST: create / modify / query / cancel / list
  payments/PaymentEventListener.kt      payments-team events -> signals
src/test/kotlin/.../OrderWorkflowTest.kt  11 scenario tests + replay test
```

---

## 6. Kotlin notes

- The project uses the **Temporal Java SDK** directly. It is the production-grade JVM SDK and works natively from Kotlin.
- Kotlin data classes need `jackson-module-kotlin` in the **DataConverter** (`TemporalDataConverter`). Client, workers, tests and the replayer must all use it.
- SAM lambdas are wrapped explicitly where Java overloads are ambiguous from Kotlin: `Functions.Proc { … }` for saga compensations, and `Runnable { … }` for cancellation scopes. `WorkflowStub.fromTyped(stub).start(args)` replaces `WorkflowClient.start(stub::method, …)` for the same reason.
- Workflow classes don't need to be `open`. Temporal uses interfaces and dynamic proxies.
- Optional: `io.temporal:temporal-kotlin` adds small Kotlin DSL helpers for the option builders.

---

## 7. Going to production

- **Replace the simulated activities** with real clients. Keep them idempotent and pass `idempotencyKey()` downstream.
- **Payment events:** run `PaymentEventListener.onPaymentEvent` from a Kafka consumer and commit offsets only on success. Send events for unknown orders to a DLQ or retry topic. For a cross-team contract, consider **Temporal Nexus**, which lets the payments team expose a durable operation instead of raw events.
- **Split deployments:** run API pods with `ORDERS_WORKER_ENABLED=false`, and separate order and payment worker deployments.
- **Versioning:** use `Workflow.getVersion` for small patches, or Worker Versioning (build IDs / deployments) for larger changes. Run the replay test against exported production histories in CI.
- **Long-lived entities:** this workflow is bounded (one order, at most days). For an unbounded entity workflow, such as a customer account receiving events for years, use **Continue-As-New** to keep history small (`Workflow.continueAsNew(state)` when `Workflow.getInfo().isContinueAsNewSuggested`).
- **Recurring jobs:** use **Schedules** (for example a nightly reconciliation workflow) instead of cron.
- **Security:** mTLS or an API key in `WorkflowServiceStubsOptions`, plus a `PayloadCodec` to encrypt payloads, since history holds order data.
- **Observability:** add a Micrometer/Prometheus `MetricsScope` to `WorkflowServiceStubsOptions` and OpenTelemetry interceptors. Alert on schedule-to-start latency (too few workers) and workflow-task failures.
- **Serve high-volume reads from the read system**, not from Queries.

---

> **Build status:** this project was written in an environment without access to Maven Central, so it has **not been compiled or run yet**. Run `./gradlew test` first. If a Temporal SDK signature differs in the version you resolve, the compiler will point to the exact line. `temporalVersion` in `build.gradle.kts` is pinned to 1.29.0; bump it to the latest release.
