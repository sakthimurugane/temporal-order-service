package com.example.orders.workflow

import com.example.orders.activities.DecompositionActivities
import com.example.orders.activities.DownstreamActivities
import com.example.orders.activities.EnrichmentActivities
import com.example.orders.activities.HoldActivities
import com.example.orders.activities.ReadSystemActivities
import com.example.orders.activities.ValidationActivities
import com.example.orders.model.CustomerProfile
import com.example.orders.model.EnrichedOrder
import com.example.orders.model.ModificationResult
import com.example.orders.model.OrderModification
import com.example.orders.model.OrderRequest
import com.example.orders.model.OrderSnapshot
import com.example.orders.model.OrderStatus
import com.example.orders.model.OrderStatus.CANCELLED
import com.example.orders.model.OrderStatus.COMPLETED
import com.example.orders.model.OrderStatus.ENRICHED
import com.example.orders.model.OrderStatus.FAILED
import com.example.orders.model.OrderStatus.ON_HOLD_AWAITING_PAYMENT
import com.example.orders.model.OrderStatus.PAYMENT_CONFIRMED
import com.example.orders.model.OrderStatus.RECEIVED
import com.example.orders.model.OrderStatus.REJECTED
import com.example.orders.model.OrderStatus.RELEASED
import com.example.orders.model.OrderStatus.SUBMITTED
import com.example.orders.model.OrderStatus.VALIDATED
import com.example.orders.model.PaymentEvent
import com.example.orders.model.PaymentEventType
import com.example.orders.model.PaymentMode
import com.example.orders.model.PaymentResult
import io.temporal.activity.ActivityOptions
import io.temporal.activity.LocalActivityOptions
import io.temporal.api.enums.v1.ParentClosePolicy
import io.temporal.common.RetryOptions
import io.temporal.failure.ActivityFailure
import io.temporal.failure.ApplicationFailure
import io.temporal.failure.CanceledFailure
import io.temporal.failure.TemporalFailure
import io.temporal.workflow.Async
import io.temporal.workflow.CancellationScope
import io.temporal.workflow.ChildWorkflowOptions
import io.temporal.workflow.Functions
import io.temporal.workflow.Promise
import io.temporal.workflow.Saga
import io.temporal.workflow.Workflow
import io.temporal.workflow.WorkflowLock
import java.time.Duration
import java.time.Instant

/**
 * One instance of this class == one order, for its whole life (minutes or days).
 *
 * DETERMINISM RULES - workflow code is *replayed* from history after a crash or worker restart,
 * and must make the same decisions every time:
 *  - no I/O, no Thread.sleep, no System.currentTimeMillis, no random UUIDs, no mutable statics
 *  - use Workflow.currentTimeMillis(), Workflow.sleep(), Workflow.randomUUID(), Workflow.getLogger()
 *  - all side effects go through activities; all waiting goes through Workflow.await / timers
 *  - iterate only over ordered collections (List, LinkedHashMap/Set)
 * Fields below are plain in-memory state: Temporal rebuilds them by replaying history.
 */
class OrderWorkflowImpl : OrderWorkflow {

    companion object {
        private val log = Workflow.getLogger(OrderWorkflowImpl::class.java)

        /** Durable timer: survives worker restarts; costs nothing while waiting. */
        val PAYMENT_TIMEOUT: Duration = Duration.ofMinutes(30)

        private val MODIFIABLE = setOf(RECEIVED, VALIDATED, ENRICHED, SUBMITTED, ON_HOLD_AWAITING_PAYMENT)
    }

    // ------------------------------------------------------------------------------------------
    // Activity stubs. Timeouts and retries are decided HERE (by the caller), not in the activity.
    //  - StartToClose:    max duration of ONE attempt (detects crashed workers)
    //  - ScheduleToClose: max total time including all retries
    //  - Heartbeat:       max silence between heartbeats for long-running activities
    // ------------------------------------------------------------------------------------------

    private val validation: ValidationActivities = Workflow.newLocalActivityStub(
        ValidationActivities::class.java,
        LocalActivityOptions.newBuilder()
            .setStartToCloseTimeout(Duration.ofSeconds(5))
            .setRetryOptions(RetryOptions.newBuilder().setMaximumAttempts(3).build())
            .build(),
    )

    /** Exponential backoff 1s, 2s, 4s ... capped at 1 min; unlimited attempts within ScheduleToClose. */
    private val backoff: RetryOptions = RetryOptions.newBuilder()
        .setInitialInterval(Duration.ofSeconds(1))
        .setBackoffCoefficient(2.0)
        .setMaximumInterval(Duration.ofMinutes(1))
        .build()

    private val enrichment: EnrichmentActivities = Workflow.newActivityStub(
        EnrichmentActivities::class.java,
        ActivityOptions.newBuilder()
            .setStartToCloseTimeout(Duration.ofSeconds(10))
            .setScheduleToCloseTimeout(Duration.ofMinutes(5))
            .setRetryOptions(backoff)
            .build(),
    )

    /** The read model is eventually consistent - keep trying for a long time rather than failing the order. */
    private val readSystem: ReadSystemActivities = Workflow.newActivityStub(
        ReadSystemActivities::class.java,
        ActivityOptions.newBuilder()
            .setStartToCloseTimeout(Duration.ofSeconds(10))
            .setScheduleToCloseTimeout(Duration.ofHours(1))
            .setRetryOptions(backoff)
            .build(),
    )

    private val decomposition: DecompositionActivities = Workflow.newActivityStub(
        DecompositionActivities::class.java,
        ActivityOptions.newBuilder()
            .setStartToCloseTimeout(Duration.ofSeconds(30))
            .setScheduleToCloseTimeout(Duration.ofMinutes(10))
            .setRetryOptions(backoff)
            .build(),
    )

    private val holds: HoldActivities = Workflow.newActivityStub(
        HoldActivities::class.java,
        ActivityOptions.newBuilder()
            .setStartToCloseTimeout(Duration.ofSeconds(10))
            .setScheduleToCloseTimeout(Duration.ofMinutes(10))
            .setRetryOptions(backoff)
            .build(),
    )

    private val downstream: DownstreamActivities = Workflow.newActivityStub(
        DownstreamActivities::class.java,
        ActivityOptions.newBuilder()
            .setStartToCloseTimeout(Duration.ofMinutes(2))
            .setHeartbeatTimeout(Duration.ofSeconds(10))
            .setScheduleToCloseTimeout(Duration.ofMinutes(30))
            .setRetryOptions(backoff)
            .build(),
    )

    // ------------------------------------------------------------------------------------------
    // Workflow state
    // ------------------------------------------------------------------------------------------

    private var request: OrderRequest? = null
    private var status: OrderStatus = RECEIVED
    private var customer: CustomerProfile? = null
    private var enriched: EnrichedOrder? = null
    private var decompositionId: String? = null
    private var holdId: String? = null
    private var version = 1

    private var authorizedPayment: PaymentEvent? = null
    private var declinedPayment: PaymentEvent? = null
    private var cancelRequested = false
    private var cancelReason: String? = null

    private val seenPaymentIds = LinkedHashSet<String>()
    private val paymentIds = mutableListOf<String>()
    private val appliedModifications = LinkedHashMap<String, ModificationResult>()
    private val timeline = mutableListOf<String>()

    /** Serialises the main flow and update handlers, which otherwise interleave at every blocking call. */
    private val lock: WorkflowLock = Workflow.newWorkflowLock()

    /** Collects "undo" steps as we go; compensate() runs them in reverse order. */
    private val saga = Saga(Saga.Options.Builder().setParallelCompensation(false).build())

    // ------------------------------------------------------------------------------------------
    // Main flow
    // ------------------------------------------------------------------------------------------

    override fun processOrder(request: OrderRequest): OrderSnapshot {
        this.request = request
        transition(RECEIVED, "received via ${request.channel}")

        // 1. Validate (local activity). A malformed order is a business outcome, not a crash.
        try {
            validation.validate(request)
        } catch (e: ActivityFailure) {
            transition(REJECTED, e.rootMessage())
            readSystem.upsertOrderView(snapshot())
            return finish()
        }
        transition(VALIDATED, "order is well formed")

        try {
            // 2-4. Enrich -> read system -> decomposition -> hold, without a modification sneaking in between.
            withLock {
                enrich(request)
                readSystem.upsertOrderView(snapshot())
                submitAndHold(request)
            }

            // 5. Payment: either wait for the payments team's event, or orchestrate tenders ourselves.
            val outcome = when {
                cancelRequested -> failed("cancelled: $cancelReason")
                request.payment.mode == PaymentMode.EXTERNAL_EVENT -> awaitExternalPayment()
                else -> orchestratePayment()
            }
            if (!outcome.success) return cancelOrder(outcome.detail)

            // 6. Release the hold.
            withLock {
                transition(PAYMENT_CONFIRMED, outcome.detail)
                holds.releaseHold(request.orderId, holdId!!)
                transition(RELEASED, "hold $holdId released")
            }

            // 7. Downstream communication (heartbeating activity).
            downstream.publishOrderEvents(request.orderId, downstreamEvents())
            transition(COMPLETED, "downstream notified")
            readSystem.upsertOrderView(snapshot())
            return finish()
        } catch (e: TemporalFailure) {
            if (CancellationScope.current().isCancelRequested) {
                // Someone called WorkflowStub.cancel(). The current scope is cancelled, so any
                // activity scheduled in it would be cancelled immediately - compensate in a
                // DETACHED scope, which is not affected by the parent's cancellation.
                Workflow.newDetachedCancellationScope(
                    Runnable {
                        compensate()
                        markCancelled("cancelled via Temporal API")
                    },
                ).run()
                throw if (e is CanceledFailure) e else CanceledFailure("order ${request.orderId} cancelled")
            }
            // An activity ran out of retries or failed non-retryably: undo what we did and fail.
            compensate()
            transition(FAILED, e.rootMessage())
            readSystem.upsertOrderView(snapshot())
            // Throwing an ApplicationFailure fails the WORKFLOW. Throwing any other exception
            // would instead fail the workflow TASK, which Temporal retries forever (treated as a
            // bug you can fix and redeploy) - a very important distinction.
            throw ApplicationFailure.newNonRetryableFailureWithCause(
                "order ${request.orderId} failed: ${e.rootMessage()}", "OrderFailed", e,
            )
        }
    }

    private fun enrich(request: OrderRequest) {
        // Fan-out: both start immediately and run in parallel; get() waits deterministically.
        val customerPromise: Promise<CustomerProfile> = Async.function { enrichment.fetchCustomer(request.customerId) }
        val reservationPromise: Promise<String> = Async.function { enrichment.reserveInventory(request.orderId, request.lines) }

        val reservationId = reservationPromise.get()
        saga.addCompensation(Functions.Proc { enrichment.releaseInventory(reservationId) })

        val profile = customerPromise.get()
        customer = profile
        val priced = enrichment.priceLines(request.lines, profile.tier)
        val total = priced.sumOf { it.lineTotal }

        // VERSIONING: the fraud screen was added after orders were already in flight. Running
        // workflows replay with DEFAULT_VERSION (no fraud screen, matching their history);
        // new executions record version 1 in history and run it. Without this, replaying an
        // old history would hit a non-determinism error.
        val fraudVersion = Workflow.getVersion("add-fraud-screen", Workflow.DEFAULT_VERSION, 1)
        if (fraudVersion == 1) {
            enrichment.fraudScreen(request.orderId, profile.customerId, total)
        }

        enriched = EnrichedOrder(request.orderId, version, profile, priced, total, reservationId, profile.region)
        transition(ENRICHED, "customer tier ${profile.tier}, total $total")
    }

    private fun submitAndHold(request: OrderRequest) {
        val dcpId = decomposition.submitForDecomposition(enriched!!)
        decompositionId = dcpId
        saga.addCompensation(Functions.Proc { decomposition.cancelDecomposition(dcpId) })
        transition(SUBMITTED, "sent to decomposition as $dcpId")

        val hId = holds.placeHold(request.orderId, "AWAITING_PAYMENT")
        holdId = hId
        saga.addCompensation(Functions.Proc { holds.releaseHold(request.orderId, hId) })
        transition(ON_HOLD_AWAITING_PAYMENT, "hold $hId placed")
        readSystem.upsertOrderView(snapshot())
    }

    // ------------------------------------------------------------------------------------------
    // Payment
    // ------------------------------------------------------------------------------------------

    private data class PaymentOutcome(val success: Boolean, val detail: String)

    private fun ok(detail: String) = PaymentOutcome(true, detail)

    private fun failed(detail: String) = PaymentOutcome(false, detail)

    /**
     * Blocks on a condition with a durable timeout. The condition is re-evaluated every time state
     * changes (e.g. when a signal arrives). If the signal arrived earlier, it is already in
     * state and await returns immediately - no race between "event arrives" and "we start waiting".
     */
    private fun awaitExternalPayment(): PaymentOutcome {
        val unblocked = Workflow.await(PAYMENT_TIMEOUT) {
            authorizedPayment != null || declinedPayment != null || cancelRequested
        }
        if (!unblocked) return failed("no payment received within $PAYMENT_TIMEOUT")
        if (cancelRequested) return failed("cancelled: $cancelReason")
        declinedPayment?.let { return failed("payment declined: ${it.reason}") }

        val payment = authorizedPayment!!
        val total = enriched!!.total
        if (payment.amount < total) return failed("authorized ${payment.amount} is less than order total $total")
        return ok("payment ${payment.paymentId} authorized by payments team")
    }

    /**
     * Split-tender payment as a CHILD WORKFLOW: own id, own history, own task queue, can be
     * inspected / retried / owned separately. Started inside a cancellation scope so that a
     * business cancel of the order can cancel the in-flight payment orchestration.
     */
    private fun orchestratePayment(): PaymentOutcome {
        val req = request!!
        val tenders = req.payment.tenders
        val tenderTotal = tenders.sumOf { it.amount }
        if (tenderTotal.compareTo(enriched!!.total) != 0) {
            return failed("tenders sum to $tenderTotal but order total is ${enriched!!.total}")
        }

        val child = Workflow.newChildWorkflowStub(
            PaymentOrchestrationWorkflow::class.java,
            ChildWorkflowOptions.newBuilder()
                .setWorkflowId(WorkflowIds.payment(req.orderId))
                .setTaskQueue(TaskQueues.PAYMENTS)
                // If the order workflow closes, ask the payment workflow to cancel (and compensate).
                .setParentClosePolicy(ParentClosePolicy.PARENT_CLOSE_POLICY_REQUEST_CANCEL)
                .setWorkflowRunTimeout(Duration.ofHours(1))
                .build(),
        )

        lateinit var result: Promise<PaymentResult>
        val scope = Workflow.newCancellationScope(
            Runnable { result = Async.function { child.orchestrate(req.orderId, tenders) } },
        )
        scope.run()

        Workflow.await { result.isCompleted || cancelRequested }
        if (!result.isCompleted) {
            scope.cancel("order cancelled: $cancelReason") // child gets a cancellation request and compensates
        }

        return try {
            val r = result.get()
            if (r.success) {
                paymentIds += r.captureIds
                ok("captured ${r.captureIds}")
            } else {
                failed(r.failureReason ?: "payment orchestration failed")
            }
        } catch (e: TemporalFailure) {
            if (CancellationScope.current().isCancelRequested) throw e // the whole workflow is being cancelled
            failed(if (cancelRequested) "cancelled: $cancelReason" else "payment orchestration failed: ${e.rootMessage()}")
        }
    }

    // ------------------------------------------------------------------------------------------
    // Signal handlers: mutate state only; the main flow reacts via Workflow.await conditions.
    // ------------------------------------------------------------------------------------------

    override fun paymentEvent(event: PaymentEvent) {
        // Temporal delivers each signal exactly once, but the payments team's event bus is
        // at-least-once, so the same business event can be signalled twice -> de-duplicate.
        if (!seenPaymentIds.add(event.paymentId)) {
            log.info("duplicate payment event {} ignored", event.paymentId)
            return
        }
        note("payment event ${event.type} ${event.paymentId} amount ${event.amount}")
        when (event.type) {
            PaymentEventType.AUTHORIZED -> {
                authorizedPayment = event
                paymentIds += event.paymentId
            }
            PaymentEventType.DECLINED -> declinedPayment = event
        }
    }

    override fun cancel(reason: String) {
        if (status !in MODIFIABLE) {
            note("cancel ignored in status $status: $reason")
            return
        }
        cancelRequested = true
        cancelReason = reason
        note("cancel requested: $reason")
    }

    // ------------------------------------------------------------------------------------------
    // Update: order modification
    // ------------------------------------------------------------------------------------------

    /** Runs before the update is accepted. Must not mutate state or call activities. Throwing = reject. */
    override fun validateModifyOrder(modification: OrderModification) {
        require(request != null) { "order has not started yet" }
        require(modification.lines.isNotEmpty()) { "a modification must contain at least one line" }
        require(modification.lines.all { it.quantity > 0 }) { "quantities must be positive" }
        check(status in MODIFIABLE && authorizedPayment == null && !cancelRequested) {
            "order in status $status can no longer be modified"
        }
    }

    /**
     * Update handlers can block and call activities, just like the main method. They run
     * concurrently with it (cooperatively - only one workflow thread runs at a time), hence the lock.
     */
    override fun modifyOrder(modification: OrderModification): ModificationResult {
        appliedModifications[modification.modificationId]?.let { return it } // idempotent retry

        // An order can be modified as soon as it exists downstream.
        Workflow.await { decompositionId != null || status.isTerminal }

        return withLock {
            // Re-check: state may have changed while we waited for the lock.
            if (status !in MODIFIABLE || authorizedPayment != null || cancelRequested) {
                // ApplicationFailure in an update handler fails the UPDATE, not the workflow.
                throw ApplicationFailure.newFailure("order in status $status can no longer be modified", "ModificationNotAllowed")
            }
            val current = enriched!!
            enrichment.adjustReservation(current.reservationId, modification.lines)
            val priced = enrichment.priceLines(modification.lines, customer!!.tier)
            version += 1
            val updated = current.copy(version = version, lines = priced, total = priced.sumOf { it.lineTotal })
            enriched = updated
            decomposition.amendDecomposition(decompositionId!!, updated)
            note("modification ${modification.modificationId} applied -> v$version, total ${updated.total}")
            readSystem.upsertOrderView(snapshot())

            ModificationResult(updated.orderId, version, updated.total)
                .also { appliedModifications[modification.modificationId] = it }
        }
    }

    // ------------------------------------------------------------------------------------------
    // Query
    // ------------------------------------------------------------------------------------------

    override fun getSnapshot(): OrderSnapshot = snapshot()

    // ------------------------------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------------------------------

    private inline fun <T> withLock(block: () -> T): T {
        lock.lock()
        try {
            return block()
        } finally {
            lock.unlock()
        }
    }

    private fun cancelOrder(reason: String): OrderSnapshot {
        compensate()
        markCancelled(reason)
        return finish()
    }

    private fun markCancelled(reason: String) {
        cancelReason = reason
        transition(CANCELLED, reason)
        readSystem.upsertOrderView(snapshot())
    }

    private fun compensate() {
        try {
            saga.compensate()
        } catch (e: Saga.CompensationException) {
            log.error("compensation incomplete for {}", request?.orderId, e)
            note("compensation incomplete: ${e.rootMessage()}")
        }
    }

    /** Never complete while an update handler is still running - its caller would get an error. */
    private fun finish(): OrderSnapshot {
        Workflow.await { Workflow.isEveryHandlerFinished() }
        return snapshot()
    }

    private fun transition(next: OrderStatus, detail: String) {
        status = next
        note("$next - $detail")
        Workflow.upsertTypedSearchAttributes(OrderSearchAttributes.ORDER_STATUS.valueSet(next.name))
    }

    private fun note(text: String) {
        timeline += "${Instant.ofEpochMilli(Workflow.currentTimeMillis())} $text"
    }

    private fun downstreamEvents(): List<String> = buildList {
        val order = enriched!!
        add("OrderConfirmed:${order.orderId}:v${order.version}")
        order.lines.forEach { add("FulfilmentRequested:${it.sku}x${it.quantity}") }
        add("CustomerNotified:${order.customer.email}")
    }

    private fun snapshot() = OrderSnapshot(
        orderId = request?.orderId ?: Workflow.getInfo().workflowId,
        status = status,
        version = version,
        total = enriched?.total,
        reservationId = enriched?.reservationId,
        decompositionId = decompositionId,
        holdId = holdId,
        paymentIds = paymentIds.toList(),
        cancelReason = cancelReason,
        timeline = timeline.toList(),
    )
}
