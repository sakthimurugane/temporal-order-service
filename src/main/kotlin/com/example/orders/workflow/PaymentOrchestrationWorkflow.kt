package com.example.orders.workflow

import com.example.orders.activities.PaymentActivities
import com.example.orders.model.PaymentResult
import com.example.orders.model.Tender
import io.temporal.activity.ActivityOptions
import io.temporal.common.RetryOptions
import io.temporal.failure.ActivityFailure
import io.temporal.failure.CanceledFailure
import io.temporal.failure.TemporalFailure
import io.temporal.workflow.Async
import io.temporal.workflow.CancellationScope
import io.temporal.workflow.Functions
import io.temporal.workflow.QueryMethod
import io.temporal.workflow.Saga
import io.temporal.workflow.Workflow
import io.temporal.workflow.WorkflowInterface
import io.temporal.workflow.WorkflowMethod
import java.time.Duration

/**
 * Orchestrates a split-tender payment (e.g. loyalty points + gift card + card):
 *   authorise every tender in priority order -> if any is declined, void the ones already
 *   authorised (SAGA) -> otherwise capture all of them in parallel.
 * Runs as a child workflow of the order, on the payments task queue.
 */
@WorkflowInterface
interface PaymentOrchestrationWorkflow {
    @WorkflowMethod
    fun orchestrate(orderId: String, tenders: List<Tender>): PaymentResult

    @QueryMethod
    fun getStage(): String
}

class PaymentOrchestrationWorkflowImpl : PaymentOrchestrationWorkflow {

    /** Authorisation: a few quick attempts; a decline is final (doNotRetry by failure type). */
    private val authorize: PaymentActivities = Workflow.newActivityStub(
        PaymentActivities::class.java,
        ActivityOptions.newBuilder()
            .setStartToCloseTimeout(Duration.ofSeconds(15))
            .setRetryOptions(
                RetryOptions.newBuilder()
                    .setInitialInterval(Duration.ofSeconds(1))
                    .setMaximumAttempts(3)
                    .setDoNotRetry("PaymentDeclined")
                    .build(),
            )
            .build(),
    )

    /**
     * Capture and void: once authorised, money MUST eventually be captured or released, so
     * retry for a long time. (Same interface, different options -> different stub.)
     */
    private val settle: PaymentActivities = Workflow.newActivityStub(
        PaymentActivities::class.java,
        ActivityOptions.newBuilder()
            .setStartToCloseTimeout(Duration.ofSeconds(30))
            .setScheduleToCloseTimeout(Duration.ofHours(1))
            .setRetryOptions(
                RetryOptions.newBuilder()
                    .setInitialInterval(Duration.ofSeconds(2))
                    .setMaximumInterval(Duration.ofMinutes(2))
                    .build(),
            )
            .build(),
    )

    private var stage = "STARTED"

    override fun getStage(): String = stage

    override fun orchestrate(orderId: String, tenders: List<Tender>): PaymentResult {
        val saga = Saga(Saga.Options.Builder().setParallelCompensation(true).build())
        val authorizations = mutableListOf<String>()

        try {
            for (tender in tenders.sortedBy { it.type.priority }) {
                stage = "AUTHORIZING_${tender.type}"
                val authId = authorize.authorizeTender(orderId, tender)
                authorizations += authId
                saga.addCompensation(Functions.Proc { settle.voidAuthorization(authId) })
            }
        } catch (e: TemporalFailure) {
            val cancelled = CancellationScope.current().isCancelRequested
            stage = "COMPENSATING"
            // Detached so it still runs when this workflow is being cancelled by the parent.
            Workflow.newDetachedCancellationScope(Runnable { saga.compensate() }).run()
            if (cancelled) {
                stage = "CANCELLED"
                throw if (e is CanceledFailure) e else CanceledFailure("payment orchestration for $orderId cancelled")
            }
            if (e !is ActivityFailure) throw e
            stage = "DECLINED"
            return PaymentResult(success = false, authorizationIds = authorizations, failureReason = e.rootMessage())
        }

        // Parallel capture: start them all, then wait for all.
        stage = "CAPTURING"
        val captures = authorizations.map { authId -> Async.function { settle.captureAuthorization(authId) } }
        val captureIds = captures.map { it.get() }

        stage = "COMPLETED"
        return PaymentResult(success = true, authorizationIds = authorizations, captureIds = captureIds)
    }
}
