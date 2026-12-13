package com.example.orders.workflow

import com.example.orders.model.ModificationResult
import com.example.orders.model.OrderModification
import com.example.orders.model.OrderRequest
import com.example.orders.model.OrderSnapshot
import com.example.orders.model.PaymentEvent
import io.temporal.workflow.QueryMethod
import io.temporal.workflow.SignalMethod
import io.temporal.workflow.UpdateMethod
import io.temporal.workflow.UpdateValidatorMethod
import io.temporal.workflow.WorkflowInterface
import io.temporal.workflow.WorkflowMethod

/**
 * The public contract of one order's lifecycle. Each annotation is a different way to talk to a
 * running workflow:
 *
 *  - @WorkflowMethod  the main function; its return value is the workflow result.
 *  - @SignalMethod    fire-and-forget message, written to history, never returns a value.
 *                     Good for events from other systems (payment events, cancel requests).
 *  - @UpdateMethod    request/response: the caller waits for a result or an error.
 *                     Good for commands that can be rejected (modify order).
 *  - @UpdateValidatorMethod  read-only check that runs before an update is accepted. A rejected
 *                     update leaves no trace in history.
 *  - @QueryMethod     synchronous, read-only view of in-memory state; not written to history.
 */
@WorkflowInterface
interface OrderWorkflow {

    @WorkflowMethod
    fun processOrder(request: OrderRequest): OrderSnapshot

    @SignalMethod
    fun paymentEvent(event: PaymentEvent)

    /** Business cancel: graceful, runs compensations, finishes the workflow as CANCELLED. */
    @SignalMethod
    fun cancel(reason: String)

    @UpdateMethod
    fun modifyOrder(modification: OrderModification): ModificationResult

    @UpdateValidatorMethod(updateName = "modifyOrder")
    fun validateModifyOrder(modification: OrderModification)

    @QueryMethod
    fun getSnapshot(): OrderSnapshot
}
