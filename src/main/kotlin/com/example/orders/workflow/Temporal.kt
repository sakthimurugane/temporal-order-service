package com.example.orders.workflow

import io.temporal.common.SearchAttributeKey
import io.temporal.failure.ApplicationFailure

/**
 * Task queues are how work is routed to workers. Payments run on their own queue, so they can be
 * scaled, deployed and rate-limited independently (or owned by a different team's workers).
 */
object TaskQueues {
    const val ORDERS = "orders-tq"
    const val PAYMENTS = "payments-tq"
}

/**
 * One workflow per order, with a business-meaningful id. Temporal guarantees only one *running*
 * execution per workflow id, which gives us idempotent order creation for free, and lets any
 * service reach the order (signal / update / query) by knowing just the orderId.
 */
object WorkflowIds {
    fun order(orderId: String) = "order-$orderId"
    fun payment(orderId: String) = "payment-$orderId"
}

/**
 * Custom search attribute: lets you list orders by status in the Temporal UI / CLI, e.g.
 *   temporal workflow list --query "OrderStatus = 'ON_HOLD_AWAITING_PAYMENT'"
 * Must be registered on the namespace first (see README).
 */
object OrderSearchAttributes {
    val ORDER_STATUS: SearchAttributeKey<String> = SearchAttributeKey.forKeyword("OrderStatus")
}

/** Digs the original business message out of a failure chain (ActivityFailure -> ApplicationFailure). */
fun Throwable.rootMessage(): String {
    var current: Throwable? = this
    var message = this.message ?: this.javaClass.simpleName
    while (current != null) {
        if (current is ApplicationFailure) message = current.originalMessage
        current = current.cause
    }
    return message
}
