package com.example.orders.activities

import com.example.orders.model.CustomerProfile
import com.example.orders.model.CustomerTier
import com.example.orders.model.EnrichedOrder
import com.example.orders.model.OrderLine
import com.example.orders.model.OrderRequest
import com.example.orders.model.OrderSnapshot
import com.example.orders.model.PricedLine
import com.example.orders.model.Tender
import io.temporal.activity.ActivityInterface
import java.math.BigDecimal

// ACTIVITIES = the only place where side effects happen (HTTP, DB, Kafka...).
// Temporal retries them according to the RetryOptions the *workflow* chooses, so every activity
// must be idempotent: an attempt can succeed on the remote side and still time out for us.
//
// Activity type names default to the capitalised method name and must be unique per worker,
// so the method names below are deliberately distinct across all interfaces.

/**
 * Runs as a LOCAL activity: fast, pure, no external calls. Local activities execute inside the
 * workflow worker and skip the task-queue round trip (cheaper, but no separate retry history).
 */
@ActivityInterface
interface ValidationActivities {
    /** Throws a non-retryable ApplicationFailure(type = "InvalidOrder") when the order is malformed. */
    fun validate(request: OrderRequest)
}

/** Customer / pricing / inventory services. */
@ActivityInterface
interface EnrichmentActivities {
    fun fetchCustomer(customerId: String): CustomerProfile

    fun priceLines(lines: List<OrderLine>, tier: CustomerTier): List<PricedLine>

    /** Idempotent on orderId: a retry returns the same reservation. */
    fun reserveInventory(orderId: String, lines: List<OrderLine>): String

    fun adjustReservation(reservationId: String, lines: List<OrderLine>)

    /** Compensation for reserveInventory. */
    fun releaseInventory(reservationId: String)

    /** Added "later" - guarded by Workflow.getVersion() in the workflow. */
    fun fraudScreen(orderId: String, customerId: String, total: BigDecimal)
}

/** The read/query system (CQRS read model) that UIs and other teams read order state from. */
@ActivityInterface
interface ReadSystemActivities {
    /** Idempotent upsert keyed by orderId (+ version), so retries are harmless. */
    fun upsertOrderView(snapshot: OrderSnapshot)
}

/** Splits an order into fulfilment units and drives further downstream flows. */
@ActivityInterface
interface DecompositionActivities {
    fun submitForDecomposition(order: EnrichedOrder): String

    fun amendDecomposition(decompositionId: String, order: EnrichedOrder)

    /** Compensation for submitForDecomposition. */
    fun cancelDecomposition(decompositionId: String)
}

@ActivityInterface
interface HoldActivities {
    fun placeHold(orderId: String, reason: String): String

    fun releaseHold(orderId: String, holdId: String)
}

@ActivityInterface
interface DownstreamActivities {
    /** Long-running: heartbeats progress so a retry resumes where the previous attempt stopped. */
    fun publishOrderEvents(orderId: String, events: List<String>)
}

/** Registered on the separate payments task queue / worker. */
@ActivityInterface
interface PaymentActivities {
    /** Throws ApplicationFailure(type = "PaymentDeclined") on a business decline. */
    fun authorizeTender(orderId: String, tender: Tender): String

    fun captureAuthorization(authorizationId: String): String

    /** Compensation for authorizeTender. */
    fun voidAuthorization(authorizationId: String)
}
