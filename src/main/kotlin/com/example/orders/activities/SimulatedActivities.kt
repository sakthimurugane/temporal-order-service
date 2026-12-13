package com.example.orders.activities

import com.example.orders.model.CustomerProfile
import com.example.orders.model.CustomerTier
import com.example.orders.model.EnrichedOrder
import com.example.orders.model.OrderLine
import com.example.orders.model.OrderRequest
import com.example.orders.model.OrderSnapshot
import com.example.orders.model.PaymentMode
import com.example.orders.model.PricedLine
import com.example.orders.model.Tender
import io.temporal.activity.Activity
import io.temporal.failure.ApplicationFailure
import org.slf4j.LoggerFactory
import java.math.BigDecimal
import java.math.RoundingMode
import java.util.concurrent.CopyOnWriteArrayList

// Activity implementations are plain classes: normal code, any library, any I/O.
// Throwing any exception = failed attempt -> retried per the workflow's RetryOptions.
// Throwing ApplicationFailure.newNonRetryableFailure(...) = stop retrying immediately.

private val log = LoggerFactory.getLogger("activities")

/**
 * A key that is identical across retries of the same activity, but different for each activity
 * call in the workflow - send it as an Idempotency-Key header to downstream APIs.
 */
private fun idempotencyKey(): String {
    val info = Activity.getExecutionContext().info
    return "${info.workflowId}/${info.activityId}"
}

class ValidationActivitiesImpl : ValidationActivities {
    override fun validate(request: OrderRequest) {
        val problems = buildList {
            if (request.orderId.isBlank()) add("orderId is required")
            if (request.customerId.isBlank()) add("customerId is required")
            if (request.lines.isEmpty()) add("at least one order line is required")
            if (request.lines.any { it.quantity <= 0 }) add("quantities must be positive")
            if (request.payment.mode == PaymentMode.ORCHESTRATED && request.payment.tenders.isEmpty()) {
                add("ORCHESTRATED payment needs at least one tender")
            }
        }
        if (problems.isNotEmpty()) {
            // Retrying a malformed order will never help -> non-retryable.
            throw ApplicationFailure.newNonRetryableFailure(problems.joinToString("; "), "InvalidOrder")
        }
    }
}

class EnrichmentActivitiesImpl(private val backends: InMemoryBackends) : EnrichmentActivities {

    override fun fetchCustomer(customerId: String): CustomerProfile {
        val tier = when {
            customerId.startsWith("GOLD") -> CustomerTier.GOLD
            customerId.startsWith("SILVER") -> CustomerTier.SILVER
            else -> CustomerTier.STANDARD
        }
        return CustomerProfile(customerId, tier, region = "EU-NORTH", email = "$customerId@example.com")
    }

    override fun priceLines(lines: List<OrderLine>, tier: CustomerTier): List<PricedLine> {
        val discount = when (tier) {
            CustomerTier.GOLD -> BigDecimal("0.90")
            CustomerTier.SILVER -> BigDecimal("0.95")
            CustomerTier.STANDARD -> BigDecimal.ONE
        }
        return lines.map { line ->
            val unit = (backends.catalog[line.sku] ?: BigDecimal("10.00")).multiply(discount)
                .setScale(2, RoundingMode.HALF_UP)
            PricedLine(line.sku, line.quantity, unit, unit.multiply(BigDecimal(line.quantity)))
        }
    }

    override fun reserveInventory(orderId: String, lines: List<OrderLine>): String {
        val reservationId = "RSV-$orderId" // deterministic id => naturally idempotent
        backends.reservations[reservationId] = lines
        log.info("reserved inventory {} (key {})", reservationId, idempotencyKey())
        return reservationId
    }

    override fun adjustReservation(reservationId: String, lines: List<OrderLine>) {
        backends.reservations[reservationId] = lines
    }

    override fun releaseInventory(reservationId: String) {
        if (backends.reservations.remove(reservationId) != null) backends.releasedReservations += reservationId
    }

    override fun fraudScreen(orderId: String, customerId: String, total: BigDecimal) {
        if (total > BigDecimal("10000")) {
            throw ApplicationFailure.newNonRetryableFailure("order $orderId flagged for manual review", "FraudSuspected")
        }
    }
}

class ReadSystemActivitiesImpl(private val backends: InMemoryBackends) : ReadSystemActivities {
    override fun upsertOrderView(snapshot: OrderSnapshot) {
        backends.maybeFailReadSystem() // transient failures -> Temporal retries with backoff
        backends.readViews[snapshot.orderId] = snapshot
    }
}

class DecompositionActivitiesImpl(private val backends: InMemoryBackends) : DecompositionActivities {
    override fun submitForDecomposition(order: EnrichedOrder): String {
        val id = "DCP-${order.orderId}"
        backends.decompositions[id] = order
        return id
    }

    override fun amendDecomposition(decompositionId: String, order: EnrichedOrder) {
        backends.decompositions[decompositionId] = order
        backends.amendedDecompositions += decompositionId
    }

    override fun cancelDecomposition(decompositionId: String) {
        if (backends.decompositions.remove(decompositionId) != null) backends.cancelledDecompositions += decompositionId
    }
}

class HoldActivitiesImpl(private val backends: InMemoryBackends) : HoldActivities {
    override fun placeHold(orderId: String, reason: String): String {
        val holdId = "HOLD-$orderId"
        backends.activeHolds[orderId] = holdId
        return holdId
    }

    override fun releaseHold(orderId: String, holdId: String) {
        backends.activeHolds.remove(orderId, holdId) // releasing twice is a no-op => idempotent
    }
}

class DownstreamActivitiesImpl(private val backends: InMemoryBackends) : DownstreamActivities {
    override fun publishOrderEvents(orderId: String, events: List<String>) {
        val ctx = Activity.getExecutionContext()
        // On a retry, resume from the last heartbeat instead of re-publishing everything.
        val start = ctx.getHeartbeatDetails(Int::class.javaObjectType).orElse(0)
        val sink = backends.publishedEvents.computeIfAbsent(orderId) { CopyOnWriteArrayList() }
        for (i in start until events.size) {
            sink += events[i]
            // Heartbeat = "I'm alive" + progress. If heartbeats stop for longer than the
            // heartbeat timeout, Temporal times the attempt out and retries it elsewhere.
            // heartbeat() is also how an activity learns it has been cancelled.
            ctx.heartbeat(i + 1)
        }
    }
}

class PaymentActivitiesImpl(private val backends: InMemoryBackends) : PaymentActivities {
    override fun authorizeTender(orderId: String, tender: Tender): String {
        if (tender.reference.startsWith("DECLINE")) {
            // Retryable by itself; the workflow's RetryOptions.setDoNotRetry("PaymentDeclined")
            // makes it final. (Shows the second way to stop retries.)
            throw ApplicationFailure.newFailure("${tender.type} ${tender.reference} declined", "PaymentDeclined")
        }
        val authId = "AUTH-$orderId-${tender.type}"
        backends.authorizations[authId] = "AUTHORIZED"
        return authId
    }

    override fun captureAuthorization(authorizationId: String): String {
        backends.authorizations[authorizationId] = "CAPTURED"
        val captureId = "CAP-$authorizationId"
        if (captureId !in backends.captures) backends.captures += captureId
        return captureId
    }

    override fun voidAuthorization(authorizationId: String) {
        backends.authorizations[authorizationId] = "VOIDED"
    }
}
