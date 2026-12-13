package com.example.orders.model

import java.math.BigDecimal

// Everything here crosses a Temporal boundary (workflow args, activity args/results, signals,
// updates, queries) and is therefore serialised into workflow history by the DataConverter.
// Keep these types small, versionable (add fields with defaults, never repurpose them) and free
// of secrets - history is stored by the Temporal server (use a PayloadCodec to encrypt).

// ---------- order input ----------

data class OrderLine(val sku: String, val quantity: Int)

/** What the client sends to create an order. orderId is client-supplied and becomes the workflow id. */
data class OrderRequest(
    val orderId: String,
    val customerId: String,
    val channel: String = "WEB",
    val lines: List<OrderLine> = emptyList(),
    val payment: PaymentPlan = PaymentPlan(PaymentMode.EXTERNAL_EVENT),
)

/** modificationId is an idempotency key: re-sending the same modification returns the same result. */
data class OrderModification(val modificationId: String, val lines: List<OrderLine>)

data class ModificationResult(val orderId: String, val version: Int, val newTotal: BigDecimal)

// ---------- payment ----------

enum class PaymentMode {
    /** Another team owns payment: we place a hold and wait for their AUTHORIZED event (a Signal). */
    EXTERNAL_EVENT,

    /** We orchestrate several tenders ourselves (gift card + card, ...) in a child workflow. */
    ORCHESTRATED,
}

/** priority = authorisation order: cheap / internal tenders first, external card last. */
enum class TenderType(val priority: Int) { LOYALTY_POINTS(1), GIFT_CARD(2), CARD(3) }

data class Tender(val type: TenderType, val amount: BigDecimal, val reference: String)

data class PaymentPlan(val mode: PaymentMode, val tenders: List<Tender> = emptyList())

enum class PaymentEventType { AUTHORIZED, DECLINED }

/** Event published by the payments team (Kafka/SNS/...). Delivered to the order workflow as a Signal. */
data class PaymentEvent(
    val orderId: String,
    val paymentId: String,
    val type: PaymentEventType,
    val amount: BigDecimal,
    val reason: String? = null,
)

data class PaymentResult(
    val success: Boolean,
    val authorizationIds: List<String> = emptyList(),
    val captureIds: List<String> = emptyList(),
    val failureReason: String? = null,
)

// ---------- enrichment ----------

enum class CustomerTier { STANDARD, SILVER, GOLD }

data class CustomerProfile(val customerId: String, val tier: CustomerTier, val region: String, val email: String)

data class PricedLine(val sku: String, val quantity: Int, val unitPrice: BigDecimal, val lineTotal: BigDecimal)

/** The order after enrichment: what goes to the read system and the decomposition system. */
data class EnrichedOrder(
    val orderId: String,
    val version: Int,
    val customer: CustomerProfile,
    val lines: List<PricedLine>,
    val total: BigDecimal,
    val reservationId: String,
    val fulfilmentRegion: String,
)

// ---------- state exposed to the outside ----------

enum class OrderStatus {
    RECEIVED, VALIDATED, ENRICHED, SUBMITTED, ON_HOLD_AWAITING_PAYMENT,
    PAYMENT_CONFIRMED, RELEASED, COMPLETED,
    REJECTED, CANCELLED, FAILED;

    val isTerminal: Boolean get() = this in setOf(COMPLETED, REJECTED, CANCELLED, FAILED)
}

/** Returned by the workflow's Query and as its final result; also what we push to the read system. */
data class OrderSnapshot(
    val orderId: String,
    val status: OrderStatus,
    val version: Int,
    val total: BigDecimal? = null,
    val reservationId: String? = null,
    val decompositionId: String? = null,
    val holdId: String? = null,
    val paymentIds: List<String> = emptyList(),
    val cancelReason: String? = null,
    val timeline: List<String> = emptyList(),
)
