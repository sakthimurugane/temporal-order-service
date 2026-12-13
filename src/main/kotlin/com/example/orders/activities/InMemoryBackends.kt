package com.example.orders.activities

import com.example.orders.model.EnrichedOrder
import com.example.orders.model.OrderLine
import com.example.orders.model.OrderSnapshot
import java.math.BigDecimal
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger

/**
 * Stand-in for the real downstream systems (customer service, inventory, read system,
 * decomposition, hold service, payment gateway, event bus). Replace each activity
 * implementation with a real client; the workflows don't change.
 *
 * Also lets tests inspect side effects and inject failures.
 */
class InMemoryBackends {
    val catalog: Map<String, BigDecimal> = mapOf(
        "SKU-1" to BigDecimal("25.00"),
        "SKU-2" to BigDecimal("40.00"),
    )

    val reservations = ConcurrentHashMap<String, List<OrderLine>>()
    val releasedReservations: MutableList<String> = CopyOnWriteArrayList()

    val readViews = ConcurrentHashMap<String, OrderSnapshot>()
    val readSystemAttempts = AtomicInteger()
    private val readSystemFailuresToInject = AtomicInteger()

    val decompositions = ConcurrentHashMap<String, EnrichedOrder>()
    val amendedDecompositions: MutableList<String> = CopyOnWriteArrayList()
    val cancelledDecompositions: MutableList<String> = CopyOnWriteArrayList()

    val activeHolds = ConcurrentHashMap<String, String>() // orderId -> holdId

    val authorizations = ConcurrentHashMap<String, String>() // authId -> status
    val captures: MutableList<String> = CopyOnWriteArrayList()

    val publishedEvents = ConcurrentHashMap<String, MutableList<String>>()

    /** Make the next [n] read-system calls fail with a transient error to watch Temporal retry them. */
    fun injectReadSystemFailures(n: Int) = readSystemFailuresToInject.set(n)

    fun maybeFailReadSystem() {
        readSystemAttempts.incrementAndGet()
        if (readSystemFailuresToInject.getAndUpdate { if (it > 0) it - 1 else 0 } > 0) {
            throw IllegalStateException("read system temporarily unavailable")
        }
    }
}
