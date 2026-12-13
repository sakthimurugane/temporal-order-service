package com.example.orders.workflow

import com.example.orders.activities.InMemoryBackends
import com.example.orders.model.ModificationResult
import com.example.orders.model.OrderLine
import com.example.orders.model.OrderModification
import com.example.orders.model.OrderRequest
import com.example.orders.model.OrderSnapshot
import com.example.orders.model.OrderStatus
import com.example.orders.model.PaymentEvent
import com.example.orders.model.PaymentEventType
import com.example.orders.model.PaymentMode
import com.example.orders.model.PaymentPlan
import com.example.orders.model.Tender
import com.example.orders.model.TenderType
import com.example.orders.worker.TemporalDataConverter
import com.example.orders.worker.Workers
import io.temporal.api.enums.v1.IndexedValueType
import io.temporal.client.WorkflowClient
import io.temporal.client.WorkflowClientOptions
import io.temporal.client.WorkflowOptions
import io.temporal.client.WorkflowStub
import io.temporal.client.WorkflowUpdateException
import io.temporal.testing.TestEnvironmentOptions
import io.temporal.testing.TestWorkflowEnvironment
import io.temporal.testing.WorkflowReplayer
import io.temporal.worker.Worker
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.api.fail
import java.math.BigDecimal
import java.time.Duration

/**
 * TestWorkflowEnvironment = an in-memory Temporal server with TIME SKIPPING: when every
 * workflow is blocked on a timer, time jumps forward, so the 30-minute payment timeout
 * fires in milliseconds. Real workers, real activities (our in-memory fakes), real history.
 */
class OrderWorkflowTest {

    private lateinit var env: TestWorkflowEnvironment
    private lateinit var client: WorkflowClient
    private lateinit var backends: InMemoryBackends
    private lateinit var orderWorker: Worker

    @BeforeEach
    fun setUp() {
        env = TestWorkflowEnvironment.newInstance(
            TestEnvironmentOptions.newBuilder()
                .setWorkflowClientOptions(
                    WorkflowClientOptions.newBuilder().setDataConverter(TemporalDataConverter.instance).build(),
                )
                .build(),
        )
        env.registerSearchAttribute(OrderSearchAttributes.ORDER_STATUS.name, IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD)
        backends = InMemoryBackends()
        orderWorker = env.newWorker(TaskQueues.ORDERS)
        Workers.registerOrderWorker(orderWorker, backends)
        Workers.registerPaymentWorker(env.newWorker(TaskQueues.PAYMENTS), backends)
        env.start()
        client = env.workflowClient
    }

    @AfterEach
    fun tearDown() = env.close()

    // SKU-1 = 25.00, SKU-2 = 40.00  ->  2 x SKU-1 + 1 x SKU-2 = 90.00 for a STANDARD customer
    private fun order(
        id: String,
        payment: PaymentPlan = PaymentPlan(PaymentMode.EXTERNAL_EVENT),
        lines: List<OrderLine> = listOf(OrderLine("SKU-1", 2), OrderLine("SKU-2", 1)),
    ) = OrderRequest(orderId = id, customerId = "C-100", channel = "TEST", lines = lines, payment = payment)

    private fun start(request: OrderRequest): OrderWorkflow {
        val wf = client.newWorkflowStub(
            OrderWorkflow::class.java,
            WorkflowOptions.newBuilder()
                .setWorkflowId(WorkflowIds.order(request.orderId))
                .setTaskQueue(TaskQueues.ORDERS)
                .build(),
        )
        WorkflowStub.fromTyped(wf).start(request)
        return wf
    }

    private fun result(wf: OrderWorkflow): OrderSnapshot =
        WorkflowStub.fromTyped(wf).getResult(OrderSnapshot::class.java)

    private fun awaitStatus(wf: OrderWorkflow, expected: OrderStatus) {
        repeat(100) {
            if (wf.getSnapshot().status == expected) return
            env.sleep(Duration.ofMillis(100))
        }
        fail("order never reached $expected, last status ${wf.getSnapshot().status}")
    }

    private fun authorized(orderId: String, paymentId: String, amount: String) =
        PaymentEvent(orderId, paymentId, PaymentEventType.AUTHORIZED, BigDecimal(amount))

    // ---------------------------------------------------------------------------------------

    @Test
    fun `external payment event releases the hold and completes the order`() {
        val wf = start(order("o-1"))
        awaitStatus(wf, OrderStatus.ON_HOLD_AWAITING_PAYMENT)
        assertEquals("HOLD-o-1", backends.activeHolds["o-1"])
        assertTrue(backends.decompositions.containsKey("DCP-o-1"))

        val event = authorized("o-1", "pay-1", "90.00")
        wf.paymentEvent(event)
        wf.paymentEvent(event) // duplicate delivery from the event bus - must be ignored

        val snapshot = result(wf)
        assertEquals(OrderStatus.COMPLETED, snapshot.status)
        assertEquals(listOf("pay-1"), snapshot.paymentIds)
        assertFalse(backends.activeHolds.containsKey("o-1"))
        assertEquals(4, backends.publishedEvents["o-1"]!!.size)
        assertEquals(OrderStatus.COMPLETED, backends.readViews["o-1"]!!.status)
    }

    @Test
    fun `payment that never arrives times out after 30 minutes and compensates`() {
        val wf = start(order("o-2"))
        val snapshot = result(wf) // time skipping fast-forwards the durable timer

        assertEquals(OrderStatus.CANCELLED, snapshot.status)
        assertTrue(snapshot.cancelReason!!.startsWith("no payment received"))
        assertEquals(listOf("RSV-o-2"), backends.releasedReservations)
        assertEquals(listOf("DCP-o-2"), backends.cancelledDecompositions)
        assertFalse(backends.activeHolds.containsKey("o-2"))
    }

    @Test
    fun `declined payment event cancels the order`() {
        val wf = start(order("o-3"))
        wf.paymentEvent(PaymentEvent("o-3", "pay-3", PaymentEventType.DECLINED, BigDecimal("90.00"), "insufficient funds"))

        val snapshot = result(wf)
        assertEquals(OrderStatus.CANCELLED, snapshot.status)
        assertEquals("payment declined: insufficient funds", snapshot.cancelReason)
    }

    @Test
    fun `cancel signal while on hold cancels and compensates`() {
        val wf = start(order("o-4"))
        awaitStatus(wf, OrderStatus.ON_HOLD_AWAITING_PAYMENT)
        wf.cancel("customer changed their mind")

        val snapshot = result(wf)
        assertEquals(OrderStatus.CANCELLED, snapshot.status)
        assertEquals("cancelled: customer changed their mind", snapshot.cancelReason)
        assertEquals(listOf("RSV-o-4"), backends.releasedReservations)
    }

    @Test
    fun `modification is applied through an update and is idempotent`() {
        val wf = start(order("o-5"))
        awaitStatus(wf, OrderStatus.ON_HOLD_AWAITING_PAYMENT)

        val modification = OrderModification("mod-1", listOf(OrderLine("SKU-1", 4))) // 4 x 25.00
        val first: ModificationResult = wf.modifyOrder(modification)
        val retried: ModificationResult = wf.modifyOrder(modification)

        assertEquals(2, first.version)
        assertEquals(0, BigDecimal("100.00").compareTo(first.newTotal))
        assertEquals(first, retried)
        assertEquals(listOf("DCP-o-5"), backends.amendedDecompositions)

        wf.paymentEvent(authorized("o-5", "pay-5", "100.00"))
        val snapshot = result(wf)
        assertEquals(OrderStatus.COMPLETED, snapshot.status)
        assertEquals(2, snapshot.version)
    }

    @Test
    fun `invalid modification is rejected by the update validator`() {
        val wf = start(order("o-6"))
        awaitStatus(wf, OrderStatus.ON_HOLD_AWAITING_PAYMENT)

        assertThrows<WorkflowUpdateException> { wf.modifyOrder(OrderModification("mod-x", emptyList())) }
        assertEquals(1, wf.getSnapshot().version) // a rejected update changes nothing
    }

    @Test
    fun `orchestrated split payment authorises and captures every tender`() {
        val plan = PaymentPlan(
            PaymentMode.ORCHESTRATED,
            listOf(
                Tender(TenderType.CARD, BigDecimal("40.00"), "card-123"),
                Tender(TenderType.GIFT_CARD, BigDecimal("50.00"), "gc-456"),
            ),
        )
        val snapshot = result(start(order("o-7", plan)))

        assertEquals(OrderStatus.COMPLETED, snapshot.status)
        assertEquals(2, backends.captures.size)
        assertEquals("CAPTURED", backends.authorizations["AUTH-o-7-GIFT_CARD"])
        assertEquals("CAPTURED", backends.authorizations["AUTH-o-7-CARD"])
    }

    @Test
    fun `declined tender voids earlier authorisations and cancels the order`() {
        val plan = PaymentPlan(
            PaymentMode.ORCHESTRATED,
            listOf(
                Tender(TenderType.GIFT_CARD, BigDecimal("50.00"), "gc-456"),
                Tender(TenderType.CARD, BigDecimal("40.00"), "DECLINE-789"),
            ),
        )
        val snapshot = result(start(order("o-8", plan)))

        assertEquals(OrderStatus.CANCELLED, snapshot.status)
        assertEquals("VOIDED", backends.authorizations["AUTH-o-8-GIFT_CARD"])
        assertTrue(backends.captures.isEmpty())
        assertEquals(listOf("RSV-o-8"), backends.releasedReservations)
    }

    @Test
    fun `invalid order is rejected without touching downstream systems`() {
        val snapshot = result(start(order("o-9", lines = emptyList())))

        assertEquals(OrderStatus.REJECTED, snapshot.status)
        assertTrue(backends.reservations.isEmpty())
    }

    @Test
    fun `transient read-system failures are retried transparently`() {
        backends.injectReadSystemFailures(3)
        val wf = start(order("o-10"))
        wf.paymentEvent(authorized("o-10", "pay-10", "90.00"))

        assertEquals(OrderStatus.COMPLETED, result(wf).status)
        assertTrue(backends.readSystemAttempts.get() > 3)
    }

    @Test
    fun `history replays deterministically against the current code`() {
        val wf = start(order("o-11"))
        wf.paymentEvent(authorized("o-11", "pay-11", "90.00"))
        result(wf)

        // Replaying a real history against the current implementation catches non-deterministic
        // changes BEFORE deploying. In CI, replay histories exported from production as well.
        val history = client.fetchHistory(WorkflowIds.order("o-11"))
        // Passing the worker makes the replayer use the same registrations and DataConverter.
        WorkflowReplayer.replayWorkflowExecution(history, orderWorker)
    }
}
