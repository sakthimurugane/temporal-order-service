package com.example.orders.payments

import com.example.orders.model.PaymentEvent
import com.example.orders.workflow.OrderWorkflow
import com.example.orders.workflow.WorkflowIds
import io.temporal.client.WorkflowClient
import io.temporal.client.WorkflowNotFoundException
import org.slf4j.LoggerFactory
import org.springframework.http.ResponseEntity
import org.springframework.stereotype.Component
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController

/**
 * Bridge between the payments team's events and our workflows. In production this is a Kafka
 * (or SQS/SNS...) consumer: deserialize, call onPaymentEvent, commit the offset only on success.
 *
 * The workflow id is derived from the orderId, so no lookup table is needed to route the event.
 */
@Component
class PaymentEventListener(private val client: WorkflowClient) {

    private val log = LoggerFactory.getLogger(javaClass)

    /** @return false when no running order workflow exists (park it on a DLQ / retry topic). */
    fun onPaymentEvent(event: PaymentEvent): Boolean =
        try {
            client.newWorkflowStub(OrderWorkflow::class.java, WorkflowIds.order(event.orderId)).paymentEvent(event)
            true
        } catch (e: WorkflowNotFoundException) {
            log.warn("payment event {} for unknown or closed order {}", event.paymentId, event.orderId)
            false
        }
}

/** HTTP stand-in for the event bus, so the flow can be tried with curl. */
@RestController
@RequestMapping("/payment-events")
class PaymentEventController(private val listener: PaymentEventListener) {
    @PostMapping
    fun receive(@RequestBody event: PaymentEvent): ResponseEntity<Void> =
        if (listener.onPaymentEvent(event)) ResponseEntity.accepted().build() else ResponseEntity.notFound().build()
}
