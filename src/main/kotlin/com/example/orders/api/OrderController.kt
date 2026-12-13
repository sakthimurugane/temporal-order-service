package com.example.orders.api

import com.example.orders.model.OrderModification
import com.example.orders.model.OrderRequest
import com.example.orders.model.OrderSnapshot
import com.example.orders.workflow.OrderSearchAttributes
import com.example.orders.workflow.OrderWorkflow
import com.example.orders.workflow.TaskQueues
import com.example.orders.workflow.WorkflowIds
import com.example.orders.workflow.rootMessage
import io.temporal.api.enums.v1.WorkflowIdReusePolicy
import io.temporal.client.WorkflowClient
import io.temporal.client.WorkflowExecutionAlreadyStarted
import io.temporal.client.WorkflowNotFoundException
import io.temporal.client.WorkflowOptions
import io.temporal.client.WorkflowStub
import io.temporal.client.WorkflowUpdateException
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.PutMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import java.time.Duration
import kotlin.streams.asSequence

@RestController
@RequestMapping("/orders")
class OrderController(private val client: WorkflowClient) {

    /** Create = start a workflow. Returns as soon as Temporal has durably recorded the start. */
    @PostMapping
    fun create(@RequestBody request: OrderRequest): ResponseEntity<Any> {
        val options = WorkflowOptions.newBuilder()
            .setWorkflowId(WorkflowIds.order(request.orderId))
            .setTaskQueue(TaskQueues.ORDERS)
            // Same orderId twice -> rejected, even after the first one has finished.
            .setWorkflowIdReusePolicy(WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE)
            .setWorkflowExecutionTimeout(Duration.ofDays(7))
            .build()
        val stub = client.newWorkflowStub(OrderWorkflow::class.java, options)
        return try {
            // Async start (don't wait for the result). Untyped start avoids Kotlin overload ambiguity
            // with WorkflowClient.start(Func/Proc ...).
            val execution = WorkflowStub.fromTyped(stub).start(request)
            ResponseEntity.accepted().body(
                mapOf("orderId" to request.orderId, "workflowId" to execution.workflowId, "runId" to execution.runId),
            )
        } catch (e: WorkflowExecutionAlreadyStarted) {
            ResponseEntity.status(HttpStatus.CONFLICT).body(mapOf("error" to "order ${request.orderId} already exists"))
        }
    }

    /** Modify = Update: synchronous, validated, returns the new version or a clear rejection. */
    @PutMapping("/{orderId}")
    fun modify(@PathVariable orderId: String, @RequestBody modification: OrderModification): ResponseEntity<Any> =
        try {
            ResponseEntity.ok(stub(orderId).modifyOrder(modification))
        } catch (e: WorkflowUpdateException) {
            ResponseEntity.status(HttpStatus.CONFLICT).body(mapOf("error" to e.rootMessage()))
        }

    /**
     * Query = live state from the workflow itself. Handy, but for high-volume reads serve the
     * read system instead - queries are executed by your workers.
     */
    @GetMapping("/{orderId}")
    fun get(@PathVariable orderId: String): OrderSnapshot = stub(orderId).getSnapshot()

    /** Business cancel = Signal; the workflow compensates and finishes as CANCELLED. */
    @PostMapping("/{orderId}/cancel")
    fun cancel(@PathVariable orderId: String, @RequestParam(defaultValue = "customer request") reason: String): ResponseEntity<Void> {
        stub(orderId).cancel(reason)
        return ResponseEntity.accepted().build()
    }

    /** Temporal-level cancellation (ops tool): raises CanceledFailure inside the workflow. */
    @PostMapping("/{orderId}/abort")
    fun abort(@PathVariable orderId: String): ResponseEntity<Void> {
        WorkflowStub.fromTyped(stub(orderId)).cancel()
        return ResponseEntity.accepted().build()
    }

    /** Visibility API + custom search attribute: "which orders are stuck waiting for payment?" */
    @GetMapping
    fun listByStatus(@RequestParam status: String): List<Map<String, String>> =
        client.listExecutions("${OrderSearchAttributes.ORDER_STATUS.name} = '$status'")
            .asSequence()
            .take(100)
            .map { mapOf("workflowId" to it.execution.workflowId, "executionStatus" to it.status.name) }
            .toList()

    @ExceptionHandler(WorkflowNotFoundException::class)
    fun notFound(e: WorkflowNotFoundException): ResponseEntity<Map<String, String>> =
        ResponseEntity.status(HttpStatus.NOT_FOUND).body(mapOf("error" to "order not found"))

    private fun stub(orderId: String): OrderWorkflow =
        client.newWorkflowStub(OrderWorkflow::class.java, WorkflowIds.order(orderId))
}
