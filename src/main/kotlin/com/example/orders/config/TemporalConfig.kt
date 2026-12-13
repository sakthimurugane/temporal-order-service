package com.example.orders.config

import com.example.orders.activities.InMemoryBackends
import com.example.orders.worker.TemporalDataConverter
import com.example.orders.worker.Workers
import com.example.orders.workflow.TaskQueues
import io.temporal.client.WorkflowClient
import io.temporal.client.WorkflowClientOptions
import io.temporal.serviceclient.WorkflowServiceStubs
import io.temporal.serviceclient.WorkflowServiceStubsOptions
import io.temporal.worker.WorkerFactory
import io.temporal.worker.WorkerOptions
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

@Configuration
class TemporalConfig {

    /** gRPC connection to the Temporal frontend (or Temporal Cloud: add mTLS / API key here). */
    @Bean(destroyMethod = "shutdown")
    fun workflowServiceStubs(@Value("\${temporal.target}") target: String): WorkflowServiceStubs =
        WorkflowServiceStubs.newServiceStubs(WorkflowServiceStubsOptions.newBuilder().setTarget(target).build())

    /** The client starts workflows and sends signals / updates / queries. Thread-safe, share it. */
    @Bean
    fun workflowClient(stubs: WorkflowServiceStubs, @Value("\${temporal.namespace}") namespace: String): WorkflowClient =
        WorkflowClient.newInstance(
            stubs,
            WorkflowClientOptions.newBuilder()
                .setNamespace(namespace)
                .setDataConverter(TemporalDataConverter.instance)
                .build(),
        )

    @Bean
    fun inMemoryBackends() = InMemoryBackends()

    /**
     * Workers can run in the same process as the API (simple) or in separate deployments
     * (orders.worker.enabled=false on API pods) so each scales on its own.
     */
    @Bean(destroyMethod = "shutdown")
    @ConditionalOnProperty(name = ["orders.worker.enabled"], havingValue = "true", matchIfMissing = true)
    fun workerFactory(client: WorkflowClient, backends: InMemoryBackends): WorkerFactory {
        val factory = WorkerFactory.newInstance(client)

        val orderWorker = factory.newWorker(
            TaskQueues.ORDERS,
            WorkerOptions.newBuilder()
                .setMaxConcurrentWorkflowTaskExecutionSize(200)
                .setMaxConcurrentActivityExecutionSize(200)
                .build(),
        )
        Workers.registerOrderWorker(orderWorker, backends)

        val paymentWorker = factory.newWorker(
            TaskQueues.PAYMENTS,
            WorkerOptions.newBuilder()
                .setMaxConcurrentActivityExecutionSize(50)
                .setMaxTaskQueueActivitiesPerSecond(100.0) // protect the payment gateway (server-side rate limit)
                .build(),
        )
        Workers.registerPaymentWorker(paymentWorker, backends)

        factory.start()
        return factory
    }
}
