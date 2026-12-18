package com.example.orders.config

import com.example.orders.activities.InMemoryBackends
import com.example.orders.worker.TemporalDataConverter
import com.example.orders.worker.Workers
import com.example.orders.workflow.TaskQueues
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts
import io.grpc.netty.shaded.io.netty.handler.ssl.util.InsecureTrustManagerFactory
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
    fun workflowServiceStubs(
        @Value("\${temporal.target}") target: String,
        @Value("\${temporal.api-key:}") apiKey: String,
        @Value("\${temporal.tls-server-name:}") tlsServerName: String,
        @Value("\${temporal.enable-https:#{null}}") enableHttps: Boolean?,
        @Value("\${temporal.disable-tls-verification:false}") disableTlsVerification: Boolean,
    ): WorkflowServiceStubs {
        val optionsBuilder = WorkflowServiceStubsOptions.newBuilder()
            .setTarget(target)

        val hasApiKey = apiKey.isNotBlank()
        val hasTlsServerName = tlsServerName.isNotBlank()

        if (hasApiKey) {
            optionsBuilder.addApiKey { apiKey }
        }

        // Enable HTTPS explicitly if requested, or automatically when an API key or custom TLS server name is set
        val useHttps = enableHttps ?: (hasApiKey || hasTlsServerName)
        if (useHttps) {
            optionsBuilder.setEnableHttps(true)

            if (disableTlsVerification) {
                val sslContext = GrpcSslContexts
                    .forClient()
                    .trustManager(InsecureTrustManagerFactory.INSTANCE)
                    .build()
                optionsBuilder.setSslContext(sslContext)
            }
        }

        if (hasTlsServerName) {
            optionsBuilder.setChannelInitializer { channelBuilder ->
                channelBuilder.overrideAuthority(tlsServerName)
            }
        }

        return WorkflowServiceStubs.newServiceStubs(optionsBuilder.build())
    }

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
