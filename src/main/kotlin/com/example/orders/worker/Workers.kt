package com.example.orders.worker

import com.example.orders.activities.DecompositionActivitiesImpl
import com.example.orders.activities.DownstreamActivitiesImpl
import com.example.orders.activities.EnrichmentActivitiesImpl
import com.example.orders.activities.HoldActivitiesImpl
import com.example.orders.activities.InMemoryBackends
import com.example.orders.activities.PaymentActivitiesImpl
import com.example.orders.activities.ReadSystemActivitiesImpl
import com.example.orders.activities.ValidationActivitiesImpl
import com.example.orders.workflow.OrderWorkflowImpl
import com.example.orders.workflow.PaymentOrchestrationWorkflowImpl
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.temporal.common.converter.DataConverter
import io.temporal.common.converter.DefaultDataConverter
import io.temporal.common.converter.JacksonJsonPayloadConverter
import io.temporal.worker.Worker

/**
 * A WORKER is a process of yours that long-polls a task queue and runs workflow + activity code.
 * The Temporal server never runs your code; it only stores history and hands out tasks.
 * Production and tests register exactly the same things (see OrderWorkflowTest).
 */
object Workers {

    fun registerOrderWorker(worker: Worker, backends: InMemoryBackends) {
        // Workflows are registered as TYPES: the worker creates one instance per execution.
        worker.registerWorkflowImplementationTypes(OrderWorkflowImpl::class.java)
        // Activities are registered as INSTANCES: shared, so they must be thread-safe.
        worker.registerActivitiesImplementations(
            ValidationActivitiesImpl(),
            EnrichmentActivitiesImpl(backends),
            ReadSystemActivitiesImpl(backends),
            DecompositionActivitiesImpl(backends),
            HoldActivitiesImpl(backends),
            DownstreamActivitiesImpl(backends),
        )
    }

    fun registerPaymentWorker(worker: Worker, backends: InMemoryBackends) {
        worker.registerWorkflowImplementationTypes(PaymentOrchestrationWorkflowImpl::class.java)
        worker.registerActivitiesImplementations(PaymentActivitiesImpl(backends))
    }
}

/**
 * The DataConverter turns arguments/results into payloads stored in history. The default Jackson
 * mapper doesn't know Kotlin data classes (no default constructor), so we add the Kotlin module.
 * This is also where you would add a PayloadCodec for encryption / compression.
 * Client AND workers must use the same converter.
 */
object TemporalDataConverter {
    val instance: DataConverter = DefaultDataConverter.newDefaultInstance()
        .withPayloadConverterOverrides(
            JacksonJsonPayloadConverter(JacksonJsonPayloadConverter.newDefaultObjectMapper().registerKotlinModule()),
        )
}
