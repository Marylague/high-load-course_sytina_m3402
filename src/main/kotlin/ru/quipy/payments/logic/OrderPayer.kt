package ru.quipy.payments.logic

import io.micrometer.core.instrument.MeterRegistry
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.stereotype.Service
import ru.quipy.common.utils.CallerBlockingRejectedExecutionHandler
import ru.quipy.common.utils.ExecutorTask
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.util.*
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit

@Service
class OrderPayer(meterRegistry: MeterRegistry) {

    private val incomingCounter = meterRegistry.counter("payment.incoming")
    private val rejectedSyncCounter = meterRegistry.counter("payment.rejected.sync")

    companion object {
        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)

        private const val ADMISSION_MARGIN_MILLIS = 1000L
    }

    @Autowired
    private lateinit var paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    @Autowired
    private lateinit var paymentService: PaymentService

    private val paymentExecutor = ThreadPoolExecutor(
        32,
        32,
        0L,
        TimeUnit.MILLISECONDS,
        LinkedBlockingQueue(8_000),
        NamedThreadFactory("payment-submission-executor"),
        CallerBlockingRejectedExecutionHandler()
    )

    init {
        meterRegistry.gauge("payment.submission.queued", paymentExecutor) { it.queue.size.toDouble() }
        meterRegistry.gauge("payment.submission.active", paymentExecutor) { it.activeCount.toDouble() }
    }

    fun tryAdmit(deadline: Long): Admission {
        val queuedAhead = paymentExecutor.queue.size + paymentExecutor.activeCount
        val decision = paymentService.tryAdmit(deadline - ADMISSION_MARGIN_MILLIS, queuedAhead)
        if (!decision.accepted) rejectedSyncCounter.increment()
        return decision
    }

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        incomingCounter.increment()
        val createdAt = System.currentTimeMillis()
        paymentExecutor.execute(ExecutorTask {
            val createdEvent = paymentESService.create {
                it.create(
                    paymentId,
                    orderId,
                    amount
                )
            }
            logger.trace("Payment ${createdEvent.paymentId} for order $orderId created.")

            paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline)
        })
        return createdAt
    }
}