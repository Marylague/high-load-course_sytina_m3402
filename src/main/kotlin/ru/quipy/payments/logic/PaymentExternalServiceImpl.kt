package ru.quipy.payments.logic

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Tag
import java.net.URI
import java.net.http.HttpClient
import java.time.Duration
import java.util.UUID
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.Semaphore
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.common.utils.TokenBucketRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate


class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    meterRegistry: MeterRegistry,
    maxThreadsPerAccount: Int,
    client: HttpClient,
    attemptTimeout: Duration,
) : PaymentExternalSystemAdapter {

    private val rateWindow = Duration.ofSeconds(1)
    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        fun paymentQueueCapacity(parallelRequests: Int, rateLimitPerSec: Int, averageMillis: Long): Int {
            val latencyMillis = averageMillis.coerceAtLeast(1)
            val throughput = minOf(
                rateLimitPerSec.toDouble(),
                parallelRequests * 1000.0 / latencyMillis,
            )
            return (throughput * 30).toInt().coerceAtLeast(parallelRequests * 2).coerceAtMost(20_000)
        }
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests

    private val httpExecutor = PaymentHttpExecutor(properties, attemptTimeout, client, meterRegistry)

    private val capacity = parallelRequests + paymentQueueCapacity(
        parallelRequests, rateLimitPerSec, requestAverageProcessingTime.toMillis()
    )
    private val available = Semaphore(capacity)
    private val paymentPool = ThreadPoolExecutor(
        maxThreadsPerAccount, maxThreadsPerAccount, 0L, TimeUnit.MILLISECONDS,
        LinkedBlockingQueue(capacity), NamedThreadFactory("payment-worker-$accountName"),
    )
    private val scope = CoroutineScope(SupervisorJob() + paymentPool.asCoroutineDispatcher())

    private val tokenIntervalMillis = (rateWindow.toMillis() / rateLimitPerSec.coerceAtLeast(1)).coerceAtLeast(1)
    private val tokenBucket = TokenBucketRateLimiter(
        rate = rateLimitPerSec,
        bucketMaxCapacity = rateLimitPerSec * 2,
        window = 1,
        timeUnit = TimeUnit.SECONDS,
    )

    private val rejectedCounter = meterRegistry.counter("payment.rejected", "account", accountName)
    private val poolRejected = meterRegistry.counter("payment.pool.rejected", "account", accountName)
    private val completedSuccess = meterRegistry.counter("payment.completed", "account", accountName, "result", "success")
    private val completedFail = meterRegistry.counter("payment.completed", "account", accountName, "result", "fail")

    init {
        val tags = listOf(Tag.of("account", accountName))
        meterRegistry.gauge("payment.outstanding", tags, available) { (capacity - it.availablePermits()).toDouble() }
        meterRegistry.gauge("payment.pool.active", tags, paymentPool) { it.activeCount.toDouble() }
        meterRegistry.gauge("payment.pool.queued", tags, paymentPool) { it.queue.size.toDouble() }
        meterRegistry.gauge("payment.pool.size", tags, paymentPool) { it.poolSize.toDouble() }
    }

    override fun tryAdmit(deadline: Long, queuedAhead: Int): Admission {
        val now = now()
        val finishAt = expectedFinishAt(queuedAhead, now)
        if (finishAt > deadline || available.availablePermits() <= queuedAhead) {
            val retryAt = (finishAt - (deadline - now)).coerceAtLeast(now + tokenIntervalMillis)
            return Admission(accepted = false, retryAfterTimestamp = retryAt)
        }
        if (!tokenBucket.tick()) {
            return Admission(accepted = false, retryAfterTimestamp = now + tokenIntervalMillis)
        }
        return Admission(accepted = true)
    }

    override fun canMeetDeadline(deadline: Long, queuedAhead: Int): Boolean {
        return expectedFinishAt(queuedAhead) <= deadline
    }

    private fun expectedFinishAt(queuedAhead: Int, now: Long = now()): Long {
        val avgMillis = requestAverageProcessingTime.toMillis().coerceAtLeast(1)
        val ahead = (capacity - available.availablePermits() + queuedAhead).toLong()
        val rateWait = ahead * rateWindow.toMillis() / rateLimitPerSec
        val slotWait = ahead / parallelRequests * avgMillis
        return now + maxOf(rateWait, slotWait) + avgMillis
    }

    private fun reject(paymentId: UUID, reason: String, paymentStartedAt: Long) {
        rejectedCounter.increment()
        val transactionId = UUID.randomUUID()
        paymentESService.update(paymentId) {
            it.logSubmission(success = false, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
            it.logProcessing(false, now(), transactionId, reason = reason)
        }
    }

    override fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        if (!canMeetDeadline(deadline)) {
            reject(paymentId, "Cannot meet deadline", paymentStartedAt)
            return
        }
        if (!available.tryAcquire()) {
            poolRejected.increment()
            reject(paymentId, "Payment capacity exhausted", paymentStartedAt)
            return
        }
        scope.launch {
            try {
                runPayment(paymentId, amount, paymentStartedAt, deadline)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.error("[$accountName] Failed to save payment event for $paymentId", e)
            } finally {
                available.release()
            }
        }
    }

    private suspend fun runPayment(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        if (now() + requestAverageProcessingTime.toMillis() > deadline) {
            reject(paymentId, "Cannot meet deadline", paymentStartedAt)
            return
        }
        logger.trace("[$accountName] Submitting payment request for payment $paymentId")

        val transactionId = UUID.randomUUID()

        paymentESService.update(paymentId) {
            it.logSubmission(success = true, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
        }

        logger.trace("[$accountName] Submit: $paymentId , txId: $transactionId")

        val result = try {
            val request = URI(
                "http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token" +
                    "&accountName=$accountName&transactionId=$transactionId&paymentId=$paymentId&amount=$amount"
            )
            withContext(Dispatchers.Default) { httpExecutor.execute(request, deadline) }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.error("[$accountName] Payment failed for txId: $transactionId, payment: $paymentId", e)
            PaymentHttpResult(false, e.message)
        }
        paymentESService.update(paymentId) {
            it.logProcessing(result.success, now(), transactionId, reason = result.reason)
        }
        (if (result.success) completedSuccess else completedFail).increment()
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

}

public fun now() = System.currentTimeMillis()
