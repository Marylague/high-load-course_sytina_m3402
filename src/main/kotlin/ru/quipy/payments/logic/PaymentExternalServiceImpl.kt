package ru.quipy.payments.logic

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Tag
import okhttp3.Request
import okhttp3.RequestBody
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.ExecutorTask
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.common.utils.TokenBucketRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.time.Duration
import java.util.*
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    meterRegistry: MeterRegistry,
    attemptTimeout: Duration = Duration.ofSeconds(1),
) : PaymentExternalSystemAdapter {

    private val rateWindow = Duration.ofSeconds(1)
    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val emptyBody = RequestBody.create(null, ByteArray(0))

        // один блокирующий HTTP занимает поток на averageProcessingTime,
        // одновременно таких вызовов не больше окна и не больше rate * latency
        // запас берем на запись событий и паузу ретрая, чтобы окно провайдера не простаивало
        fun blockingPoolSize(parallelRequests: Int, rateLimitPerSec: Int, averageMillis: Long): Int {
            val latencyMillis = averageMillis.coerceAtLeast(1)
            val byRate = rateLimitPerSec.toDouble() * latencyMillis / 1000.0
            val inFlight = minOf(parallelRequests.toDouble(), byRate).toInt().coerceAtLeast(1)
            val spare = (inFlight / 4).coerceAtLeast(4)
            return inFlight + spare
        }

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

    private val httpExecutor = PaymentHttpExecutor(properties, attemptTimeout, meterRegistry)

    private val poolSize = blockingPoolSize(parallelRequests, rateLimitPerSec, requestAverageProcessingTime.toMillis())
    private val paymentPool = ThreadPoolExecutor(
        poolSize,
        poolSize,
        0L,
        TimeUnit.MILLISECONDS,
        LinkedBlockingQueue(paymentQueueCapacity(parallelRequests, rateLimitPerSec, requestAverageProcessingTime.toMillis())),
        NamedThreadFactory("payment-http-$accountName"),
        ThreadPoolExecutor.AbortPolicy(),
    )

    // на входе ведро токенов, за секунду наливаем rateLimitPerSec токенов, сам бакет в 2 раза больше
    // из-за него копим неиспользованные разрешения и отдаем на всплеске, неблокирующий берем
    private val tokenIntervalMillis = (rateWindow.toMillis() / rateLimitPerSec.coerceAtLeast(1)).coerceAtLeast(1)
    private val tokenBucket = TokenBucketRateLimiter(
        rate = rateLimitPerSec,
        bucketMaxCapacity = rateLimitPerSec * 2, // берем *2 для запаса на одну пустую секунду
        // получается, что то, что не потратили останется, а след долив поднимет до двух норм и
        // это все мы отдадим на всплеск
        window = 1,
        timeUnit = TimeUnit.SECONDS,
    )

    private val rejectedCounter = meterRegistry.counter("payment.rejected", "account", accountName)
    private val poolRejected = meterRegistry.counter("payment.pool.rejected", "account", accountName)
    private val completedSuccess = meterRegistry.counter("payment.completed", "account", accountName, "result", "success")
    private val completedFail = meterRegistry.counter("payment.completed", "account", accountName, "result", "fail")

    init {
        paymentPool.prestartAllCoreThreads()
        val tags = listOf(Tag.of("account", accountName))
        meterRegistry.gauge("payment.pool.active", tags, paymentPool) { it.activeCount.toDouble() }
        meterRegistry.gauge("payment.pool.queued", tags, paymentPool) { it.queue.size.toDouble() }
        meterRegistry.gauge("payment.pool.size", tags, paymentPool) { it.poolSize.toDouble() }
    }

    // если не успеем до дд - 429 и retry-after
    // если успели, но нет токена - 429 и повтор через интервал одного токена
    // в ином случае пускаем, все ок
    override fun tryAdmit(deadline: Long, queuedAhead: Int): Admission {
        val now = now()
        val finishAt = expectedFinishAt(queuedAhead, now)
        if (finishAt > deadline) {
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
        // новый запрос встанет за всем, что уже в пуле аккаунта, и за тем, что ещё не передали из OrderPayer
        val ahead = (paymentPool.queue.size + paymentPool.activeCount + queuedAhead).toLong()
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
        try {
            paymentPool.execute(ExecutorTask {
                runPayment(paymentId, amount, paymentStartedAt, deadline)
            })
        } catch (e: RejectedExecutionException) {
            poolRejected.increment()
            logger.error("[$accountName] Payment pool rejected payment $paymentId", e)
            reject(paymentId, "Payment pool queue is full", paymentStartedAt)
        }
    }

    private fun runPayment(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        if (now() + requestAverageProcessingTime.toMillis() > deadline) {
            reject(paymentId, "Cannot meet deadline", paymentStartedAt)
            return
        }
        logger.warn("[$accountName] Submitting payment request for payment $paymentId")

        val transactionId = UUID.randomUUID()

        // Вне зависимости от исхода оплаты важно отметить что она была отправлена.
        // Это требуется сделать ВО ВСЕХ СЛУЧАЯХ, поскольку эта информация используется сервисом тестирования.
        paymentESService.update(paymentId) {
            it.logSubmission(success = true, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
        }

        logger.info("[$accountName] Submit: $paymentId , txId: $transactionId")

        try {
            val request = Request.Builder().run {
                url("http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=$transactionId&paymentId=$paymentId&amount=$amount")
                post(emptyBody)
            }.build()

            val result = httpExecutor.execute(request, deadline)
            val success = result.success
            val reason = result.reason

            (if (success) completedSuccess else completedFail).increment()
            paymentESService.update(paymentId) {
                it.logProcessing(success, now(), transactionId, reason = reason)
            }
        } catch (e: Exception) {
            if (e is InterruptedException) Thread.currentThread().interrupt()
            completedFail.increment()
            logger.error("[$accountName] Payment failed for txId: $transactionId, payment: $paymentId", e)
            paymentESService.update(paymentId) {
                it.logProcessing(false, now(), transactionId, reason = e.message)
            }
        }
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

}

public fun now() = System.currentTimeMillis()