package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Tag
import io.micrometer.core.instrument.Timer
import java.io.IOException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.time.Duration
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.util.concurrent.atomic.AtomicInteger
import kotlinx.coroutines.delay
import kotlinx.coroutines.future.await
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.withTimeoutOrNull
import ru.quipy.common.utils.SlidingWindowRateLimiter

data class PaymentHttpResult(val success: Boolean, val reason: String? = null)

class PaymentHttpExecutor(
    properties: PaymentAccountProperties,
    attemptTimeout: Duration,
    private val client: HttpClient,
    private val meterRegistry: MeterRegistry,
) {
    init {
        require(attemptTimeout.toMillis() > 0) { "Payment attempt timeout must be positive" }
        require(properties.rateLimitPerSec > 0 && properties.parallelRequests > 0)
    }

    private val mapper = ObjectMapper().registerKotlinModule()
    private val rateLimiter = SlidingWindowRateLimiter(properties.rateLimitPerSec.toLong(), Duration.ofSeconds(1))
    private val intervalNanos = 1_000_000_000L / (properties.rateLimitPerSec - properties.rateLimitPerSec / 20)
    private var nextSendNanos = System.nanoTime()
    private val parallelWindow = Semaphore(properties.parallelRequests)
    private val attemptBudget = Duration.ofMillis(
        minOf(
            attemptTimeout.toMillis().coerceAtLeast(1),
            properties.averageProcessingTime.toMillis().coerceAtLeast(1) * 3,
        )
    )
    private val attemptBudgetMillis = attemptBudget.toMillis()
    private val estimatedAttemptMillis = minOf(properties.averageProcessingTime.toMillis(), attemptBudgetMillis).coerceAtLeast(1)

    private val retryIntervalMillis = (1000L / properties.rateLimitPerSec).coerceAtLeast(1)
    private val accountName = properties.accountName
    private val pending = AtomicInteger()
    private val waiting = AtomicInteger()

    val pendingCount: Int get() = pending.get()
    val waitingCount: Int get() = waiting.get()

    private val outgoing = meterRegistry.counter("payment.outgoing", "account", accountName)
    private val retries = meterRegistry.counter("payment.retries", "account", accountName)
    private val timeouts = meterRegistry.counter("payment.timeouts", "account", accountName)
    private val durations = listOf("success", "failure", "timeout", "io_error").associateWith { outcome ->
        Timer.builder("payment.http.duration")
            .description("Duration of one provider HTTP attempt, including failed and timed out attempts")
            .tags("account", accountName, "outcome", outcome)
            .publishPercentileHistogram()
            .serviceLevelObjectives(*longArrayOf(50, 100, 250, 500, 1000, 2000, 5000, 10000, 15000, 20000, 30000).map(Duration::ofMillis).toTypedArray())
            .register(meterRegistry)
    }

    init {
        val tags = listOf(Tag.of("account", accountName))
        meterRegistry.gauge("payment.pending", tags, pending) { it.get().toDouble() }
        meterRegistry.gauge("payment.waiting", tags, waiting) { it.get().toDouble() }
        meterRegistry.gauge("payment.parallel.available", tags, parallelWindow) { it.availablePermits.toDouble() }
        meterRegistry.gauge("payment.http.timeout.seconds", tags, attemptBudget) { it.toMillis() / 1000.0 }
    }

    suspend fun execute(request: URI, deadline: Long): PaymentHttpResult {
        pending.incrementAndGet()
        try {
            var attempt = 0
            while (attempt < MAX_ATTEMPTS) {
                if (!waitForRateTurn(deadline)) return PaymentHttpResult(false, "Payment deadline exceeded")

                var acquired = false
                val result = try {
                    val slotWait = (deadline - now() - estimatedAttemptMillis).coerceAtLeast(0)
                    acquired = parallelWindow.tryAcquire()
                    if (!acquired) {
                        withTimeoutOrNull(slotWait) {
                            parallelWindow.acquire()
                            acquired = true
                        }
                    }
                    val remaining = deadline - now()
                    if (!acquired || remaining < estimatedAttemptMillis) {
                        return PaymentHttpResult(false, "Deadline exceeded while waiting for parallel slot")
                    }
                    if (!rateLimiter.tick()) continue
                    outgoing.increment()
                    if (attempt > 0) retries.increment()
                    performAttempt(request, minOf(attemptBudgetMillis, remaining))
                } finally {
                    if (acquired) parallelWindow.release()
                }

                if (result.payment.success || !result.retriable || attempt == MAX_ATTEMPTS - 1) return result.payment
                if (result.retryDelayMillis > deadline - now() - estimatedAttemptMillis) return result.payment
                if (result.retryDelayMillis > 0) delay(result.retryDelayMillis)
                attempt++
            }
            error("Attempt loop must return a result")
        } finally {
            pending.decrementAndGet()
        }
    }

    @Synchronized
    private fun reserveDelayMillis(budgetMillis: Long): Long? {
        val nowNanos = System.nanoTime()
        val waitNanos = (nextSendNanos - nowNanos).coerceAtLeast(0)
        val waitMillis = (waitNanos + 999_999) / 1_000_000
        if (waitMillis > budgetMillis) return null
        nextSendNanos = nowNanos + waitNanos + intervalNanos
        return waitMillis
    }

    private suspend fun waitForRateTurn(deadline: Long): Boolean {
        val pause = reserveDelayMillis(deadline - now() - estimatedAttemptMillis) ?: return false
        if (pause == 0L) return true
        waiting.incrementAndGet()
        try {
            delay(pause)
            return deadline - now() >= estimatedAttemptMillis
        } finally {
            waiting.decrementAndGet()
        }
    }

    private suspend fun performAttempt(request: URI, timeoutMillis: Long): AttemptResult {
        val sample = Timer.start(meterRegistry)
        var outcome = "io_error"
        try {
            val call = HttpRequest.newBuilder(request)
                .timeout(Duration.ofMillis(timeoutMillis))
                .POST(HttpRequest.BodyPublishers.noBody())
                .build()
            val response = client.sendAsync(call, HttpResponse.BodyHandlers.ofString()).await()
            val rawBody = response.body()
            val body = try {
                mapper.readValue(rawBody, ExternalSysResponse::class.java)
            } catch (_: Exception) {
                null
            }
            val success = response.statusCode() in 200..299 && body?.result == true
            outcome = if (success) "success" else "failure"
            val transientBody = response.statusCode() == 200 && body?.result == false &&
                (body.message?.contains("Temporary error", ignoreCase = true) == true ||
                    body.message?.contains("Rate limit", ignoreCase = true) == true)
            val retriable = !success && (response.statusCode() == 429 || response.statusCode() in 500..599 || transientBody)
            val delay = when {
                response.statusCode() == 429 -> retryDelay(response.headers().firstValue("Retry-After").orElse(null))
                transientBody -> retryIntervalMillis
                else -> 0L
            }
            return AttemptResult(
                PaymentHttpResult(success, body?.message ?: if (success) null else "HTTP ${response.statusCode()}"),
                retriable, delay
            )
        } catch (e: IOException) {
            val timeout = e is HttpTimeoutException
            outcome = if (timeout) "timeout" else "io_error"
            if (timeout) timeouts.increment()
            return AttemptResult(PaymentHttpResult(false, if (timeout) "Request timeout." else e.message), true, 0)
        } finally {
            sample.stop(durations.getValue(outcome))
        }
    }

    private fun retryDelay(header: String?): Long {
        val value = header?.trim() ?: return retryIntervalMillis
        value.toLongOrNull()?.let {
            return when {
                it < 0 -> retryIntervalMillis
                it >= 1_000_000_000_000L -> (it - now()).coerceAtLeast(0)
                it > Long.MAX_VALUE / 1000 -> Long.MAX_VALUE
                else -> it * 1000
            }
        }
        return try {
            (ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant().toEpochMilli() - now()).coerceAtLeast(0)
        } catch (_: Exception) {
            retryIntervalMillis
        }
    }

    private data class AttemptResult(val payment: PaymentHttpResult, val retriable: Boolean, val retryDelayMillis: Long)

    companion object {
        private const val MAX_ATTEMPTS = 3
    }
}
