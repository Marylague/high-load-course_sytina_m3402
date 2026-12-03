package ru.quipy.common.utils

import org.slf4j.LoggerFactory

class ExecutorTask(
    private val block: () -> Unit,
) : Runnable {
    override fun run() {
        try {
            block()
        } catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
            logger.error("Payment task interrupted", e)
        } catch (e: Exception) {
            logger.error("Payment task failed unexpectedly", e)
        }
    }

    companion object {
        private val logger = LoggerFactory.getLogger(ExecutorTask::class.java)
    }
}
