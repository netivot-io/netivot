package com.sec.infrastructure.worker

import com.sec.application.usecase.StartWorkflowUseCase
import com.sec.domain.engine.CronExpressionParser
import com.sec.domain.port.ScheduleRepository
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import org.slf4j.LoggerFactory
import java.time.Instant

class ScheduleWorker(
    private val scheduleRepository: ScheduleRepository,
    private val startWorkflowUseCase: StartWorkflowUseCase,
    private val pollIntervalMs: Long = 5_000L
) {
    private val logger = LoggerFactory.getLogger(ScheduleWorker::class.java)
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private var job: Job? = null

    fun start() {
        if (job?.isActive == true) return
        job = scope.launch {
            logger.info("ScheduleWorker started with pollIntervalMs={}", pollIntervalMs)
            while (isActive) {
                try {
                    runOnce()
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    logger.error("ScheduleWorker tick failed: {}", e.message, e)
                }
                delay(pollIntervalMs)
            }
        }
    }

    suspend fun runOnce(): Int {
        val due = scheduleRepository.claimDueSchedules()
        var triggered = 0
        for (schedule in due) {
            try {
                val now = Instant.now()
                val tickKey = "sched:${schedule.id}:${schedule.nextRunAt.epochSecond}"
                val corrId = "sched-${schedule.id}-${schedule.nextRunAt.epochSecond}"
                val exec = startWorkflowUseCase.execute(
                    workflowName = schedule.workflowName,
                    idempotencyKey = tickKey,
                    correlationId = corrId,
                    initialPayload = schedule.payloadTemplate,
                    traceId = java.util.UUID.randomUUID().toString(),
                    tenantId = schedule.tenantId
                ).execution
                val nextRun = CronExpressionParser(schedule.cronExpression)
                    .nextRunAfter(now, schedule.timezone)
                scheduleRepository.markTriggered(schedule.id, exec.id, now, nextRun)
                triggered++
            } catch (e: Exception) {
                logger.error(
                    "Failed to trigger scheduleId={} workflow={}: {}",
                    schedule.id, schedule.workflowName, e.message, e
                )
            }
        }
        return triggered
    }

    fun stop() {
        job?.cancel()
        job = null
    }
}
