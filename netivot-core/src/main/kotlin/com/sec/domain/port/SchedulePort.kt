package com.sec.domain.port

import com.sec.domain.model.UuidV7
import kotlinx.serialization.json.JsonObject
import java.time.Instant
import java.util.UUID

data class WorkflowSchedule(
    val id: UUID = UuidV7.generate(),
    val tenantId: String = "default",
    val workflowName: String,
    val cronExpression: String,
    val timezone: String = "UTC",
    val payloadTemplate: JsonObject = JsonObject(emptyMap()),
    val enabled: Boolean = true,
    val nextRunAt: Instant,
    val lastRunAt: Instant? = null,
    val lastExecutionId: UUID? = null,
    val createdAt: Instant = Instant.now(),
    val updatedAt: Instant = Instant.now()
)

interface ScheduleRepository {
    suspend fun create(schedule: WorkflowSchedule): WorkflowSchedule
    suspend fun findById(id: UUID, tenantId: String): WorkflowSchedule?
    suspend fun listByTenant(tenantId: String): List<WorkflowSchedule>
    suspend fun setEnabled(id: UUID, tenantId: String, enabled: Boolean): WorkflowSchedule?
    suspend fun delete(id: UUID, tenantId: String): Boolean
    suspend fun claimDueSchedules(limit: Int = 20): List<WorkflowSchedule>
    suspend fun markTriggered(id: UUID, executionId: UUID, triggeredAt: Instant, nextRunAt: Instant)
}
