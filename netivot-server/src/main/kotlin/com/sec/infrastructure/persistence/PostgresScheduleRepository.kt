package com.sec.infrastructure.persistence

import com.sec.domain.port.ScheduleRepository
import com.sec.domain.port.WorkflowSchedule
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import java.sql.ResultSet
import java.sql.Timestamp
import java.time.Instant
import java.util.UUID
import javax.sql.DataSource

class PostgresScheduleRepository(
    private val dataSource: DataSource,
    private val json: Json = Json { ignoreUnknownKeys = true }
) : ScheduleRepository {

    override suspend fun create(schedule: WorkflowSchedule): WorkflowSchedule = withContext(Dispatchers.IO) {
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                """
                INSERT INTO workflow_schedules (
                    id, tenant_id, workflow_name, cron_expression, timezone,
                    payload_template_json, enabled, next_run_at, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?::jsonb, ?, ?, ?, ?)
                """.trimIndent()
            ).use { ps ->
                ps.setObject(1, schedule.id)
                ps.setString(2, schedule.tenantId)
                ps.setString(3, schedule.workflowName)
                ps.setString(4, schedule.cronExpression)
                ps.setString(5, schedule.timezone)
                ps.setString(6, json.encodeToString(JsonObject.serializer(), schedule.payloadTemplate))
                ps.setBoolean(7, schedule.enabled)
                ps.setTimestamp(8, Timestamp.from(schedule.nextRunAt))
                ps.setTimestamp(9, Timestamp.from(schedule.createdAt))
                ps.setTimestamp(10, Timestamp.from(schedule.updatedAt))
                ps.executeUpdate()
            }
        }
        schedule
    }

    override suspend fun findById(id: UUID, tenantId: String): WorkflowSchedule? = withContext(Dispatchers.IO) {
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                """
                SELECT id, tenant_id, workflow_name, cron_expression, timezone,
                       payload_template_json::text AS payload_text, enabled,
                       next_run_at, last_run_at, last_execution_id, created_at, updated_at
                FROM workflow_schedules
                WHERE id = ? AND tenant_id = ?
                """.trimIndent()
            ).use { ps ->
                ps.setObject(1, id)
                ps.setString(2, tenantId)
                ps.executeQuery().use { rs -> if (rs.next()) rs.toSchedule() else null }
            }
        }
    }

    override suspend fun listByTenant(tenantId: String): List<WorkflowSchedule> = withContext(Dispatchers.IO) {
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                """
                SELECT id, tenant_id, workflow_name, cron_expression, timezone,
                       payload_template_json::text AS payload_text, enabled,
                       next_run_at, last_run_at, last_execution_id, created_at, updated_at
                FROM workflow_schedules
                WHERE tenant_id = ?
                ORDER BY created_at DESC
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, tenantId)
                ps.executeQuery().use { rs ->
                    val list = mutableListOf<WorkflowSchedule>()
                    while (rs.next()) list.add(rs.toSchedule())
                    list
                }
            }
        }
    }

    override suspend fun setEnabled(id: UUID, tenantId: String, enabled: Boolean): WorkflowSchedule? =
        withContext(Dispatchers.IO) {
            dataSource.connection.use { conn ->
                conn.prepareStatement(
                    """
                    UPDATE workflow_schedules
                    SET enabled = ?, updated_at = NOW()
                    WHERE id = ? AND tenant_id = ?
                    RETURNING id, tenant_id, workflow_name, cron_expression, timezone,
                              payload_template_json::text AS payload_text, enabled,
                              next_run_at, last_run_at, last_execution_id, created_at, updated_at
                    """.trimIndent()
                ).use { ps ->
                    ps.setBoolean(1, enabled)
                    ps.setObject(2, id)
                    ps.setString(3, tenantId)
                    ps.executeQuery().use { rs -> if (rs.next()) rs.toSchedule() else null }
                }
            }
        }

    override suspend fun delete(id: UUID, tenantId: String): Boolean = withContext(Dispatchers.IO) {
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                "DELETE FROM workflow_schedules WHERE id = ? AND tenant_id = ?"
            ).use { ps ->
                ps.setObject(1, id)
                ps.setString(2, tenantId)
                ps.executeUpdate() > 0
            }
        }
    }

    override suspend fun claimDueSchedules(limit: Int): List<WorkflowSchedule> = withContext(Dispatchers.IO) {
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                """
                UPDATE workflow_schedules
                SET updated_at = NOW()
                WHERE id IN (
                    SELECT id FROM workflow_schedules
                    WHERE enabled = TRUE AND next_run_at <= NOW()
                    ORDER BY next_run_at ASC
                    FOR UPDATE SKIP LOCKED
                    LIMIT ?
                )
                RETURNING id, tenant_id, workflow_name, cron_expression, timezone,
                          payload_template_json::text AS payload_text, enabled,
                          next_run_at, last_run_at, last_execution_id, created_at, updated_at
                """.trimIndent()
            ).use { ps ->
                ps.setInt(1, limit.coerceIn(1, 100))
                ps.executeQuery().use { rs ->
                    val list = mutableListOf<WorkflowSchedule>()
                    while (rs.next()) list.add(rs.toSchedule())
                    list
                }
            }
        }
    }

    override suspend fun markTriggered(id: UUID, executionId: UUID, triggeredAt: Instant, nextRunAt: Instant) {
        withContext(Dispatchers.IO) {
            dataSource.connection.use { conn ->
                conn.prepareStatement(
                    """
                    UPDATE workflow_schedules
                    SET last_run_at = ?, last_execution_id = ?, next_run_at = ?, updated_at = NOW()
                    WHERE id = ?
                    """.trimIndent()
                ).use { ps ->
                    ps.setTimestamp(1, Timestamp.from(triggeredAt))
                    ps.setObject(2, executionId)
                    ps.setTimestamp(3, Timestamp.from(nextRunAt))
                    ps.setObject(4, id)
                    ps.executeUpdate()
                }
            }
        }
    }

    private fun ResultSet.toSchedule(): WorkflowSchedule {
        val rawPayload = getString("payload_text") ?: "{}"
        val payloadObj = runCatching {
            json.decodeFromString(JsonObject.serializer(), rawPayload)
        }.getOrElse { JsonObject(emptyMap()) }
        return WorkflowSchedule(
            id = getObject("id", UUID::class.java),
            tenantId = getString("tenant_id"),
            workflowName = getString("workflow_name"),
            cronExpression = getString("cron_expression"),
            timezone = getString("timezone"),
            payloadTemplate = payloadObj,
            enabled = getBoolean("enabled"),
            nextRunAt = getTimestamp("next_run_at").toInstant(),
            lastRunAt = getTimestamp("last_run_at")?.toInstant(),
            lastExecutionId = getObject("last_execution_id", UUID::class.java),
            createdAt = getTimestamp("created_at").toInstant(),
            updatedAt = getTimestamp("updated_at").toInstant()
        )
    }
}
