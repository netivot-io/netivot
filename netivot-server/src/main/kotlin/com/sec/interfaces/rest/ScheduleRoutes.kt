package com.sec.interfaces.rest

import com.sec.application.usecase.StartWorkflowUseCase
import com.sec.domain.engine.CronExpressionParser
import com.sec.domain.model.TenantSlug
import com.sec.domain.port.DefinitionRepository
import com.sec.domain.port.ScheduleRepository
import com.sec.domain.port.WorkflowSchedule
import com.sec.infrastructure.security.AuthPrincipalKey
import com.sec.infrastructure.security.SecRole
import io.ktor.http.HttpStatusCode
import io.ktor.server.request.header
import io.ktor.server.request.receiveText
import io.ktor.server.response.respond
import io.ktor.server.routing.Route
import io.ktor.server.routing.delete
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import io.ktor.server.routing.route
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import java.time.Instant
import java.util.UUID

@Serializable
data class CreateScheduleRequest(
    @SerialName("workflow_name") val workflowName: String,
    @SerialName("cron_expression") val cronExpression: String,
    val timezone: String = "UTC",
    @SerialName("payload_template") val payloadTemplate: JsonObject = JsonObject(emptyMap()),
    val enabled: Boolean = true
)

@Serializable
data class ScheduleResponse(
    val id: String,
    @SerialName("tenant_id") val tenantId: String,
    @SerialName("workflow_name") val workflowName: String,
    @SerialName("cron_expression") val cronExpression: String,
    val timezone: String,
    @SerialName("payload_template") val payloadTemplate: JsonObject,
    val enabled: Boolean,
    @SerialName("next_run_at") val nextRunAt: String,
    @SerialName("last_run_at") val lastRunAt: String? = null,
    @SerialName("last_execution_id") val lastExecutionId: String? = null,
    @SerialName("created_at") val createdAt: String
)

private fun WorkflowSchedule.toResponse(): ScheduleResponse = ScheduleResponse(
    id = id.toString(),
    tenantId = tenantId,
    workflowName = workflowName,
    cronExpression = cronExpression,
    timezone = timezone,
    payloadTemplate = payloadTemplate,
    enabled = enabled,
    nextRunAt = nextRunAt.toString(),
    lastRunAt = lastRunAt?.toString(),
    lastExecutionId = lastExecutionId?.toString(),
    createdAt = createdAt.toString()
)

fun Route.scheduleRoutes(
    scheduleRepository: ScheduleRepository,
    definitionRepository: DefinitionRepository,
    startWorkflowUseCase: StartWorkflowUseCase,
    json: Json = Json { ignoreUnknownKeys = true }
) {
    route("/v1/schedules") {
        get {
            val principal = call.attributes.getOrNull(AuthPrincipalKey)
            val headerTenant = call.request.header("X-Tenant-Id")?.takeIf { it.isNotBlank() }
            if (principal != null && headerTenant != null && headerTenant != principal.tenantId && SecRole.SEC_ADMIN !in principal.roles) {
                throw SecurityException("Cross-tenant schedule listing denied")
            }
            val tenantId = TenantSlug.validate(headerTenant ?: principal?.tenantId ?: "default")
            val items = scheduleRepository.listByTenant(tenantId).map { it.toResponse() }
            call.respond(HttpStatusCode.OK, items)
        }

        post {
            val principal = call.attributes.getOrNull(AuthPrincipalKey)
            if (principal != null && SecRole.SEC_EXECUTOR !in principal.roles && SecRole.SEC_ADMIN !in principal.roles) {
                throw SecurityException("SEC_EXECUTOR or SEC_ADMIN role required")
            }
            val headerTenant = call.request.header("X-Tenant-Id")?.takeIf { it.isNotBlank() }
            if (principal != null && headerTenant != null && headerTenant != principal.tenantId && SecRole.SEC_ADMIN !in principal.roles) {
                throw SecurityException("Cross-tenant schedule creation denied")
            }
            val tenantId = TenantSlug.validate(headerTenant ?: principal?.tenantId ?: "default")
            val req = json.decodeFromString(CreateScheduleRequest.serializer(), call.receiveText())

            definitionRepository.findLatest(req.workflowName)
                ?: throw IllegalArgumentException("Workflow '${req.workflowName}' not found")

            val parser = CronExpressionParser(req.cronExpression)
            val now = Instant.now()
            val nextRun = parser.nextRunAfter(now, req.timezone)
            val created = scheduleRepository.create(
                WorkflowSchedule(
                    tenantId = tenantId,
                    workflowName = req.workflowName,
                    cronExpression = req.cronExpression.trim(),
                    timezone = req.timezone,
                    payloadTemplate = req.payloadTemplate,
                    enabled = req.enabled,
                    nextRunAt = nextRun,
                    createdAt = now,
                    updatedAt = now
                )
            )
            call.respond(HttpStatusCode.Created, created.toResponse())
        }

        post("/{scheduleId}/pause") {
            val principal = call.attributes.getOrNull(AuthPrincipalKey)
            if (principal != null && SecRole.SEC_EXECUTOR !in principal.roles && SecRole.SEC_ADMIN !in principal.roles) {
                throw SecurityException("SEC_EXECUTOR or SEC_ADMIN role required")
            }
            val tenantId = TenantSlug.validate(call.request.header("X-Tenant-Id") ?: principal?.tenantId ?: "default")
            val scheduleId = UUID.fromString(call.parameters["scheduleId"] ?: throw IllegalArgumentException("Missing scheduleId"))
            val updated = scheduleRepository.setEnabled(scheduleId, tenantId, false)
                ?: return@post call.respond(HttpStatusCode.NotFound, mapOf("error" to "NOT_FOUND"))
            call.respond(HttpStatusCode.OK, updated.toResponse())
        }

        post("/{scheduleId}/resume") {
            val principal = call.attributes.getOrNull(AuthPrincipalKey)
            if (principal != null && SecRole.SEC_EXECUTOR !in principal.roles && SecRole.SEC_ADMIN !in principal.roles) {
                throw SecurityException("SEC_EXECUTOR or SEC_ADMIN role required")
            }
            val tenantId = TenantSlug.validate(call.request.header("X-Tenant-Id") ?: principal?.tenantId ?: "default")
            val scheduleId = UUID.fromString(call.parameters["scheduleId"] ?: throw IllegalArgumentException("Missing scheduleId"))
            val updated = scheduleRepository.setEnabled(scheduleId, tenantId, true)
                ?: return@post call.respond(HttpStatusCode.NotFound, mapOf("error" to "NOT_FOUND"))
            call.respond(HttpStatusCode.OK, updated.toResponse())
        }

        post("/{scheduleId}/trigger") {
            val principal = call.attributes.getOrNull(AuthPrincipalKey)
            if (principal != null && SecRole.SEC_EXECUTOR !in principal.roles && SecRole.SEC_ADMIN !in principal.roles) {
                throw SecurityException("SEC_EXECUTOR or SEC_ADMIN role required")
            }
            val tenantId = TenantSlug.validate(call.request.header("X-Tenant-Id") ?: principal?.tenantId ?: "default")
            val scheduleId = UUID.fromString(call.parameters["scheduleId"] ?: throw IllegalArgumentException("Missing scheduleId"))
            val schedule = scheduleRepository.findById(scheduleId, tenantId)
                ?: return@post call.respond(HttpStatusCode.NotFound, mapOf("error" to "NOT_FOUND"))
            val now = Instant.now()
            val result = startWorkflowUseCase.execute(
                workflowName = schedule.workflowName,
                idempotencyKey = "manual-sched:$scheduleId:${now.toEpochMilli()}",
                correlationId = "sched-$scheduleId-${now.toEpochMilli()}",
                initialPayload = schedule.payloadTemplate,
                traceId = UUID.randomUUID().toString(),
                tenantId = tenantId
            )
            call.respond(HttpStatusCode.Accepted, result.execution.toSnapshotResponse())
        }

        delete("/{scheduleId}") {
            val principal = call.attributes.getOrNull(AuthPrincipalKey)
            if (principal != null && SecRole.SEC_ADMIN !in principal.roles) {
                throw SecurityException("SEC_ADMIN role required")
            }
            val tenantId = TenantSlug.validate(call.request.header("X-Tenant-Id") ?: principal?.tenantId ?: "default")
            val scheduleId = UUID.fromString(call.parameters["scheduleId"] ?: throw IllegalArgumentException("Missing scheduleId"))
            val deleted = scheduleRepository.delete(scheduleId, tenantId)
            if (!deleted) return@delete call.respond(HttpStatusCode.NotFound, mapOf("error" to "NOT_FOUND"))
            call.respond(HttpStatusCode.NoContent)
        }
    }
}
