package com.sec.domain.engine

import com.sec.domain.model.ActionSpec
import com.sec.domain.model.EventType
import com.sec.domain.model.Execution
import com.sec.domain.model.ExecutionEvent
import com.sec.domain.model.ExecutionStatus
import com.sec.domain.model.UuidV7
import com.sec.domain.model.WorkflowValidationException
import com.sec.domain.port.ActionDispatcherPort
import com.sec.domain.port.ActionResult
import com.sec.domain.port.ExecutionRepository
import com.sec.infrastructure.yaml.YamlWorkflowLoader
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.UUID

class ContinueAsNewAndScheduleTest {

    private class InMemoryExecRepo : ExecutionRepository {
        val store = linkedMapOf<UUID, Execution>()
        val events = mutableListOf<ExecutionEvent>()

        override suspend fun create(execution: Execution, initialEvent: ExecutionEvent): Execution {
            store[execution.id] = execution
            events.add(initialEvent)
            return execution
        }

        override suspend fun findById(id: UUID): Execution? = store[id]
        override suspend fun findByIdempotencyKey(tenantId: String, idempotencyKey: String): Execution? = null
        override suspend fun findByCorrelationId(correlationId: String): Execution? = null
        override suspend fun findByCorrelationId(tenantId: String, correlationId: String): Execution? = null
        override suspend fun findEvents(executionId: UUID): List<ExecutionEvent> =
            events.filter { it.executionId == executionId }

        override suspend fun updateAndAppendEvent(
            execution: Execution,
            stateName: String,
            eventType: EventType,
            payload: JsonObject
        ): Execution {
            val updated = execution.copy(version = execution.version + 1)
            store[execution.id] = updated
            events.add(
                ExecutionEvent(
                    id = UuidV7.generate(),
                    executionId = execution.id,
                    sequenceNum = events.size + 1,
                    stateName = stateName,
                    eventType = eventType,
                    payload = payload,
                    createdAt = Instant.now()
                )
            )
            return updated
        }

        override suspend fun findCompletedStepsDescending(executionId: UUID): List<ExecutionEvent> = emptyList()
        override suspend fun hasResumeIdempotency(idempotencyKey: String, executionId: UUID, tenantId: String): Boolean = false
        override suspend fun resumeWithIdempotency(execution: Execution, stateName: String, payload: JsonObject, idempotencyKey: String?): Execution? = null
        override suspend fun claimExpiredExecutions(limit: Int): List<Execution> = emptyList()
        override suspend fun claimStuckExecutions(staleThresholdMs: Long, limit: Int): List<Execution> = emptyList()
        override suspend fun listExecutions(status: ExecutionStatus?, workflowName: String?, tenantId: String?, query: String?, limit: Int, offset: Int, cursorCreatedAt: Instant?, cursorId: UUID?): List<Execution> = emptyList()
        override suspend fun deleteExpiredTerminalExecutions(olderThanDays: Int, batchSize: Int): Int = 0
    }

    @Test
    fun `CronExpressionParser computes next occurrence and rejects invalid syntax`() {
        val parser = CronExpressionParser("0 */2 * * 1-5")
        val base = Instant.parse("2026-12-28T10:15:00Z") // Monday
        val next = parser.nextRunAfter(base, "UTC")
        assertEquals(Instant.parse("2026-12-28T12:00:00Z"), next)

        assertThrows(WorkflowValidationException::class.java) {
            CronExpressionParser("invalid cron")
        }
    }

    @Test
    fun `ConditionEvaluator evaluateValue projects read-only CEL query`() {
        val evaluator = ConditionEvaluator()
        val ctx = buildJsonObject {
            put("amount", JsonPrimitive(250.5))
            put("pix_key", JsonPrimitive("user@example.com"))
        }
        val total = evaluator.evaluateValue("payload.amount * 2.0", ctx)
        assertEquals("501.0", total.toString())
    }

    @Test
    fun `SagaEngine executes continue_as_new and chains executions with carry_over_fields`() = runBlocking {
        val loader = YamlWorkflowLoader()
        val def = loader.parseAndValidate(
            """
            name: recurring-billing
            version: "1.0.0"
            initial_state: CHARGE
            states:
              CHARGE:
                type: task
                action:
                  method: POST
                  url: https://example.com/charge
                transitions:
                  - target: WAIT_NEXT_CYCLE
              WAIT_NEXT_CYCLE:
                type: timer
                duration_ms: 86400000
                on_timeout: ROLLOVER
              ROLLOVER:
                type: continue_as_new
                carry_over_fields:
                  - customer_id
                  - cycle
            """.trimIndent()
        )
        assertTrue(MermaidRenderer.render(def).contains("continue_as_new"))

        val execRepo = InMemoryExecRepo()
        val dispatcher = object : ActionDispatcherPort {
            override suspend fun dispatch(
                action: ActionSpec,
                executionId: UUID,
                idempotencyKey: String,
                traceId: String?,
                payload: JsonObject,
                fencingToken: Long?
            ): ActionResult = ActionResult.Success(200, buildJsonObject { put("charged", JsonPrimitive(true)) })
        }
        val engine = SagaEngine(execRepo, dispatcher, ConditionEvaluator(), CompensationEngine(execRepo, dispatcher))

        val exec1 = Execution(
            id = UuidV7.generate(),
            workflowName = def.name,
            workflowVersion = def.version,
            idempotencyKey = "idem-c1",
            correlationId = "corr-c1",
            currentState = "ROLLOVER",
            status = ExecutionStatus.RUNNING,
            contextData = buildJsonObject {
                put("customer_id", JsonPrimitive("cust-42"))
                put("cycle", JsonPrimitive(2))
                put("ephemeral_secret", JsonPrimitive("drop-me"))
            },
            createdAt = Instant.now(),
            updatedAt = Instant.now()
        )
        execRepo.create(
            exec1,
            ExecutionEvent(
                id = UuidV7.generate(),
                executionId = exec1.id,
                sequenceNum = 1,
                stateName = "ROLLOVER",
                eventType = EventType.WORKFLOW_STARTED,
                payload = exec1.contextData,
                createdAt = Instant.now()
            )
        )

        val completed1 = engine.runFromCurrentState(exec1, def)
        assertEquals(ExecutionStatus.COMPLETED, completed1.status)
        val nextId = completed1.continuedToExecutionId
        assertNotNull(nextId)

        val exec2 = execRepo.findById(nextId!!)
        assertNotNull(exec2)
        assertEquals(exec1.id, exec2?.continuedFromExecutionId)
        assertEquals(ExecutionStatus.WAITING_ASYNC, exec2?.status)
        assertEquals("WAIT_NEXT_CYCLE", exec2?.currentState)
        assertEquals(JsonPrimitive("cust-42"), exec2?.contextData?.get("customer_id"))
        assertEquals(null, exec2?.contextData?.get("ephemeral_secret"))
    }
}
