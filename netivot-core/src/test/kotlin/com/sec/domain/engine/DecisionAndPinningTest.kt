package com.sec.domain.engine

import com.sec.application.usecase.StartWorkflowUseCase
import com.sec.domain.model.ActionSpec
import com.sec.domain.model.EventType
import com.sec.domain.model.Execution
import com.sec.domain.model.ExecutionEvent
import com.sec.domain.model.ExecutionStatus
import com.sec.domain.model.UuidV7
import com.sec.domain.model.WorkflowDefinition
import com.sec.domain.model.WorkflowValidationException
import com.sec.domain.port.ActionDispatcherPort
import com.sec.domain.port.ActionResult
import com.sec.domain.port.DefinitionRepository
import com.sec.domain.port.ExecutionRepository
import com.sec.infrastructure.yaml.YamlWorkflowLoader
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.UUID

class DecisionAndPinningTest {

    private class InMemoryExecRepo : ExecutionRepository {
        val store = linkedMapOf<UUID, Execution>()
        val events = mutableListOf<ExecutionEvent>()

        override suspend fun create(execution: Execution, initialEvent: ExecutionEvent): Execution {
            store[execution.id] = execution
            events.add(initialEvent)
            return execution
        }

        override suspend fun findById(id: UUID): Execution? = store[id]
        override suspend fun findByIdempotencyKey(tenantId: String, idempotencyKey: String): Execution? =
            store.values.firstOrNull { it.tenantId == tenantId && it.idempotencyKey == idempotencyKey }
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

    private class InMemoryDefRepo(private val def: WorkflowDefinition) : DefinitionRepository {
        override suspend fun upsertAndVerify(definition: WorkflowDefinition) {}
        override suspend fun findByNameAndVersion(name: String, version: String): WorkflowDefinition? =
            if (name == def.name && version == def.version) def else null
        override suspend fun findLatest(name: String): WorkflowDefinition? =
            if (name == def.name) def else null
        override suspend fun findAllLatest(): List<WorkflowDefinition> = listOf(def)
    }

    @Test
    fun `DECISION state evaluates FIRST hit policy and GraphValidator rejects unknown targets`() = runBlocking {
        val loader = YamlWorkflowLoader()
        val yaml = """
            name: pix-limit-decision
            version: "1.0.0"
            initial_state: CHECK_LIMIT
            search_attributes:
              pix_type: "payload.pix_type"
              amount: "payload.amount"
            states:
              CHECK_LIMIT:
                type: decision
                decision:
                  hit_policy: FIRST
                  default_target: AUTO_APPROVE
                  rules:
                    - when: "payload.amount > 1000.0 && payload.period == 'NIGHT'"
                      output_json: '{"risk_tier":"HIGH","requires_2fa":true}'
                      target: MANUAL_REVIEW
                    - when: "payload.amount <= 1000.0"
                      output_json: '{"risk_tier":"LOW","requires_2fa":false}'
                      target: AUTO_APPROVE
              MANUAL_REVIEW:
                type: end
                terminal_status: COMPLETED
              AUTO_APPROVE:
                type: end
                terminal_status: COMPLETED
        """.trimIndent()

        val def = loader.parseAndValidate(yaml)
        assertTrue(MermaidRenderer.render(def).contains("(decision)"))

        val execRepo = InMemoryExecRepo()
        val dispatcher = object : ActionDispatcherPort {
            override suspend fun dispatch(
                action: ActionSpec,
                executionId: UUID,
                idempotencyKey: String,
                traceId: String?,
                payload: JsonObject,
                fencingToken: Long?
            ): ActionResult = ActionResult.Success(200, JsonObject(emptyMap()))
        }
        val engine = SagaEngine(execRepo, dispatcher, ConditionEvaluator(), CompensationEngine(execRepo, dispatcher))
        val startUseCase = StartWorkflowUseCase(InMemoryDefRepo(def), execRepo, engine)

        val result = startUseCase.execute(
            workflowName = def.name,
            idempotencyKey = "idem-dec-1",
            correlationId = "corr-dec-1",
            initialPayload = buildJsonObject {
                put("amount", JsonPrimitive(2500.0))
                put("period", JsonPrimitive("NIGHT"))
                put("pix_type", JsonPrimitive("DICT"))
            },
            traceId = "trace-1"
        )

        assertEquals(ExecutionStatus.COMPLETED, result.execution.status)
        assertEquals("MANUAL_REVIEW", result.execution.currentState)
        assertEquals(JsonPrimitive("HIGH"), result.execution.contextData["risk_tier"])
        assertEquals(def.checksumSha256, result.execution.definitionChecksum)
        assertEquals(JsonPrimitive("DICT"), result.execution.searchAttributes["pix_type"])

        assertThrows(WorkflowValidationException::class.java) {
            loader.parseAndValidate(yaml.replace("target: MANUAL_REVIEW", "target: MISSING_STATE"))
        }
    }

    @Test
    fun `DECISION state supports COLLECT hit policy`() = runBlocking {
        val loader = YamlWorkflowLoader()
        val def = loader.parseAndValidate(
            """
            name: fee-collector
            version: "1.0.0"
            initial_state: CALC_FEES
            states:
              CALC_FEES:
                type: decision
                decision:
                  hit_policy: COLLECT
                  default_target: DONE
                  rules:
                    - when: "payload.amount > 100.0"
                      output_json: '{"fee":"BASE"}'
                    - when: "payload.international == true"
                      output_json: '{"fee":"FX"}'
              DONE:
                type: end
                terminal_status: COMPLETED
            """.trimIndent()
        )
        val execRepo = InMemoryExecRepo()
        val dispatcher = object : ActionDispatcherPort {
            override suspend fun dispatch(
                action: ActionSpec,
                executionId: UUID,
                idempotencyKey: String,
                traceId: String?,
                payload: JsonObject,
                fencingToken: Long?
            ): ActionResult = ActionResult.Success(200, JsonObject(emptyMap()))
        }
        val engine = SagaEngine(execRepo, dispatcher, ConditionEvaluator(), CompensationEngine(execRepo, dispatcher))
        val startUseCase = StartWorkflowUseCase(InMemoryDefRepo(def), execRepo, engine)
        val res = startUseCase.execute(
            workflowName = def.name,
            idempotencyKey = "idem-col-1",
            correlationId = "corr-col-1",
            initialPayload = buildJsonObject {
                put("amount", JsonPrimitive(500.0))
                put("international", JsonPrimitive(true))
            },
            traceId = "trace-2"
        )
        assertEquals(ExecutionStatus.COMPLETED, res.execution.status)
        val results = res.execution.contextData["decision_results"] as JsonArray
        assertEquals(2, results.size)
    }
}
