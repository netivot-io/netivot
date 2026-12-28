package com.sec.domain.engine

import com.sec.application.usecase.ResumeAsyncWorkflowUseCase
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
import com.sec.domain.port.BufferedMessage
import com.sec.domain.port.DefinitionRepository
import com.sec.domain.port.ExecutionRepository
import com.sec.domain.port.MessageBufferPort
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

class MessageBufferingAndBoundaryTest {

    private class InMemoryMessageBuffer : MessageBufferPort {
        val items = mutableListOf<BufferedMessage>()

        override suspend fun buffer(
            tenantId: String,
            correlationId: String,
            eventName: String,
            payload: JsonObject,
            idempotencyKey: String?,
            ttlMs: Long
        ): BufferedMessage {
            if (idempotencyKey != null) {
                items.firstOrNull {
                    it.tenantId == tenantId && it.correlationId == correlationId && it.idempotencyKey == idempotencyKey
                }?.let { return it }
            }
            val msg = BufferedMessage(
                tenantId = tenantId,
                correlationId = correlationId,
                eventName = eventName,
                payload = payload,
                idempotencyKey = idempotencyKey,
                expiresAt = Instant.now().plusMillis(ttlMs)
            )
            items.add(msg)
            return msg
        }

        override suspend fun consumeNext(tenantId: String, correlationId: String): BufferedMessage? {
            val now = Instant.now()
            val idx = items.indexOfFirst {
                it.tenantId == tenantId &&
                    it.correlationId == correlationId &&
                    it.consumedAt == null &&
                    it.expiresAt.isAfter(now)
            }
            if (idx < 0) return null
            val updated = items[idx].copy(consumedAt = now)
            items[idx] = updated
            return updated
        }
    }

    private class InMemoryExecRepo : ExecutionRepository {
        val store = linkedMapOf<UUID, Execution>()
        val events = mutableListOf<ExecutionEvent>()
        val idem = mutableSetOf<String>()

        override suspend fun create(execution: Execution, initialEvent: ExecutionEvent): Execution {
            store[execution.id] = execution
            events.add(initialEvent)
            return execution
        }

        override suspend fun findById(id: UUID): Execution? = store[id]
        override suspend fun findByIdempotencyKey(tenantId: String, idempotencyKey: String): Execution? = null
        override suspend fun findByCorrelationId(correlationId: String): Execution? =
            store.values.firstOrNull { it.correlationId == correlationId }
        override suspend fun findByCorrelationId(tenantId: String, correlationId: String): Execution? =
            store.values.firstOrNull { it.tenantId == tenantId && it.correlationId == correlationId }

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

        override suspend fun findCompletedStepsDescending(executionId: UUID): List<ExecutionEvent> =
            events.filter { it.executionId == executionId && it.eventType == EventType.STEP_OK }.reversed()

        override suspend fun hasResumeIdempotency(idempotencyKey: String, executionId: UUID, tenantId: String): Boolean =
            idem.contains("$tenantId:$executionId:$idempotencyKey")

        override suspend fun resumeWithIdempotency(
            execution: Execution,
            stateName: String,
            payload: JsonObject,
            idempotencyKey: String?
        ): Execution? {
            if (!idempotencyKey.isNullOrBlank()) {
                val added = idem.add("${execution.tenantId}:${execution.id}:$idempotencyKey")
                if (!added) return null
            }
            return updateAndAppendEvent(execution, stateName, EventType.ASYNC_RESUMED, payload)
        }

        override suspend fun claimExpiredExecutions(limit: Int): List<Execution> = emptyList()
        override suspend fun claimStuckExecutions(staleThresholdMs: Long, limit: Int): List<Execution> = emptyList()
        override suspend fun listExecutions(
            status: ExecutionStatus?,
            workflowName: String?,
            tenantId: String?,
            query: String?,
            limit: Int,
            offset: Int,
            cursorCreatedAt: Instant?,
            cursorId: UUID?
        ): List<Execution> = emptyList()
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
    fun `YamlWorkflowLoader parses retry_policy and boundary_events and GraphValidator rejects invalid targets`() {
        val loader = YamlWorkflowLoader()
        val validYaml = """
            name: boundary-retry-demo
            version: "1.0.0"
            initial_state: STEP_1
            boundary_events:
              - event: CANCEL_REQUESTED
                target: CANCELLED_END
                interrupting: true
            states:
              STEP_1:
                type: task
                action:
                  method: POST
                  url: https://example.com/step1
                  retry_policy:
                    max_attempts: 4
                    initial_backoff_ms: 50
                    backoff_multiplier: 2.0
                    max_backoff_ms: 500
                    jitter_factor: 0.1
                    retry_on_statuses: [429, 503]
                    non_retryable_statuses: [400, 422]
                transitions:
                  - target: WAIT_STEP
              WAIT_STEP:
                type: async_wait
                timeout_ms: 30000
                boundary_events:
                  - event: FRAUD_UPDATE
                    target: WAIT_STEP
                    interrupting: false
                transitions:
                  - condition: "payload.event == 'DONE'"
                    target: DONE_END
                  - target: COMPENSATE
              CANCELLED_END:
                type: end
                terminal_status: FAILED
              DONE_END:
                type: end
                terminal_status: COMPLETED
        """.trimIndent()

        val def = loader.parseAndValidate(validYaml)
        val policy = def.states["STEP_1"]?.action?.retryPolicy
        assertNotNull(policy)
        assertEquals(4, policy?.maxAttempts)
        assertEquals(setOf(400, 422), policy?.nonRetryableStatuses)
        assertEquals(1, def.boundaryEvents.size)
        assertEquals("CANCEL_REQUESTED", def.boundaryEvents.first().event)

        val mermaid = MermaidRenderer.render(def)
        assertTrue(mermaid.contains("FRAUD_UPDATE"))

        val invalidYaml = validYaml.replace("target: CANCELLED_END", "target: DOES_NOT_EXIST")
        assertThrows(WorkflowValidationException::class.java) {
            loader.parseAndValidate(invalidYaml)
        }
    }

    @Test
    fun `early callback during RUNNING is buffered and consumed automatically upon entering async_wait`() = runBlocking {
        val loader = YamlWorkflowLoader()
        val def = loader.parseAndValidate(
            """
            name: early-callback-demo
            version: "1.0.0"
            initial_state: WAIT_CALLBACK
            states:
              WAIT_CALLBACK:
                type: async_wait
                timeout_ms: 10000
                action:
                  method: POST
                  url: https://example.com/dispatch
                transitions:
                  - condition: "payload.event == 'CONFIRMED'"
                    target: DONE_END
                  - target: COMPENSATE
              DONE_END:
                type: end
                terminal_status: COMPLETED
            """.trimIndent()
        )

        val execRepo = InMemoryExecRepo()
        val buffer = InMemoryMessageBuffer()
        val exec = Execution(
            id = UuidV7.generate(),
            workflowName = def.name,
            workflowVersion = def.version,
            idempotencyKey = "idem-1",
            correlationId = "corr-early-1",
            currentState = "WAIT_CALLBACK",
            status = ExecutionStatus.RUNNING,
            contextData = buildJsonObject { put("amount", JsonPrimitive(100)) },
            createdAt = Instant.now(),
            updatedAt = Instant.now()
        )
        execRepo.create(
            exec,
            ExecutionEvent(
                id = UuidV7.generate(),
                executionId = exec.id,
                sequenceNum = 1,
                stateName = "WAIT_CALLBACK",
                eventType = EventType.WORKFLOW_STARTED,
                payload = exec.contextData,
                createdAt = Instant.now()
            )
        )

        val dispatcher = object : ActionDispatcherPort {
            override suspend fun dispatch(
                action: ActionSpec,
                executionId: UUID,
                idempotencyKey: String,
                traceId: String?,
                payload: JsonObject,
                fencingToken: Long?
            ): ActionResult = ActionResult.Success(200, buildJsonObject { put("dispatched", JsonPrimitive(true)) })
        }
        val cond = ConditionEvaluator()
        val comp = CompensationEngine(execRepo, dispatcher)
        val engine = SagaEngine(execRepo, dispatcher, cond, comp, messageBufferPort = buffer)
        val resumeUseCase = ResumeAsyncWorkflowUseCase(InMemoryDefRepo(def), execRepo, engine, messageBufferPort = buffer)

        // Callback arrives BEFORE engine enters WAITING_ASYNC
        val bufferedReturn = resumeUseCase.execute(
            correlationId = "corr-early-1",
            event = "CONFIRMED",
            data = buildJsonObject { put("e2e", JsonPrimitive("E2E-99")) },
            idempotencyKey = "idem-cb-1"
        )
        assertEquals(ExecutionStatus.RUNNING, bufferedReturn.status)
        assertEquals(1, buffer.items.size)

        // Engine now runs WAIT_CALLBACK -> drains buffer -> finishes COMPLETED!
        val finalExec = engine.runFromCurrentState(exec, def)
        assertEquals(ExecutionStatus.COMPLETED, finalExec.status)
        assertEquals("DONE_END", finalExec.currentState)
        assertEquals(JsonPrimitive("E2E-99"), finalExec.contextData["e2e"])
    }

    @Test
    fun `interrupting and non-interrupting boundary events route as declared`() = runBlocking {
        val loader = YamlWorkflowLoader()
        val def = loader.parseAndValidate(
            """
            name: boundary-runtime-demo
            version: "1.0.0"
            initial_state: WAIT_APPROVAL
            boundary_events:
              - event: CANCEL_REQUESTED
                target: CANCELLED_END
                interrupting: true
            states:
              WAIT_APPROVAL:
                type: async_wait
                timeout_ms: 60000
                boundary_events:
                  - event: NOTE_ADDED
                    target: WAIT_APPROVAL
                    interrupting: false
                transitions:
                  - condition: "payload.event == 'APPROVED'"
                    target: DONE_END
                  - target: COMPENSATE
              CANCELLED_END:
                type: end
                terminal_status: FAILED
              DONE_END:
                type: end
                terminal_status: COMPLETED
            """.trimIndent()
        )

        val execRepo = InMemoryExecRepo()
        val waitingExec = Execution(
            id = UuidV7.generate(),
            workflowName = def.name,
            workflowVersion = def.version,
            idempotencyKey = "idem-b1",
            correlationId = "corr-b1",
            currentState = "WAIT_APPROVAL",
            status = ExecutionStatus.WAITING_ASYNC,
            timeoutAt = Instant.now().plusSeconds(60),
            contextData = JsonObject(emptyMap()),
            createdAt = Instant.now(),
            updatedAt = Instant.now()
        )
        execRepo.create(
            waitingExec,
            ExecutionEvent(
                id = UuidV7.generate(),
                executionId = waitingExec.id,
                sequenceNum = 1,
                stateName = "WAIT_APPROVAL",
                eventType = EventType.ASYNC_WAITING,
                payload = JsonObject(emptyMap()),
                createdAt = Instant.now()
            )
        )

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
        val cond = ConditionEvaluator()
        val comp = CompensationEngine(execRepo, dispatcher)
        val engine = SagaEngine(execRepo, dispatcher, cond, comp)

        // 1. Non-interrupting boundary event preserves WAITING_ASYNC and merges note
        val afterNote = engine.resume(
            waitingExec,
            def,
            "NOTE_ADDED",
            buildJsonObject { put("reviewer_note", JsonPrimitive("checking docs")) },
            idempotencyKey = "idem-note"
        )
        assertEquals(ExecutionStatus.WAITING_ASYNC, afterNote.status)
        assertEquals("WAIT_APPROVAL", afterNote.currentState)
        assertEquals(JsonPrimitive("checking docs"), afterNote.contextData["reviewer_note"])

        // 2. Interrupting workflow-level boundary event routes to CANCELLED_END (FAILED)
        val afterCancel = engine.resume(
            afterNote,
            def,
            "CANCEL_REQUESTED",
            buildJsonObject { put("reason", JsonPrimitive("user cancelled")) },
            idempotencyKey = "idem-cancel"
        )
        assertEquals(ExecutionStatus.FAILED, afterCancel.status)
        assertEquals("CANCELLED_END", afterCancel.currentState)
    }
}
