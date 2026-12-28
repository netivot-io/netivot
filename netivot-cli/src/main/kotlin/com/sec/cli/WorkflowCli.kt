package com.sec.cli

import com.sec.domain.engine.CompensationEngine
import com.sec.domain.engine.ConditionEvaluator
import com.sec.domain.engine.GraphValidator
import com.sec.domain.engine.MermaidRenderer
import com.sec.domain.engine.SagaEngine
import com.sec.domain.model.ActionSpec
import com.sec.domain.model.EventType
import com.sec.domain.model.Execution
import com.sec.domain.model.ExecutionEvent
import com.sec.domain.model.ExecutionStatus
import com.sec.domain.model.UuidV7
import com.sec.domain.model.WorkflowDefinition
import com.sec.domain.port.ActionDispatcherPort
import com.sec.domain.port.ActionResult
import com.sec.domain.port.ExecutionRepository
import com.sec.infrastructure.yaml.YamlWorkflowLoader
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import java.io.File
import java.time.Instant
import java.util.UUID
import kotlin.system.exitProcess

object WorkflowCli {
    private val conditionEvaluator = ConditionEvaluator()
    private val loader = YamlWorkflowLoader(
        graphValidator = GraphValidator(conditionEvaluator),
        envLookup = { System.getenv(it) ?: "http://placeholder.local" }
    )
    private val json = Json { ignoreUnknownKeys = true }

    fun validatePath(path: String): List<WorkflowDefinition> {
        val target = File(path)
        require(target.exists()) { "Path does not exist: $path" }

        val files = if (target.isDirectory) {
            target.listFiles { f -> f.isFile && (f.name.endsWith(".yml") || f.name.endsWith(".yaml")) }
                ?.sortedBy { it.name }
                ?: emptyList()
        } else {
            listOf(target)
        }
        require(files.isNotEmpty()) { "No YAML workflow files found at: $path" }

        return files.map { file ->
            loader.parseAndValidate(file.readText(Charsets.UTF_8))
        }
    }

    fun toMermaid(definition: WorkflowDefinition): String = MermaidRenderer.render(definition)

    fun evalCel(expression: String, jsonInput: String): Boolean {
        val file = File(jsonInput)
        val rawJson = if (file.exists() && file.isFile) file.readText(Charsets.UTF_8) else jsonInput
        val payload = json.decodeFromString(JsonObject.serializer(), rawJson)
        return conditionEvaluator.evaluate(expression, payload)
    }

    data class ReplayResult(
        val finalState: String,
        val finalStatus: ExecutionStatus,
        val contextData: JsonObject,
        val stepsExecuted: Int
    )

    fun replay(workflowPath: String, traceJsonOrFile: String): ReplayResult {
        val definition = validatePath(workflowPath).first()
        val file = File(traceJsonOrFile)
        val rawTrace = if (file.exists() && file.isFile) file.readText(Charsets.UTF_8) else traceJsonOrFile
        val root = json.parseToJsonElement(rawTrace)
        val eventsArray: JsonArray = when (root) {
            is JsonArray -> root
            is JsonObject -> root["events"]?.jsonArray ?: JsonArray(emptyList())
            else -> error("Trace JSON must be an array of events or an object with 'events'")
        }

        val initialPayload = (root as? JsonObject)
            ?.get("execution")?.jsonObject?.get("contextData")?.jsonObject
            ?: eventsArray.firstOrNull()?.jsonObject?.get("payload")?.jsonObject
            ?: JsonObject(emptyMap())

        val stepResults = ArrayDeque<Pair<String, ActionResult>>()
        val asyncResumes = ArrayDeque<Pair<String, JsonObject>>()
        for (el in eventsArray) {
            val obj = el.jsonObject
            val stateName = obj["stateName"]?.jsonPrimitive?.content
                ?: obj["state_name"]?.jsonPrimitive?.content ?: continue
            val eventType = obj["eventType"]?.jsonPrimitive?.content
                ?: obj["event_type"]?.jsonPrimitive?.content ?: continue
            val payload = obj["payload"]?.jsonObject ?: JsonObject(emptyMap())
            when (eventType) {
                "STEP_OK" -> stepResults.addLast(stateName to ActionResult.Success(200, payload))
                "STEP_FAILED" -> stepResults.addLast(stateName to ActionResult.Failure(500, "Replayed failure", payload))
                "ASYNC_RESUMED" -> {
                    val ev = payload["event"]?.jsonPrimitive?.content ?: "RESUMED"
                    asyncResumes.addLast(ev to payload)
                }
            }
        }

        val execRepo = object : ExecutionRepository {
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
            override suspend fun findEvents(executionId: UUID): List<ExecutionEvent> = events.filter { it.executionId == executionId }
            override suspend fun updateAndAppendEvent(execution: Execution, stateName: String, eventType: EventType, payload: JsonObject): Execution {
                val updated = execution.copy(version = execution.version + 1)
                store[execution.id] = updated
                events.add(ExecutionEvent(UuidV7.generate(), execution.id, events.size + 1, stateName, eventType, payload, Instant.now()))
                return updated
            }
            override suspend fun findCompletedStepsDescending(executionId: UUID): List<ExecutionEvent> =
                events.filter { it.executionId == executionId && it.eventType == EventType.STEP_OK }.reversed()
            override suspend fun hasResumeIdempotency(idempotencyKey: String, executionId: UUID, tenantId: String): Boolean = false
            override suspend fun resumeWithIdempotency(execution: Execution, stateName: String, payload: JsonObject, idempotencyKey: String?): Execution? =
                updateAndAppendEvent(execution, stateName, EventType.ASYNC_RESUMED, payload)
            override suspend fun claimExpiredExecutions(limit: Int): List<Execution> = emptyList()
            override suspend fun claimStuckExecutions(staleThresholdMs: Long, limit: Int): List<Execution> = emptyList()
            override suspend fun listExecutions(status: ExecutionStatus?, workflowName: String?, tenantId: String?, query: String?, limit: Int, offset: Int, cursorCreatedAt: Instant?, cursorId: UUID?): List<Execution> = emptyList()
            override suspend fun deleteExpiredTerminalExecutions(olderThanDays: Int, batchSize: Int): Int = 0
        }

        val dispatcher = object : ActionDispatcherPort {
            override suspend fun dispatch(
                action: ActionSpec,
                executionId: UUID,
                idempotencyKey: String,
                traceId: String?,
                payload: JsonObject,
                fencingToken: Long?
            ): ActionResult {
                val next = stepResults.firstOrNull()
                return if (next != null) {
                    stepResults.removeFirst().second
                } else {
                    ActionResult.Success(200, JsonObject(emptyMap()))
                }
            }
        }

        val engine = SagaEngine(execRepo, dispatcher, conditionEvaluator, CompensationEngine(execRepo, dispatcher))
        val exec = Execution(
            id = UuidV7.generate(),
            workflowName = definition.name,
            workflowVersion = definition.version,
            idempotencyKey = "replay-${UuidV7.generate()}",
            correlationId = "replay-corr",
            currentState = definition.initialState,
            status = ExecutionStatus.RUNNING,
            contextData = initialPayload,
            createdAt = Instant.now(),
            updatedAt = Instant.now()
        )
        return runBlocking {
            execRepo.create(exec, ExecutionEvent(UuidV7.generate(), exec.id, 1, definition.initialState, EventType.WORKFLOW_STARTED, initialPayload, Instant.now()))
            var current = engine.runFromCurrentState(exec, definition)
            while (current.status == ExecutionStatus.WAITING_ASYNC && asyncResumes.isNotEmpty()) {
                val (evName, evPayload) = asyncResumes.removeFirst()
                current = engine.resume(current, definition, evName, evPayload)
            }
            ReplayResult(
                finalState = current.currentState,
                finalStatus = current.status,
                contextData = current.contextData,
                stepsExecuted = execRepo.events.size
            )
        }
    }
}

fun main(args: Array<String>) {
    if (args.isEmpty()) {
        println(
            """
            Netivot CLI
            Usage:
              validate <file-or-dir>          Validate workflow YAML(s), graph invariants, and CEL syntax
              mermaid <file.yml>              Generate a Mermaid flowchart diagram from a workflow YAML
              eval-cel <expr> <json-or-file>  Evaluate a CEL expression against a JSON payload
              replay <file.yml> <trace.json>  Deterministically replay a recorded trace offline
            """.trimIndent()
        )
        exitProcess(1)
    }

    when (args[0]) {
        "validate" -> {
            val path = args.getOrNull(1) ?: error("Missing <file-or-dir>")
            val defs = WorkflowCli.validatePath(path)
            defs.forEach { println("VALID: ${it.name}@${it.version} (states=${it.states.size}, sha256=${it.checksumSha256.take(12)})") }
        }
        "mermaid" -> {
            val path = args.getOrNull(1) ?: error("Missing <file.yml>")
            val def = WorkflowCli.validatePath(path).first()
            println(WorkflowCli.toMermaid(def))
        }
        "eval-cel" -> {
            val expr = args.getOrNull(1) ?: error("Missing <expr>")
            val jsonArg = args.getOrNull(2) ?: error("Missing <json-or-file>")
            println(WorkflowCli.evalCel(expr, jsonArg))
        }
        "replay" -> {
            val wf = args.getOrNull(1) ?: error("Missing <file.yml>")
            val trace = args.getOrNull(2) ?: error("Missing <trace.json>")
            val res = WorkflowCli.replay(wf, trace)
            println("REPLAY: status=${res.finalStatus} state=${res.finalState} events=${res.stepsExecuted}")
        }
        else -> {
            System.err.println("Unknown command: ${args[0]}")
            exitProcess(1)
        }
    }
}
