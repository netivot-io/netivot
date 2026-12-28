package com.sec.infrastructure.yaml

import com.charleskorn.kaml.Yaml
import com.sec.domain.engine.GraphValidator
import com.sec.domain.model.ActionSpec
import com.sec.domain.model.BoundaryEventSpec
import com.sec.domain.model.DecisionHitPolicy
import com.sec.domain.model.DecisionRule
import com.sec.domain.model.DecisionSpec
import com.sec.domain.model.ExecutionStatus
import com.sec.domain.model.HumanTaskSpec
import com.sec.domain.model.InputPropertySchema
import com.sec.domain.model.InputSchema
import com.sec.domain.model.RetryPolicySpec
import com.sec.domain.model.StateNode
import com.sec.domain.model.StateType
import com.sec.domain.model.Transition
import com.sec.domain.model.WorkflowDefinition
import com.sec.domain.model.WorkflowValidationException
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import java.io.File
import java.net.JarURLConnection
import java.security.MessageDigest

@Serializable
data class YamlRetryPolicyDto(
    @SerialName("max_attempts")
    val maxAttempts: Int = 1,
    @SerialName("initial_backoff_ms")
    val initialBackoffMs: Long = 100L,
    @SerialName("backoff_multiplier")
    val backoffMultiplier: Double = 2.0,
    @SerialName("max_backoff_ms")
    val maxBackoffMs: Long = 5_000L,
    @SerialName("jitter_factor")
    val jitterFactor: Double = 0.2,
    @SerialName("retry_on_statuses")
    val retryOnStatuses: List<Int> = listOf(408, 429, 500, 502, 503, 504),
    @SerialName("non_retryable_statuses")
    val nonRetryableStatuses: List<Int> = listOf(400, 401, 403, 404, 422)
)

@Serializable
data class YamlBoundaryEventDto(
    val event: String,
    val target: String,
    val interrupting: Boolean = true
)

@Serializable
data class YamlDecisionRuleDto(
    @SerialName("when")
    val condition: String? = null,
    @SerialName("output_json")
    val outputJson: String? = null,
    val target: String? = null
)

@Serializable
data class YamlDecisionDto(
    @SerialName("hit_policy")
    val hitPolicy: String = "FIRST",
    val rules: List<YamlDecisionRuleDto> = emptyList(),
    @SerialName("default_target")
    val defaultTarget: String? = null
)

@Serializable
data class YamlActionDto(
    val method: String = "POST",
    val url: String = "",
    @SerialName("timeout_ms")
    val timeoutMs: Long = 5000L,
    val retries: Int = 0,
    val compensation: YamlActionDto? = null,
    @SerialName("task_queue")
    val taskQueue: String? = null,
    @SerialName("retry_policy")
    val retryPolicy: YamlRetryPolicyDto? = null
)

@Serializable
data class YamlTransitionDto(
    val condition: String? = null,
    val target: String
)

@Serializable
data class YamlHumanTaskDto(
    val title: String = "Human Task",
    val assignee: String? = null,
    @SerialName("candidate_groups")
    val candidateGroups: List<String> = emptyList(),
    @SerialName("sla_ms")
    val slaMs: Long? = null,
    @SerialName("on_sla_breach")
    val onSlaBreach: String? = null,
    @SerialName("form_schema_json")
    val formSchemaJson: String? = null
)

@Serializable
data class YamlStateDto(
    val type: String,
    val action: YamlActionDto? = null,
    val branches: List<YamlActionDto> = emptyList(),
    val compensation: YamlActionDto? = null,
    @SerialName("timeout_ms")
    val timeoutMs: Long? = null,
    @SerialName("on_timeout")
    val onTimeout: String? = null,
    @SerialName("terminal_status")
    val terminalStatus: String? = null,
    val transitions: List<YamlTransitionDto> = emptyList(),
    @SerialName("duration_ms")
    val durationMs: Long? = null,
    @SerialName("child_workflow")
    val childWorkflow: String? = null,
    @SerialName("items_path")
    val itemsPath: String? = null,
    @SerialName("max_concurrency")
    val maxConcurrency: Int? = null,
    @SerialName("human_task")
    val humanTask: YamlHumanTaskDto? = null,
    @SerialName("boundary_events")
    val boundaryEvents: List<YamlBoundaryEventDto> = emptyList(),
    @SerialName("carry_over_fields")
    val carryOverFields: List<String> = emptyList(),
    val decision: YamlDecisionDto? = null
)

@Serializable
data class YamlInputPropertyDto(
    val type: String,
    val minimum: Double? = null,
    val maximum: Double? = null,
    @SerialName("min_length")
    val minLength: Int? = null,
    @SerialName("max_length")
    val maxLength: Int? = null,
    val pattern: String? = null
)

@Serializable
data class YamlInputSchemaDto(
    val required: List<String> = emptyList(),
    val properties: Map<String, YamlInputPropertyDto> = emptyMap()
)

@Serializable
data class YamlWorkflowDto(
    val name: String,
    val version: String,
    @SerialName("initial_state")
    val initialState: String,
    @SerialName("input_schema")
    val inputSchema: YamlInputSchemaDto? = null,
    @SerialName("boundary_events")
    val boundaryEvents: List<YamlBoundaryEventDto> = emptyList(),
    @SerialName("search_attributes")
    val searchAttributes: Map<String, String> = emptyMap(),
    val states: Map<String, YamlStateDto>
)

class YamlWorkflowLoader(
    private val graphValidator: GraphValidator = GraphValidator(),
    private val envLookup: (String) -> String? = { System.getenv(it) }
) {
    private val yaml = Yaml.default
    private val placeholderRegex = Regex("""\$\{([A-Za-z0-9_]+)(?::([^}]*))?}""")

    fun loadFromClasspath(directory: String = "workflows"): List<WorkflowDefinition> {
        val classLoader = Thread.currentThread().contextClassLoader
        val resources = classLoader.getResources(directory)
        val yamlFiles = linkedMapOf<String, String>()

        while (resources.hasMoreElements()) {
            val url = resources.nextElement()
            when (url.protocol) {
                "file" -> {
                    val dir = File(url.toURI())
                    dir.listFiles { file ->
                        file.isFile && (file.name.endsWith(".yml") || file.name.endsWith(".yaml"))
                    }?.sortedBy { it.name }?.forEach { file ->
                        yamlFiles[file.name] = file.readText(Charsets.UTF_8)
                    }
                }
                "jar" -> {
                    val conn = url.openConnection() as JarURLConnection
                    val jarFile = conn.jarFile
                    val prefix = if (directory.endsWith("/")) directory else "$directory/"
                    jarFile.entries().asSequence()
                        .filter { !it.isDirectory && it.name.startsWith(prefix) && (it.name.endsWith(".yml") || it.name.endsWith(".yaml")) }
                        .sortedBy { it.name }
                        .forEach { entry ->
                            jarFile.getInputStream(entry).use { stream ->
                                yamlFiles[entry.name] = stream.bufferedReader(Charsets.UTF_8).readText()
                            }
                        }
                }
            }
        }

        if (yamlFiles.isEmpty()) {
            throw WorkflowValidationException("No workflow YAML files found in classpath directory '$directory'")
        }

        return yamlFiles.entries.map { (_, content) -> parseAndValidate(content) }
    }

    fun loadFromDirectory(directoryPath: String): List<WorkflowDefinition> {
        val dir = File(directoryPath)
        if (!dir.exists() || !dir.isDirectory) return emptyList()
        return dir.listFiles { file ->
            file.isFile && (file.name.endsWith(".yml") || file.name.endsWith(".yaml"))
        }?.sortedBy { it.name }?.map { file ->
            parseAndValidate(file.readText(Charsets.UTF_8))
        } ?: emptyList()
    }

    fun parseAndValidate(rawYaml: String): WorkflowDefinition {
        val dto = try {
            yaml.decodeFromString(YamlWorkflowDto.serializer(), rawYaml)
        } catch (e: Exception) {
            throw WorkflowValidationException("Failed to parse workflow YAML: ${e.message}")
        }

        val states = dto.states.mapValues { (stateName, stateDto) ->
            val stateType = when (stateDto.type.lowercase()) {
                "task" -> StateType.TASK
                "async_wait" -> StateType.ASYNC_WAIT
                "parallel" -> StateType.PARALLEL
                "timer" -> StateType.TIMER
                "child_workflow" -> StateType.CHILD_WORKFLOW
                "map" -> StateType.MAP
                "human_task" -> StateType.HUMAN_TASK
                "decision" -> StateType.DECISION
                "continue_as_new" -> StateType.CONTINUE_AS_NEW
                "end" -> StateType.END
                else -> throw WorkflowValidationException(
                    "Unknown state type '${stateDto.type}' in state '$stateName' of workflow '${dto.name}'"
                )
            }
            val terminalStatus = stateDto.terminalStatus?.let {
                try {
                    ExecutionStatus.valueOf(it.uppercase())
                } catch (e: IllegalArgumentException) {
                    throw WorkflowValidationException(
                        "Invalid terminal_status '$it' in state '$stateName' of workflow '${dto.name}'"
                    )
                }
            }

            StateNode(
                name = stateName,
                type = stateType,
                action = stateDto.action?.toDomain(),
                branches = stateDto.branches.map { it.toDomain() },
                compensation = stateDto.compensation?.toDomain(),
                timeoutMs = stateDto.timeoutMs,
                onTimeout = stateDto.onTimeout,
                terminalStatus = terminalStatus,
                transitions = stateDto.transitions.map {
                    Transition(condition = it.condition, target = it.target)
                },
                durationMs = stateDto.durationMs,
                childWorkflow = stateDto.childWorkflow,
                itemsPath = stateDto.itemsPath,
                maxConcurrency = stateDto.maxConcurrency,
                humanTask = stateDto.humanTask?.let {
                    HumanTaskSpec(
                        title = it.title,
                        assignee = it.assignee,
                        candidateGroups = it.candidateGroups,
                        slaMs = it.slaMs,
                        onSlaBreach = it.onSlaBreach,
                        formSchemaJson = it.formSchemaJson
                    )
                },
                boundaryEvents = stateDto.boundaryEvents.map {
                    BoundaryEventSpec(event = it.event, target = it.target, interrupting = it.interrupting)
                },
                carryOverFields = stateDto.carryOverFields,
                decision = stateDto.decision?.let { dec ->
                    val policy = runCatching {
                        DecisionHitPolicy.valueOf(dec.hitPolicy.uppercase())
                    }.getOrElse {
                        throw WorkflowValidationException(
                            "Invalid hit_policy '${dec.hitPolicy}' in decision state '$stateName'"
                        )
                    }
                    DecisionSpec(
                        hitPolicy = policy,
                        rules = dec.rules.map { rule ->
                            val outObj = rule.outputJson?.let { raw ->
                                runCatching { Json.decodeFromString(JsonObject.serializer(), raw) }
                                    .getOrElse {
                                        throw WorkflowValidationException(
                                            "Invalid output_json in decision state '$stateName': ${it.message}"
                                        )
                                    }
                            } ?: JsonObject(emptyMap())
                            DecisionRule(condition = rule.condition, output = outObj, target = rule.target)
                        },
                        defaultTarget = dec.defaultTarget
                    )
                }
            )
        }

        val definition = WorkflowDefinition(
            name = dto.name,
            version = dto.version,
            initialState = dto.initialState,
            states = states,
            checksumSha256 = sha256Hex(rawYaml),
            rawYaml = rawYaml,
            inputSchema = dto.inputSchema?.let { schemaDto ->
                InputSchema(
                    required = schemaDto.required,
                    properties = schemaDto.properties.mapValues { (_, p) ->
                        InputPropertySchema(
                            type = p.type,
                            minimum = p.minimum,
                            maximum = p.maximum,
                            minLength = p.minLength,
                            maxLength = p.maxLength,
                            pattern = p.pattern
                        )
                    }
                )
            },
            boundaryEvents = dto.boundaryEvents.map {
                BoundaryEventSpec(event = it.event, target = it.target, interrupting = it.interrupting)
            },
            searchAttributes = dto.searchAttributes
        )

        graphValidator.validate(definition)
        return definition
    }

    private fun YamlActionDto.toDomain(): ActionSpec {
        return ActionSpec(
            method = method.uppercase(),
            url = resolvePlaceholders(url),
            timeoutMs = timeoutMs,
            retries = retries,
            compensation = compensation?.toDomain(),
            taskQueue = taskQueue?.trim()?.takeIf { it.isNotEmpty() },
            retryPolicy = retryPolicy?.let {
                RetryPolicySpec(
                    maxAttempts = it.maxAttempts,
                    initialBackoffMs = it.initialBackoffMs,
                    backoffMultiplier = it.backoffMultiplier,
                    maxBackoffMs = it.maxBackoffMs,
                    jitterFactor = it.jitterFactor,
                    retryOnStatuses = it.retryOnStatuses.toSet(),
                    nonRetryableStatuses = it.nonRetryableStatuses.toSet()
                )
            }
        )
    }

    private fun resolvePlaceholders(input: String): String {
        return placeholderRegex.replace(input) { match ->
            val varName = match.groupValues[1]
            val defaultValue = match.groupValues.getOrNull(2)?.takeIf { it.isNotEmpty() }
            envLookup(varName) ?: defaultValue ?: match.value
        }
    }

    private fun sha256Hex(content: String): String {
        val normalized = content.replace("\r\n", "\n")
        val digest = MessageDigest.getInstance("SHA-256").digest(normalized.toByteArray(Charsets.UTF_8))
        return digest.joinToString("") { "%02x".format(it) }
    }
}
