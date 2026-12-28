package com.sec.domain.model

import kotlinx.serialization.json.JsonObject

enum class StateType {
    TASK,
    ASYNC_WAIT,
    PARALLEL,
    TIMER,
    CHILD_WORKFLOW,
    MAP,
    HUMAN_TASK,
    DECISION,
    CONTINUE_AS_NEW,
    END
}

enum class DecisionHitPolicy {
    FIRST,
    COLLECT
}

data class DecisionRule(
    val condition: String? = null,
    val output: JsonObject = JsonObject(emptyMap()),
    val target: String? = null
)

data class DecisionSpec(
    val hitPolicy: DecisionHitPolicy = DecisionHitPolicy.FIRST,
    val rules: List<DecisionRule> = emptyList(),
    val defaultTarget: String? = null
)

data class RetryPolicySpec(
    val maxAttempts: Int = 1,
    val initialBackoffMs: Long = 100L,
    val backoffMultiplier: Double = 2.0,
    val maxBackoffMs: Long = 5_000L,
    val jitterFactor: Double = 0.2,
    val retryOnStatuses: Set<Int> = setOf(408, 429, 500, 502, 503, 504),
    val nonRetryableStatuses: Set<Int> = setOf(400, 401, 403, 404, 422)
)

data class ActionSpec(
    val method: String = "POST",
    val url: String = "",
    val timeoutMs: Long = 5000L,
    val retries: Int = 0,
    val compensation: ActionSpec? = null,
    val taskQueue: String? = null,
    val retryPolicy: RetryPolicySpec? = null
)

data class BoundaryEventSpec(
    val event: String,
    val target: String,
    val interrupting: Boolean = true
)

data class Transition(
    val condition: String? = null,
    val target: String
)

data class HumanTaskSpec(
    val title: String,
    val assignee: String? = null,
    val candidateGroups: List<String> = emptyList(),
    val slaMs: Long? = null,
    val onSlaBreach: String? = null,
    val formSchemaJson: String? = null
)

data class StateNode(
    val name: String,
    val type: StateType,
    val action: ActionSpec? = null,
    val branches: List<ActionSpec> = emptyList(),
    val compensation: ActionSpec? = null,
    val timeoutMs: Long? = null,
    val onTimeout: String? = null,
    val terminalStatus: ExecutionStatus? = null,
    val transitions: List<Transition> = emptyList(),
    val durationMs: Long? = null,
    val childWorkflow: String? = null,
    val itemsPath: String? = null,
    val maxConcurrency: Int? = null,
    val humanTask: HumanTaskSpec? = null,
    val boundaryEvents: List<BoundaryEventSpec> = emptyList(),
    val carryOverFields: List<String> = emptyList(),
    val decision: DecisionSpec? = null
)

data class InputPropertySchema(
    val type: String, // string, number, integer, boolean, object, array
    val minimum: Double? = null,
    val maximum: Double? = null,
    val minLength: Int? = null,
    val maxLength: Int? = null,
    val pattern: String? = null
)

data class InputSchema(
    val required: List<String> = emptyList(),
    val properties: Map<String, InputPropertySchema> = emptyMap()
)

data class WorkflowDefinition(
    val name: String,
    val version: String,
    val initialState: String,
    val states: Map<String, StateNode>,
    val checksumSha256: String,
    val rawYaml: String,
    val inputSchema: InputSchema? = null,
    val boundaryEvents: List<BoundaryEventSpec> = emptyList(),
    val searchAttributes: Map<String, String> = emptyMap()
) {
    companion object {
        const val COMPENSATE_TARGET = "COMPENSATE"
    }
}
