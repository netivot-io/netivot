package com.sec.domain.engine

import com.sec.domain.model.StateType
import com.sec.domain.model.WorkflowDefinition

object MermaidRenderer {
    fun render(definition: WorkflowDefinition): String {
        val sb = StringBuilder()
        sb.appendLine("flowchart TD")
        sb.appendLine("    __start((Start)) --> ${definition.initialState}")

        for ((name, node) in definition.states) {
            val shape = when (node.type) {
                StateType.TASK -> "$name[\"$name (task)\"]"
                StateType.PARALLEL -> "$name{{\"$name (parallel)\"}}"
                StateType.ASYNC_WAIT -> "$name([\"$name (async_wait)\"])"
                StateType.TIMER -> "$name([\"$name (timer)\"])"
                StateType.CHILD_WORKFLOW -> "$name[[\"$name (child_workflow)\"]]"
                StateType.MAP -> "$name{{\"$name (map)\"}}"
                StateType.HUMAN_TASK -> "$name[/\"$name (human_task)\"/]"
                StateType.DECISION -> "$name{\"$name (decision)\"}"
                StateType.CONTINUE_AS_NEW -> "$name(((\"$name (continue_as_new)\")))"
                StateType.END -> "$name(((\"$name (end)\")))"
            }
            sb.appendLine("    $shape")

            for (transition in node.transitions) {
                val label = transition.condition?.let { "|\"${it.replace("\"", "'")}\"|" } ?: ""
                sb.appendLine("    $name -->$label ${transition.target}")
            }
            if (node.onTimeout != null) {
                sb.appendLine("    $name -.->|\"timeout\"| ${node.onTimeout}")
            }
            for (boundary in node.boundaryEvents) {
                val style = if (boundary.interrupting) "⚡ ${boundary.event}" else "↻ ${boundary.event}"
                sb.appendLine("    $name -.->|\"$style\"| ${boundary.target}")
            }
            node.decision?.let { dec ->
                dec.rules.forEachIndexed { idx, rule ->
                    val tgt = rule.target ?: dec.defaultTarget ?: return@forEachIndexed
                    val label = rule.condition?.let { "|\"${it.replace("\"", "'")}\"|" } ?: "|\"rule-$idx\"|"
                    sb.appendLine("    $name -->$label $tgt")
                }
                dec.defaultTarget?.let { dt ->
                    sb.appendLine("    $name -.->|\"default\"| $dt")
                }
            }
            if (node.compensation != null) {
                sb.appendLine("    $name -.->|\"compensate\"| ${name}_COMP[\"${node.compensation.method} ${node.compensation.url}\"]")
            }
        }
        return sb.toString().trimEnd()
    }
}
