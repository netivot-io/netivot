package com.sec.cli

import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class WorkflowCliTest {

    @Test
    fun `validatePath should validate all bundled workflows and generate Mermaid`() {
        val defs = WorkflowCli.validatePath("../netivot-server/src/main/resources/workflows")
        assertTrue(defs.any { it.name == "pix-cashout" })
        assertTrue(defs.any { it.name == "pix-refund" })

        val pixE2e = WorkflowCli.validatePath("../examples/pix-saga/pix-cashout-e2e.yml").first()
        assertTrue(pixE2e.name == "pix-cashout-e2e")
        val agentHitl = WorkflowCli.validatePath("../examples/ai-agent-hitl/agent-approval.yml").first()
        assertTrue(agentHitl.name == "ai-agent-hitl")

        val mermaid = WorkflowCli.toMermaid(defs.first { it.name == "pix-cashout" })
        assertTrue(mermaid.contains("flowchart TD"))
        assertTrue(mermaid.contains("VALIDATE_ACCOUNT"))
        assertTrue(mermaid.contains("HOLD_FUNDS"))
        assertTrue(mermaid.contains("DISPATCH_SPI"))
    }

    @Test
    fun `evalCel should evaluate CEL expression against inline JSON`() {
        assertTrue(
            WorkflowCli.evalCel(
                "payload.refund_amount > payload.remaining_amount",
                """{"refund_amount": 150.0, "remaining_amount": 100.0}"""
            )
        )
        assertFalse(
            WorkflowCli.evalCel(
                "payload.refund_amount > payload.remaining_amount",
                """{"refund_amount": 50.0, "remaining_amount": 100.0}"""
            )
        )
    }

    @Test
    fun `replay should deterministically replay recorded events against bundled pix-cashout`() {
        val traceJson = """
            [
              {"stateName": "VALIDATE_ACCOUNT", "eventType": "WORKFLOW_STARTED", "payload": {"amount": 100.0, "pix_key": "user@example.com"}},
              {"stateName": "VALIDATE_ACCOUNT", "eventType": "STEP_OK", "payload": {"account_valid": true}},
              {"stateName": "HOLD_FUNDS", "eventType": "STEP_OK", "payload": {"hold_status": "HELD", "hold_id": "H-1"}},
              {"stateName": "DISPATCH_SPI", "eventType": "STEP_OK", "payload": {"dispatched": true}},
              {"stateName": "DISPATCH_SPI", "eventType": "ASYNC_RESUMED", "payload": {"event": "SPI_CONFIRMED", "end_to_end_id": "E2E-1"}},
              {"stateName": "SETTLE_LEDGER", "eventType": "STEP_OK", "payload": {"settled": true}}
            ]
        """.trimIndent()
        val res = WorkflowCli.replay("../netivot-server/src/main/resources/workflows/pix-cashout.yml", traceJson)
        org.junit.jupiter.api.Assertions.assertEquals(com.sec.domain.model.ExecutionStatus.COMPLETED, res.finalStatus)
        org.junit.jupiter.api.Assertions.assertEquals("COMPLETED_END", res.finalState)
        assertTrue(res.stepsExecuted >= 5)
    }
}
