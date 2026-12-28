# AI Agent Human-in-the-Loop Blueprint

Demonstrates an **AI Agent** approval & multi-turn workflow using:
- **`PARALLEL`** tool-calling (`crm-lookup` + `policy-check`).
- **`DECISION`** confidence/impact gate (`auto_approved` vs `HUMAN_APPROVAL`).
- **`HUMAN_TASK`** routed to the Admin Console **Human Inbox** with SLA.
- **`CONTINUE_AS_NEW`** for long-lived multi-turn agent sessions without unbounded event history.

## Validate Offline
```bash
./gradlew :netivot-cli:run --args="validate examples/ai-agent-hitl/agent-approval.yml"
```
