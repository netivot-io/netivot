# Pix Cashout E2E Blueprint

Demonstrates a production-grade **Pix Cashout** saga using:
- **`DECISION`** (`FIRST` hit policy) for nighttime regulatory limit checks.
- **`HUMAN_TASK`** with SLA (`on_sla_breach`) for high-value manual review.
- **`retry_policy`** with exponential backoff (`503`/`429`) and fast-fail (`400`/`422`) into **LIFO compensation**.
- **`boundary_events`** (`MED_FRAUD_BLOCK`) for instant global interruption & rollback.
- **`search_attributes`** (`pix_type`, `amount`) indexed via PostgreSQL `GIN`.

## Validate Offline
```bash
./gradlew :netivot-cli:run --args="validate examples/pix-saga/pix-cashout-e2e.yml"
```
