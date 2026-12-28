# Netivot — Roadmap Estratégico Unificado (PO + CEO)

> **Decisão Executiva:** `GO WITH CONDITIONS` — Pivot imediato de *Feature Factory* na engine para **Adoção, Prova de Produção e Contrato v1**.

---

## 1. Visão, Posicionamento & Tese Vencedora

> **"Durable Sagas & Compliance Workflows with 1 JAR + PostgreSQL 16."**

- **Onde Jogar (*Where to Play*):** Fintechs, bancos médios, cooperativas, PSPs (Pix, liquidação, MED/antifraude, crédito, KYC/AML) e times poliglotas que já operam **PostgreSQL 16** e não querem o TCO de Cassandra/Elasticsearch (Temporal) nem o peso de Zeebe/BPMN corporativo (Camunda 8).
- **Como Vencer (*How to Win*):**
  1. **Simplicidade operacional radical:** 1 JAR + 1 PostgreSQL 16 (deploy *air-gapped* em minutos).
  2. **Compensação LIFO nativa e declarativa (YAML + CEL):** resolve a dor nº 1 de quem implementa Sagas manualmente.
  3. **Conformidade regulatória de fábrica:** LGPD masking, AES-256-GCM Key Ring, OPA, RBAC, SPIFFE/mTLS e trilha de auditoria.

### Cortes 80/20 (O que RECUSAMOS fazer)
1. **Freeze de novas primitivas na engine:** as primitivas atuais (`TASK`, `ASYNC_WAIT`, `PARALLEL`, `TIMER`, `CHILD_WORKFLOW`, `MAP`, `HUMAN_TASK`, `DECISION`, `CONTINUE_AS_NEW`) cobrem >95% dos fluxos.
2. **Não virar editor visual BPMN / Low-Code:** o Admin Console é um **Cockpit Operacional** (*YAML-first* no Git como fonte da verdade).
3. **PostgreSQL 16-only:** zero suporte a MySQL/MongoDB/DynamoDB para extrair 100% de `GIN`, `BRIN`, `SKIP LOCKED` e particionamento nativo.
4. **Foco em 2 SDKs Tier-1 GA (corte 80/20):** evitar diluir engenharia mantendo 4 SDKs experimentais ao mesmo tempo — promover **2 SDKs para GA v1.0** agora (`sdk-java` + `sdk-typescript` ou `sdk-go`) e manter os demais como *Community Preview*.
5. **Adiar Managed Cloud SaaS multi-tenant:** priorizar **Self-Hosted / BYOC** via Helm Chart no Kubernetes do cliente.

---

## 2. Fronteira Open Core (Apache-2.0 vs. Enterprise)

| Camada | Apache-2.0 (Motor de Adoção) | Enterprise / Comercial (Receita & Retenção) |
| :--- | :--- | :--- |
| **Core Engine** | Motor completo (1 JAR), todas as primitivas, compensação LIFO, `retry_policy`, `boundary_events`, Cron, Version Pinning, PG16. | — *(Nunca capar confiabilidade no OSS)* |
| **Interfaces & DX** | REST + gRPC APIs, `netivot-cli` (`validate`, `mermaid`, `eval-cel`, `replay`), 2 SDKs oficiais GA, Helm Chart padrão. | — |
| **Console & Compliance** | Admin Console (DAG, Timeline, `Human Inbox`, Schedules, busca básica), métricas Prometheus/OTel. | **Audit & Compliance Pack:** exportação WORM/S3, dossiê regulatório assinado (BACEN), políticas avançadas de mascaramento LGPD/expurgo. |
| **Segurança & Governança** | JWT/OIDC simples, RBAC padrão. | **Enterprise Security:** SSO/SAML, RBAC granular por namespace/workflow, **aprovação 4-olhos (maker-checker)** para `Update`/intervenção manual. |
| **Escala & Suporte** | Single-cluster HA via PG gerenciado. | **Multi-Region / DR**, Helm air-gapped certificado, SLA 24x7 e consultoria de arquitetura regulatória. |

---

## 3. Roadmap por Horizonte (Now / Next / Later)

```mermaid
flowchart LR
    Q1["Q1 (NOW): Contrato v1, UI Paridade, 2 SDKs GA & Pix Reference App"] --> Q2["Q2 (NEXT): Particionamento PG16, Benchmark 500+ TPS & Demais SDKs"]
    Q2 --> Q3["Q3 (NEXT/LATER): Multi-Tenancy Quotas & Hardening SRE"]
    Q3 --> Q4["Q4 (LATER): Governança Enterprise, Canary & Compliance Pack"]
```

### Q1 (NOW — 0 a 60 dias): *Confiança, Paridade de Console & Prova de Produção*
- **Contrato v1 (Decisão Tipo 1 — Irreversível):** Congelar YAML DSL v1, proto gRPC, REST APIs e baseline Flyway (`V1`–`V21`) com política explícita de retrocompatibilidade.
- **Épico Q1-A — Paridade no Admin Console (`V20`/`V21`/`Search Attributes`):**
  - UI para criar/pausar/retomar/disparar **Cron Schedules**.
  - Barra de busca estruturada por **Search Attributes** (aproveitando índice `GIN` + masking LGPD).
  - Painel de **Version Pinning** (versões ativas e contagem de execuções em voo).
- **Épico Q1-B — Blueprints E2E & Benchmark Reproduzível:**
  - **Reference App Pix (`1 comando docker compose up`):** débito -> hold -> liquidação SPI -> falha simulada -> **compensação LIFO automática**, com relatório público k6 (throughput workflows/s + latência p95/p99 no PG16).
  - **Blueprint AI Agent Human-in-the-Loop:** `PARALLEL` + `DECISION` + `HUMAN_TASK` (SLA) + `CONTINUE_AS_NEW`.
- **Épico Q1-C — 2 SDKs Tier-1 para GA v1.0:**
  - Worker loop padronizado (long-poll/backoff, heartbeat de lease, idempotência, propagação `traceparent`, graceful shutdown `SIGTERM`) + testes de contrato no CI.
- **KPIs Q1:** TTFV **< 15 min**; **100%** das operações de Schedule/Search/Pinning na UI; **0** perdas de task em `SIGTERM` nos 2 SDKs GA; **2–3 Design Partners** testando fluxos reais.

### Q2 (NEXT — 60 a 150 dias): *Escala PostgreSQL & Ecossistema SDK*
- **Épico Q2-A — Particionamento Automático & Arquivamento (`V22+`):**
  - Particionamento declarativo por tempo em `workflow_executions` e `workflow_events` com criação automática de partições futuras e `DETACH`/arquivamento (S3 JSONL/Parquet).
- **Épico Q2-B — Replay Check em CI & Demais SDKs:**
  - `netivot-cli replay-check` para validar mudanças de YAML contra histórico exportado antes de deploy.
  - Promover SDKs restantes (`go`/`php`/`ts`/`java` conforme demanda dos Design Partners) para GA com suite Testcontainers cross-language.
- **KPIs Q2:** Sustentar **10M+ execuções/mês** e **500+ TPS** em PG16 único com p99 **< 50 ms**; **0** regressões em upgrades validados via `replay-check`.

### Q3 (NEXT/LATER — 150 a 240 dias): *Multi-Tenancy Isolado & Prontidão SRE*
- **Épico Q3-A — Noisy Neighbor Protection:** Quotas/rate limiting por tenant/namespace e *fair scheduling* no `ScheduleWorker`/poller.
- **Épico Q3-B — Hardening Production-Grade (`charts/netivot`):** `PDB`, `HPA`, `NetworkPolicies`, suporte nativo PgBouncer/RDS Proxy, dashboards Grafana + alertas PromQL e runbooks de PITR + rotação AES-256-GCM.
- **KPIs Q3:** Disponibilidade Control Plane **≥ 99,95%**; deploy K8s produtivo via Helm **< 30 min**; **0** starvation cross-tenant em testes de caos.

### Q4 (LATER — 240+ dias): *Governança Corporativa & Pacote Enterprise*
- **Épico Q4-A — Rollout Progressivo & Segurança Avançada:** Canary routing por versão (integrado ao OpenFeature), drain de versões legadas, SSO/SAML e aprovação **4-olhos (maker-checker)**.
- **Épico Q4-B — Compliance Pack & Conectores:** Exportação de dossiê de auditoria assinado (JSON/PDF para BACEN) e worker HTTP/Webhook embutido (com mTLS/HMAC/SSRF guard) para integrações simples.
- **KPIs Q4:** **≥ 3 squads/domínios** por instância em clientes ativos; redução **≥ 60%** de boilerplate em fluxos HTTP simples.

---

## 4. Pre-Mortem (Top 3 Riscos em 6 Meses)

| Risco | Impacto | Mitigação |
| :--- | :---: | :--- |
| **"Fábrica de Features" sem usuários reais** | Crítico | Freeze de engine + foco total no *Reference App* Pix + Benchmark público + 2–3 Design Partners. |
| **SDK experimental quebrar na 1ª impressão** | Crítico | Focar em **2 SDKs GA v1.0** com testes de contrato/caos no CI e sinalizar os demais como *Community Preview*. |
| **Quebra de contrato YAML / Flyway pós-adoção** | Crítico | Congelar contrato v1 (Tipo 1) e rodar testes de migração Flyway automatizados no CI. |
