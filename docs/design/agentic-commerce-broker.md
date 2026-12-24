# Agentic Commerce Broker — Escopo e Arquitetura de Referência no Chaski

> **Status:** Proposta / Escopo Cadastrado (versão `0.9.0`, pós-hardening)
> **Posicionamento:** O **Chaski** atua como o **Broker Agêntico / Motor de Orquestração, Governança e Auditoria** por baixo de fluxos de *Agentic Commerce* (B2B e M2M). Trilhos financeiros (`AP2`, `ACP`, `x402`, Stripe, Pix, SEPA) são plugados como **ferramentas MCP / conectores externos**. Custódia de fundos, contas bancárias agênticas e compliance financeiro regulado ficam **fora do escopo do Chaski**.

---

## 1. Fronteira de Responsabilidade (In-Scope vs Out-of-Scope)

### Dentro do escopo do Chaski (Broker Agêntico)
1. **Descoberta & Negociação A2A / Event-Driven:**
   - Exposição de capacidades via A2A (`/.well-known/agent-card.json`) e descoberta semântica de agentes compradores/vendedores.
   - Orquestração de leilão reverso / cotação multi-fornecedor (*fan-out* via `MessageSplitter` / `A2aGateway`, *fan-in* com timeout via `GatherCoordinator`).
   - Máquina de estados formal orientada a eventos (`RFQ → OFFER → COUNTER_OFFER → ACCEPT / REJECT / EXPIRED`) sobre streams tipados com Schema Registry + TTL/expiração (`EventScheduler`).
2. **Mandatos Criptográficos & Acordo Imutável (`agreement_id`):**
   - Assinatura **Ed25519** (`ProvenanceEngine`) sobre o hash canônico dos termos fechados (preço, quantidade, moeda, Incoterms, SLA, prazo de pagamento, TTL), produzindo um `agreement_id` verificável pelas duas partes.
   - Cadeias de delegação com **atenuação de escopo** (ex.: empresa → agente comprador → teto de valor/fornecedores permitidos).
3. **Governança, Guardrails & Auto-HITL:**
   - **Policy-as-Code Tool Sandbox (`ToolSandbox`):** teto de valor (`hitl_cost_threshold_usd`), predicados por parâmetro (ex.: bloquear fornecedor fora da allowlist ou prazo inválido), rate limits.
   - **Orçamento em duas fases (`BudgetGuard`):** reserva atômica antes da confirmação (`Reserve → Settle / Release`) evitando estouro de orçamento em fan-out paralelo.
   - **Data-Plane Guardrails:** detecção de *prompt injection* em propostas recebidas de agentes externos + mascaramento de segredos e criptografia AES-256-GCM de PII (`PrivacyEngine`).
4. **Sagas de Liquidação & Compensação:**
   - `SagaOrchestrator` coordenando: `AgreementSigned → PaymentAuthorized (MCP Rail) → DeliveryVerified (Oracle/Webhook) → SettlementConfirmed`, com ações compensatórias automáticas em disputa, timeout ou falha de entrega.
5. **Trilha Jurídica / Fiscal Imutável:**
   - Hash-chain SHA-256 em `_sys.audit.security` com escritor durável em lotes e `AuditPolicy::Mandatory` (fail-closed para ambientes regulados) + verificação criptográfica (`GET /admin/v1/auth/audit/verify`).
6. **Conectores Plugáveis de Trilhos Financeiros (via MCP / Webhooks):**
   - Contrato padronizado de ferramentas MCP externas (`payment.authorize`, `payment.capture`, `payment.refund`, `escrow.lock`, `escrow.release`) que qualquer adaptador (`AP2`, `ACP`, `x402`, Stripe, Pix) pode implementar sem acoplamento no núcleo do broker.

### Fora do escopo do Chaski (delegado a Banco Agêntico / Rail Adapters externos)
- Custódia de dinheiro fiat ou stablecoins, contas bancárias, emissão de cartões virtuais e carteiras MPC.
- KYC/KYB regulatório, screening de sanções (OFAC/ONU) e cálculo tributário/aduaneiro (consumidos como ferramentas MCP externas).
- Liquidação bancária direta (Pix, ACH, SEPA, SWIFT) ou assinatura on-chain (executados pelos adaptadores externos).

---

## 2. O que o Chaski JÁ Cobre vs. Novas Entregas do Escopo

| Bloco | Já existe hoje no Chaski | Incremento necessário no escopo |
|---|---|---|
| **Comunicação A2A + MCP** | `chaski-gateway-a2a` + `chaski-gateway-mcp` com AuthN, delegação autenticada e SSRF DNS-pinned | Convenção de nomes/schemas para eventos `commerce.*` e ferramentas MCP `payment.*` / `escrow.*` |
| **Leilão reverso / Cotações** | `GatherCoordinator` (fan-out/fan-in + timeout) + `EventScheduler` (expiração) | Schemas JSON canônicos para `commerce.rfq.created`, `commerce.offer.submitted`, `commerce.counter.submitted`, `commerce.agreement.signed`, `commerce.agreement.expired` |
| **Mandatos & Acordo Assinado** | `ProvenanceEngine` (Ed25519 + delegation chain attenuation) | Helper/verificador de **Mandato Comercial** (teto financeiro, moeda, fornecedores permitidos, validade `expires_at`, vínculo ao `agreement_id`) |
| **Limites & Auto-HITL** | `ToolSandbox` (`hitl_cost_threshold_usd`, predicados) + `BudgetGuard` (2-phase reserve/settle) | Predicados comerciais prontos (ex.: `currency`, `vendor_id`, `total_amount_usd`) + retomada automática da Saga após aprovação humana (`hitl.decision.*`) |
| **Trilhos (`AP2` / `ACP` / `x402` / Stripe / Pix)** | `McpProxy` (upstream Streamable HTTP com SSRF guard) + `OutboundWebhookEngine` (HMAC-SHA256) | Interface de adaptador MCP (`RailAdapter` spec) + adaptador de referência simulado (`mock-x402` / `mock-ap2`) para testes E2E |
| **Auditoria & Replay** | `_sys.audit.security` (hash-chain SHA-256 + writer em lote + `AuditPolicy::Mandatory`) | Exportação de **Pacote de Evidência de Acordo** (`agreement_id` → todas as propostas, assinaturas Ed25519, decisão HITL e provas da hash-chain) |

---

## 3. Fluxo Canônico de Negociação + Liquidação Plugável

```mermaid
sequenceDiagram
    participant Buyer as Agente Comprador
    participant Chaski as Chaski Broker (A2A + Sandbox + Saga + Audit)
    participant Sellers as Agentes Vendedores (A2A)
    participant Human as Aprovador (HITL)
    participant Rail as Rail Adapter MCP (AP2 / ACP / x402 / Pix)

    Buyer->>Chaski: commerce.rfq.created (com Mandato Ed25519)
    Chaski->>Sellers: Fan-out A2A (identidade autenticada + TTL)
    Sellers-->>Chaski: commerce.offer.submitted (assinado Ed25519)
    Chaski->>Chaski: Guardrails (anti-prompt-injection) + GatherCoordinator (fan-in)
    Buyer->>Chaski: commerce.agreement.propose (melhor ZOPA)
    alt Valor > hitl_cost_threshold_usd
        Chaski->>Human: Auto-HITL escalation (202 + approval_id)
        Human->>Chaski: hitl.decision.approved
    end
    Chaski->>Chaski: BudgetGuard Reserve + Hash canônico (agreement_id)
    Chaski->>Rail: MCP tools/call payment.authorize (mandate + agreement_id)
    Rail-->>Chaski: receipt_id / escrow_id
    Chaski->>Chaski: AuditChain (Mandatory) + BudgetGuard Settle
    Chaski-->>Buyer: commerce.settlement.confirmed (recibo + prova de auditoria)
```

---

## 4. Contrato Mínimo dos Eventos (`commerce.*`)

### `commerce.rfq.created`
```json
{
  "rfq_id": "rfq-0195...",
  "buyer_org": "org:acme-br",
  "item_sku": "gpu-h100-hours",
  "quantity": 100,
  "currency": "USD",
  "max_unit_price": 2.40,
  "delivery_sla_hours": 24,
  "expires_at_ns": 1766448000000000000,
  "mandate_id": "mnd-0195..."
}
```

### `commerce.agreement.signed`
```json
{
  "agreement_id": "agr-sha256-...",
  "rfq_id": "rfq-0195...",
  "buyer_agent": "agent:buyer-acme",
  "seller_agent": "agent:seller-cloud",
  "total_amount": 225.00,
  "currency": "USD",
  "terms_sha256": "...",
  "buyer_signature_ed25519": "...",
  "seller_signature_ed25519": "...",
  "mandate_id": "mnd-0195...",
  "hitl_approval_id": null
}
```

---

## 5. Fases de Entrega Sugeridas (pós-integração de segurança + Raft)

1. **Fase 1 — Contratos & Demo E2E de Referência (`examples/agentic-commerce-b2b/`):**
   - Schemas JSON registrados no Schema Registry (`commerce.*`).
   - 1 comprador + 2 vendedores A2A + `GatherCoordinator` + `ToolSandbox` (Auto-HITL acima de \$500) + `BudgetGuard` + adaptador MCP simulado (`x402`/`AP2`) + verificação da hash-chain de auditoria ao final.
   - Zero risco ao core do broker.
2. **Fase 2 — Mandatos Comerciais & Pacote de Evidência:**
   - Validador nativo de mandato comercial sobre `ProvenanceEngine` (teto, moeda, expiração, fornecedores permitidos) e endpoint de exportação de evidência por `agreement_id`.
3. **Fase 3 — Adaptadores MCP Oficiais de Trilhos Externos (plugins/sidecars):**
   - Templates de servidores MCP externos para **x402 (USDC)**, **Google AP2**, **OpenAI/Stripe ACP** e **Pix/webhook corporativo** — sempre fora do binário core do broker.
