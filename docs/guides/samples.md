# Chaski na prática

## Exemplos por menu

Na raiz do repositório rode `cargo test --locked -p chaski-server --test eval_api -- --nocapture`. Substitua `eval_api` por qualquer nome da última coluna. Para combinar exemplos use vários argumentos `--test`. Cada arquivo em `crates/chaski-server/tests/` mostra o cliente, as requisições, as respostas esperadas e as verificações automáticas com um servidor local. Rode todos com `cargo test --locked --workspace --no-fail-fast`.

| Menu | Exemplo e o que observar | Testes executáveis |
|---|---|---|
| Overview | Abra o painel e confira se o console embarcado carrega e o servidor está acessível. | `web_console` |
| Streams & Live Tail | Publique um pedido, interrompa o consumidor antes do ACK e confira a reentrega e o atraso por partição. | `delivery_restart`, `web_console` |
| Schema Registry | Registre um contrato e tente publicar sem um campo obrigatório. | `schema_api`, `reflection_api` |
| Agents, Tasks & HITL | Encaminhe uma tarefa para aprovação humana e confira a transição de estado. | `agents_api`, `agent_circuit_api` |
| AI Gateway & Spend | Crie uma chave virtual, teste duas tarifas e confira o custo do cache. | `ai_gateway_api` |
| Causation & DLQ | Siga a cadeia que causou uma falha e examine mensagens na fila de falhas. | `observability_api` |
| Schedules & Timers | Programe um disparo e agrupe eventos próximos numa janela. | `scheduler_api`, `windows_api` |
| Memory & Query | Recupere contexto e filtre eventos para agregar resultados. | `memory_api`, `query_api` |
| Pipes & Sagas | Encaminhe um evento e compense um reembolso após falha posterior. | `pipes_api`, `saga_api` |
| Patterns & Context | Consolide respostas paralelas, selecione campos e limite tokens do contexto. | `gather_api`, `context_compiler_api`, `eip_patterns_api`, `gulli_patterns_api` |
| Evals & Budgets | Compare classificações de duas versões e recuse uma reserva concorrente excessiva. | `eval_api`, `budget_api` |
| Webhooks & Canary | Notifique um serviço e distribua tráfego entre versões na proporção 80/20. | `outbound_webhooks_api`, `canary_routing_api`, `snapshot_restore_api` |
| ChaskiDB & GraphRAG | Insira documentos e relações e consulte a base de conhecimento. | `chaskidb_api` |
| DAGs, Prompts & Connect | Execute etapas com dependências, versione prompts e teste conectores. | `dag_api`, `prompts_api`, `connect_and_agbom_api` |
| Security & Discovery | Verifique filtragem de segredos, autorização, procedência e contratos publicados. | `auth_api`, `dataplane_guardrails_api`, `provenance_api`, `discovery_api`, `tool_sandbox_api` |
| Cluster, Burst & CDC | Teste uma eleição Raft, uma rajada de chamadas e contratos definidos pelos consumidores. CDC significa Consumer-Driven Contracts neste menu. | `cluster_multinode_e2e`, `ingest_burst_api`, `schema_api` |
| OpenAPI Explorer | Consulte `/docs` e confira as rotas em `/openapi.json`. | `openapi_api` |

Para explorar o console com dados de demonstração, execute `bash examples/seed_demo.sh` em uma instalação descartável separada e abra `http://127.0.0.1:8080/ui`. Os testes acima verificam principalmente as APIs. O cenário integrado a seguir combina as funcionalidades relevantes para uma tarefa de suporte.

## Triagem completa

Execute em ambiente local isolado com perfil padrão, sem clientes concorrentes. Use um diretório novo por execução para isolar caches, concessões e histórico. O servidor de demonstração registra um simulador chamado `local-echo` para os nomes `chaski-echo` e `chaski-echo-alt`. Um broker iniciado com token de administrador não registra o simulador: configure um provedor real.

```sh
# Terminal 1
CHASKI_DATA_DIR="$(mktemp -d)" CHASKI_HTTP_ADDR=127.0.0.1:8080 CHASKI_GRPC_ADDR=127.0.0.1:50051 cargo run --locked -p chaski-server
# Terminal 2
python3 examples/edaa-support-triage/run_triage_demo.py
```

1. Uma classificação sem severidade retorna 422. O script reenvia a versão corrigida.
2. O cliente cria um orçamento de US$ 1 e 1.000 tokens. A primeira reserva separa US$ 0,60 e 600 tokens. A segunda tentativa idêntica retorna 402. O saldo disponível é limite menos gasto confirmado menos reservas ativas.
3. O cliente chama o Gateway. Com a tarifa inicial, 8 tokens de entrada e 10 de saída custam 38 microdólares. O cliente confirma o consumo real via `settle` e libera o excedente. Restam 982 tokens. Se cancelar antes da chamada, use `release`. A aplicação deve fazer essa ligação explicitamente. Em concorrência use a medição individual de cada chamada. O exemplo usa a diferença dos totais globais apenas em um servidor isolado.
4. Uma falha ao enviar a resposta aciona a compensação do reembolso. Verifique o estado `compensated`.
5. Duas de três classificações coincidem. A taxa de 66,67% fica abaixo dos 95% exigidos. O resultado `gate_passed=false` precisa ser respeitado pela automação de implantação.

## Evals e critérios de aceitação

O comparador associa eventos pelo primeiro identificador disponível entre `correlation_id`, `partition_key` e `id`. Para chaves repetidas vale o último evento lido na amostra. Use um identificador por caso. A taxa é a razão entre casos iguais e casos distintos da referência. Casos ausentes reduzem a nota. Extras são reportados separadamente. Uma referência vazia após o filtro retorna HTTP 400. O limite de leitura chega a 50 mil eventos por stream e é aplicado antes do filtro de tipo.

Configure `compare_fields` e `ignore_fields` para separar campos relevantes de timestamps ou IDs voláteis. Uma diferença textual não indica necessariamente perda de qualidade. Compare campos objetivos ou avalie respostas abertas com critérios humanos calibrados, como sugere o [guia de avaliação da OpenAI](https://developers.openai.com/api/docs/guides/evaluation-best-practices). O [juiz de schemas](schema-governance.md) atua em outro fluxo. Use exemplos anonimizados porque os relatórios podem guardar os valores divergentes em `_sys.evals`.

## Preços por modelo

Em **AI Gateway & Spend**, escolha o modelo no Playground. Em **Encoding** informe o preço de entrada. Em **Decoding** informe o de saída. Ambos são expressos em USD por milhão de tokens. Para editar o padrão marque **Edit default**. **Use default** remove a exceção do modelo. Zero é uma tarifa válida, inclusive para modelos locais. O valor inicial de US$ 1 / US$ 3 serve de exemplo. Confira as tarifas do seu provedor.

Na API envie inteiros em milionésimos de dólar por milhão de tokens. Este exemplo define US$ 2,50 para entrada e US$ 7,50 para saída. Para editar o padrão use `"model":"*"`. Envie `"pricing":null` para remover a exceção ou restaurar o padrão inicial.

```sh
url=http://127.0.0.1:8080/admin/v1/ai/pricing
curl -fsS -X PUT "$url" -H 'Content-Type: application/json' \
  -d '{"model":"chaski-echo","pricing":{"input_per_1m_usd_micros":2500000,"output_per_1m_usd_micros":7500000}}'
curl -fsS "$url"
```

A ordem de busca é modelo informado na resposta, nome solicitado, padrão. O arquivo local `ai-pricing.json` conserva as tarifas entre reinícios. As alterações valem para os próximos cálculos. Os contadores em memória recomeçam após reiniciar. Cada parcela é truncada para microdólares inteiros, portanto chamadas muito pequenas podem aparecer com custo zero.

```text
USD ≈ (tokens de entrada × tarifa de entrada + tokens de saída × tarifa de saída) / 1.000.000
8 × 2,50 + 10 × 7,50 = 95 microdólares = US$ 0,000095
```

Consulte `/admin/v1/ai/stats`. A auditoria de chat identifica modelo solicitado e reportado, provedor, tokens, custo e cache. O cache local registra custo adicional zero e pode repetir os tokens da resposta original. Embeddings entram nos totais conforme o uso informado. Sem dados de uso, a estimativa pode ser zero. A reserva inicial por chave virtual é fixa em 500 microdólares para chat e 100 para embeddings. O valor final pode exceder a reserva. Não use como teto financeiro rígido. Tarifas por faixa, descontos, leitura de cache do provedor e impostos exigem conciliação externa.

## Testes locais adicionais

```sh
cargo build --locked -p chaski-server
python3 -m pip install requests 'websockets>=15' 'cryptography>=42' playwright
python3 -m playwright install chromium
python3 tools/check_pricing.py
python3 tools/check_schema_governance.py
# Com o executável Vault instalado
PYTHONPATH=sdks/python python3 tools/check_sealed.py
```

Defina `CHASKI_BIN` se o binário estiver fora de `target/debug` ou `CHROMIUM_BIN` para usar um navegador instalado. Para validar o juiz localmente configure `CHASKI_TEST_MODEL` com um modelo disponível no Ollama em 127.0.0.1:11434.

## Quando vale a pena habilitar

- **Fila leve**. Para um trabalhador ocupado, use um grupo durável, uma mensagem em trânsito por trabalhador, ACK após concluir, prazo de visibilidade maior que o processamento e retenção maior que a indisponibilidade. Implemente idempotência para reentregas. [Pulsar](https://pulsar.apache.org/docs/next/concepts-messaging/) descreve o papel do timeout e do NACK. Consulte [entrega e recuperação](delivery.md).
- **Contratos e segurança**. Teste a compatibilidade com versões que ainda serão reproduzidas, conforme a [Confluent](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html). Para agentes com dados sensíveis consulte [credenciais e criptografia](stream-access.md).
- **Custos e qualidade**. Chaves por agente e tarifas separadas permitem atribuir consumo, como em [LiteLLM](https://docs.litellm.ai/docs/proxy/model_cost_map). Meça também custo por caso correto. Use canário com critérios de parada definidos, seguindo o padrão de [análise progressiva](https://argo-rollouts.readthedocs.io/en/latest/features/rolloutplugin/specification/).
- **Orquestração**. Use [sagas](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/saga-patterns.html) quando cada etapa tiver uma compensação definida. Para operações sensíveis, considere [aprovação humana](https://docs.langchain.com/oss/javascript/deepagents/overview).
- **Conhecimento e integração**. Meça ganho de recuperação e custo de indexação antes de adotar [GraphRAG](https://microsoft.github.io/graphrag/index/methods/). Compartilhe contratos de canais via [AsyncAPI](https://www.asyncapi.com/docs/concepts/channel). A existência desses padrões não certifica interoperabilidade ou desempenho deste servidor em produção.
