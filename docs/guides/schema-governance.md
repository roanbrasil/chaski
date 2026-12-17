# Governança opcional de schemas

O servidor completo aplica a política ao registrar versões HTTP, alterar metadados, registrar ferramentas e importar componentes ou payloads inline via AsyncAPI. A chamada Rust direta a `SchemaRegistry` permanece independente. Nenhum evento de negócio passa pelo modelo durante a publicação ou a leitura.

## Ativação

```sh
export CHASKI_SCHEMA_SECURITY=enforce
export CHASKI_SCHEMA_JUDGE=advisory
export CHASKI_SCHEMA_TRANSPORT=openai
export CHASKI_SCHEMA_MODEL=qwen3:4b-instruct-2507-q4_K_M
export CHASKI_SCHEMA_ENDPOINT=http://127.0.0.1:11434/v1/chat/completions
export CHASKI_SCHEMA_TIMEOUT_SECONDS=30
cargo run -p chaski-server
```

Ambas as políticas começam em `off`. O filtro funciona sem avaliador. Em `advisory`, o servidor informa o resultado e continua a validação convencional. Em `enforce`, o filtro recusa segredos conhecidos e padrões de injeção com HTTP 422. O avaliador exige `allow`. Os pareceres `block` e `review` produzem 409 e exigem nova submissão. Não há fila persistente de aprovação. Falha, resposta inválida ou tempo excedido retornam 503 no modo obrigatório. A aprovação do modelo nunca substitui a validação de compatibilidade.

```sh
curl -sS http://127.0.0.1:8080/subjects/orders-value/versions \
  -H 'Content-Type: application/json' \
  -d '{"schemaType":"JSON","schema":"{\\"type\\":\\"number\\",\\"description\\":\\"Gross price\\"}"}'
```

Inspecione `governance.security`, `judge`, `previous_version` e `rejected` na resposta do registro. Consulte a configuração efetiva em `/llmapi.json`. O filtro é heurístico. Mesmo quando apenas o juiz está ativo, conteúdo suspeito detectado na versão anterior ou proposta é retido localmente (`withheld`). Valide o provedor para o nível de confidencialidade de nomes e descrições antes de habilitar. A projeção JSON/Avro inclui estrutura, nomes, tipos e descrições. Exclui exemplos e defaults. Para Protobuf apenas comentários de linha e descrição de metadados vão ao avaliador. O esquema original continua armazenado pelo registro.

## Adaptadores

O servidor seleciona um transporte por processo. A configuração aceita HTTPS ou HTTP em IP literal de loopback. O destino fica fixo na inicialização, sem proxy ou redirecionamento. Para autenticar o serviço remoto, use `CHASKI_SCHEMA_API_KEY` como segredo de ambiente. O prazo padrão é de 15 segundos por parecer, configurável de 1 a 120.

| Transporte | Contrato |
|---|---|
| `openai` | Chat Completions compatível, com saída JSON no conteúdo da primeira resposta |
| `webhook` | POST com `request_id` e `contract`. O serviço responde 200 com o parecer JSON |
| `mcp` | JSON-RPC sem sessão, `tools/call` com ferramenta `review_schema`, argumento `contract` e retorno em `result.structuredContent` |
| `a2a` | JSON-RPC `message/send`, skill `review_schema`, estado `TASK_STATE_COMPLETED` e parecer em `result.artifacts[0].parts[0].data` |
| `events` | Pedido no stream `default/_sys.schema.review`, resposta assinada em stream temporário |

O parecer deve conter exatamente `{"decision":"allow"}`, `{"decision":"review"}` ou `{"decision":"block"}`. O contrato contém `version`, `before` e `after`. Na primeira versão, `before` é nulo. Microsoft Agent Framework, Google ADK, LangGraph, OpenAI Agents SDK ou outro orquestrador podem implementar esse contrato via serviço, ferramenta ou agente. O suporte é pelo protocolo. Os SDKs não são instalados no broker. MCP com sessão ou retorno SSE e A2A com tarefas pendentes requerem um adaptador.

## Resposta assíncrona

Configure `CHASKI_SCHEMA_TRANSPORT=events` e `CHASKI_SCHEMA_PUBLIC_KEY` com os 32 bytes públicos Ed25519 em Base64 padrão. Guarde a chave privada apenas no avaliador. O stream de pedidos é criado com retenção de uma hora e 64 MiB. Aplique controle de leitura, pois o pedido contém descrições. A assinatura protege o parecer, sem criptografar o pedido.

Receba por gRPC Subscribe, SSE ou WebSocket. O payload tem `request_id`, `reply_stream` e `contract` como texto JSON. Calcule SHA-256 dos bytes UTF-8 exatos de `contract`, sem reserialização. Assine as quatro linhas abaixo unidas por LF, sem LF final.

```text
chaski.schema.v1
<request_id>
<sha256 em hexadecimal minúsculo>
<decision>
```

Publique por gRPC ou REST no `reply_stream`, com `correlation_id` igual ao pedido e payload `{"decision":"allow","signature":"<Base64>"}`. O transporte usa mensageria assíncrona. A requisição de registro aguarda o parecer até o prazo. Uma resposta inválida não aprova a versão. Proteja também o acesso ao stream de resposta contra interrupções indevidas.

## Limites e testes

Os limites atuais são 256 KiB por schema, 64 KiB para a projeção, 64 KiB para a resposta HTTP e 32 contratos por importação governada. Revisões concorrentes podem retornar 503 com `review_busy`. Use espera progressiva. Ferramentas e importações passam por revisão antes da gravação, sem transação única para toda a importação.

```sh
cargo test --locked -p chaski-server --test delivery_restart
cargo build --locked -p chaski-server
CHASKI_BIN="${CARGO_TARGET_DIR:-target}/debug/chaski-server" python3 tools/check_schema_governance.py
```

O teste Python usa requests, cryptography e websockets 15. Ele inicia servidores locais provisórios, simula provedores e valida respostas adulteradas. Defina `CHASKI_TEST_MODEL` para incluir o modelo local na porta 11434. Avalie falsos positivos e negativos com contratos próprios antes de exigir aprovação automática.
