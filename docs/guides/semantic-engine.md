# Cache semântico, conhecimento e roteamento

No perfil completo, o AI Gateway decide se pode reutilizar uma resposta. O ChaskiDB informa quando o conhecimento visível mudou. A prévia de assinaturas calcula candidatos sem publicar, reservar agentes, modificar offsets ou confirmar entregas. O perfil lightweight continua sem esses endpoints.

## Validade das respostas

O cache exato atende requisições com temperatura zero. O aproximado usa similaridade por cosseno com vetores locais de palavras e trigramas. A configuração padrão do servidor conserva o comportamento anterior, com limiar 0,85, 512 entradas por cache e validade de cinco minutos. Use `CHASKI_SEMANTIC_CACHE=off` para desligar a aproximação no servidor. O cache exato continua disponível. O cache de prévia de assinaturas é separado.

A autorização, a reserva de orçamento e os filtros de entrada precedem a consulta. O escopo de reutilização inclui namespace, agente, hash da chave virtual, tarefa, modelo, mensagens anteriores, parâmetros de saída e versões de conhecimento e configuração. Apenas o último turno do usuário admite variação. Números e alguns marcadores explícitos de negação exigem texto idêntico. A regra é conservadora e limitada. Duas frases afirmativas com significados opostos ainda podem parecer próximas. Desligue a aproximação em aplicações que exigem equivalência exata.

Use chaves virtuais distintas e um perímetro autenticado para clientes diferentes. Chamadas sem chave com os mesmos cabeçalhos compartilham o escopo anônimo. Cabeçalhos fornecidos pelo próprio chamador não provam identidade. Não use conteúdo reutilizado como autorização para ações externas.

### Reproduzir em uma instância descartável

```bash
export BASE=http://127.0.0.1:8080
ask() {
  curl -fsS "$BASE/ai/v1/chat/completions" -H 'Content-Type: application/json' \
    -H 'X-Chaski-Namespace: demo' -H 'X-Chaski-Task-Id: ranking' \
    -d '{"model":"chaski-echo","temperature":0.2,"messages":[{"role":"user","content":"nearest hotels"}]}' | jq -r .id
}
ask
ask
curl -fsS "$BASE/v1/db/nodes" -H 'Content-Type: application/json' \
  -d '{"id":"hotel-f","namespace":"demo","kind":"Hotel","content":"New hotel near YUL"}'
curl -fsS "$BASE/v1/db/revision?namespace=demo"
ask
```

As duas primeiras chamadas reutilizam o mesmo ID. A última gera outro. O provedor echo simula a resposta. Este teste verifica a invalidação e não calcula distâncias.

O contador persistido avança junto com cada escrita de registro no redb. Uma operação com vários registros pode avançá-lo várias vezes. Não use esse contador como offset do broker ou versão de uma transação distribuída. Para reutilização local, uma versão opaca muda sob o mesmo bloqueio que atualiza o grafo em memória e também muda após reinício. O gateway verifica a versão antes de aceitar um acerto e antes de armazenar uma resposta. Se o banco estiver ocupado na leitura da versão, a chamada segue sem reutilização. Uma inferência já iniciada pode terminar com o contexto anterior. Ela não preenche a nova versão.

Cada alteração do grafo invalida logicamente as respostas do namespace inteiro, inclusive quando um registro novo passa a ser candidato. Entradas antigas podem ocupar espaço até expirar ou serem substituídas. Dependências externas, mudança de validade apenas pelo relógio e alterações internas do provedor exigem um sinal explícito de revisão ou invalidação. A biblioteca expõe `set_revision_source` e `invalidate_responses`. As métricas separam os resultados: `chaski_ai_gateway_cache_hits_total` conta acertos, `chaski_ai_gateway_cache_misses_total` conta buscas sem resposta parecida, e `chaski_ai_gateway_cache_stale_total` conta respostas encontradas mas recusadas por serem anteriores a uma mudança. `chaski_ai_gateway_cache_fills_refused_total` conta respostas não guardadas porque houve uma mudança durante a chamada ao modelo. Plugins de cache existentes precisam implementar `lookup_scoped` e `store_scoped` para voltar a servir acertos no gateway. O comportamento de compatibilidade ignora plugins sem suporte a escopo.

## Avaliar seletivamente um ranking

```bash
curl -fsS "$BASE/v1/db/impact" -H 'Content-Type: application/json' -d '{
  "k":3, "revision":7, "previous_revision":7,
  "rows":[
    {"id":"A","rank":1000,"projection":"Hotel A"},
    {"id":"B","rank":2000,"projection":"Hotel B"},
    {"id":"C","rank":3000,"projection":"Hotel C"}
  ],
  "change":{"state":"eligible","row":{"id":"F","rank":500,"projection":"Hotel F"}}
}'
```

Neste exemplo o cliente já verificou quatro estrelas, estabelecimento aberto e distância ao mesmo aeroporto em metros. O resultado é `{"invalidate":true,"reason":"enters_ranking"}`. A projeção contém os campos efetivamente exibidos. Uma mudança de telefone que mantém a projeção, a elegibilidade e a distância não exige revalidação.

| Evento | Resultado |
|---|---|
| Candidato elegível a 20 km com três posições preenchidas | keep |
| Candidato elegível com vaga livre | enters_ranking |
| Empate na distância | Desempate por ID crescente |
| Exclusão de B com `{"state":"excluded","id":"B"}` | selected_changed |
| Dados insuficientes, mudança de política ou referência | Envie `{"state":"unknown"}` para revalidate |
| Revisão anterior diferente da revisão do resultado | revalidate |

O endpoint é uma função sem estado. O chamador fornece o snapshot completo dos primeiros k itens, a versão e a imagem depois de uma mudança individual. Use a mesma ordenação por inteiro crescente e ID. O chamador controla a continuidade do fluxo, filtra duplicatas, calcula a elegibilidade e aplica a decisão. Não há ligação automática entre esse cálculo seletivo e a invalidação ampla do gateway. Para mudanças em lote ou que afetam várias entidades de uma só vez, recalcule a consulta.

### Descrever a consulta

`/v1/db/impact/query` avalia o filtro, a ordenação e a projeção. O chamador envia a consulta e as propriedades, sem calcular elegibilidade nem posição:

```bash
curl -fsS "$BASE/v1/db/impact/query" -H 'Content-Type: application/json' -d '{
  "query":{
    "k":2,
    "filters":[{"field":"stars","op":"gte","value":4},{"field":"open","op":"eq","value":true}],
    "order":[{"field":"rating","direction":"descending"},{"field":"km"}],
    "projection":["name"]
  },
  "revision":7, "previous_revision":7,
  "rows":[
    {"id":"A","properties":{"stars":4,"open":true,"rating":9.1,"km":3,"name":"Hotel A"}},
    {"id":"B","properties":{"stars":5,"open":true,"rating":8.7,"km":1,"name":"Hotel B"}}
  ],
  "change":{"state":"transition","id":"F","before":null,
            "after":{"stars":4,"open":true,"rating":9.0,"km":9,"name":"Hotel F"}}
}'
```

O resultado é `{"invalidate":true,"reason":"enters_ranking"}`. Com três estrelas em F, seria `keep`.

- **Filtros:** os mesmos da busca do ChaskiDB, combinados por AND, com caminhos como `sla.limit`.
- **Ordenação:** números ou textos, com desempate por ID crescente. Textos são comparados byte a byte.
- **Mudança:** `transition` traz o estado antes e depois, e `current` só o novo. `null` indica que a entidade não existe. Use `policy_changed` quando a consulta ou uma política mudar.
- **Dados que faltam:** se uma propriedade usada pela consulta não vier, a resposta é `revalidate`. Envie `null` para uma propriedade sem valor. Uma propriedade `null` não pode ser usada para ordenar.
- **Eventos atrasados ou repetidos:** a revisão anterior não coincide com a do resultado, e a resposta é `revalidate`.

## Simular assinaturas

```bash
curl -fsS "$BASE/admin/v1/agents" -H 'Content-Type: application/json' \
  -d '{"namespace":"demo","agent_id":"geo"}'
curl -fsS "$BASE/admin/v1/agents/subscriptions/preview" -H 'Content-Type: application/json' -d '{
  "namespace":"demo","stream_id":"poi-demo","contract_version":"v1",
  "intent":"hotel coordinates changed","attributes":{"province":"QC"},
  "subscriptions":[{"agent_id":"geo","interest":"hotel coordinates changed",
                    "min_similarity":0.8,"requires":{"province":"QC"}}]
}'
```

A primeira resposta inclui `dry_run=true`, `cache_hit=false` e `candidates=["geo"]`. Repita a prévia para observar um acerto. Mude a província para ON e a lista ficará vazia. Os filtros comparam strings por igualdade e são combinados por AND. Use campos estruturados para restrições obrigatórias. O limite é 128 assinaturas por requisição. O cache FIFO guarda até 512 hashes e listas de índices, sem guardar o corpo do evento. O resultado é uma lista ordenada sem duplicatas.

O hash considera o corpo completo desserializado, inclusive contrato, stream, namespace e assinaturas. A cada consulta o registro verifica disponibilidade, capacidade e circuito. Os identificadores de stream e contrato são dados de simulação. A prévia não consulta permissões de consumo, não cria inscrições persistentes e não entrega payloads. Não envie segredos nem eventos cifrados para classificação. Para entrega real continuam valendo as [autorizações do stream](stream-access.md).

A similaridade ignora palavras que invertem o sentido: "pagamento aprovado" e "pagamento nunca aprovado" recebem quase a mesma nota. Por isso duas regras descartam candidatos antes da nota, também com embeddings próprios:

- **Negação:** o evento e o interesse precisam ambos ter uma negação explícita, ou nenhum dos dois. As listas cobrem português, inglês, francês e espanhol. Em português, "no" também é preposição e conta como negação. Prefira "em" no texto do interesse e do evento.
- **Números:** o evento precisa conter todos os números do interesse. Um interesse sem números aceita qualquer evento.

As regras só descartam. Antônimos sem negação, como "aberto" e "fechado", dependem da nota. Para condições obrigatórias, use `requires`. Compare limiares com os seus próprios exemplos rotulados:

```bash
CHASKI_BIN=target/release/chaski-server PYTHONPATH=sdks/python python3 tools/check_subscription_matching.py
```

## Testes e medição

```bash
cargo test --locked -p chaski-db --test impact
cargo test --locked -p chaski-gateway-ai --test semantic_cache_tests
cargo test --locked -p chaski-server --test knowledge_cache
cargo build --locked --release -p chaski-server
python3 tools/bench_semantic.py --binary target/release/chaski-server --count 300
```

O benchmark inicia servidores temporários, verifica a opção de desligamento, alterna versões de contrato e repete cada pedido. Usa 10 e 100 assinaturas com metade dos agentes elegíveis. Mede HTTP local, serialização da resposta e seleção. Não mede entrega com ACK, precisão multilíngue nem custo de inferência. Os testes de ranking comparam 180 combinações com a ordenação completa. O conjunto é sintético.

### Mudanças de inscrição

Após medir a latência, o script registra 20 agentes em outro namespace e executa
100 passos com dois pedidos por passo. Ele inclui, restringe e remove interesses,
altera a província do evento e avança a versão do contrato. Em cada resposta,
confere os destinatários pela igualdade da província e verifica se aquela
combinação já apareceu no cache. As 200 chamadas ficam fora dos percentis.
Uma divergência encerra o processo com erro. Todos os interesses têm o mesmo
texto para isolar o efeito das mudanças estruturadas.

### Como avaliar uma futura troca de modelo

O [DISPS](https://doi.org/10.1109/ICDE65706.2026.00103) estuda tópicos que evoluem.
O [Drift-Adapter](https://aclanthology.org/2025.emnlp-main.805/) avalia a adaptação
de consultas a um índice anterior. Para avaliar uma migração no broker, mantenha
o mesmo evento, conjunto de inscrições e política. Compare três listas em sombra,
sem enviar mensagens.

1. Calcule A com o modelo anterior.
2. Calcule B após reconstruir todas as representações com o novo modelo.
3. Calcule C com a estratégia de migração proposta.

A diferença entre A e B mostra a mudança de comportamento do modelo. Os membros
de B ausentes em C indicam omissões de migração. Os membros adicionais de C
indicam inclusões indevidas em relação à referência. Avalie a qualidade de B
com casos rotulados independentes. Vetores de igual dimensão podem representar
eixos diferentes. Separe as chaves por revisão do modelo e pré-processamento,
e revalide permissões antes de qualquer entrega. A prévia atual usa um único
encoder local fixo. Esse protocolo de comparação é uma proposta.

## Referências e limites

A separação de vocabulários já aparece no [S-ToPSS, VLDB 2003](https://www.vldb.org/conf/2003/papers/S36P06.pdf). O [trabalho sobre tópicos em evolução](https://ieeexplore.ieee.org/document/11629459) motiva testar mudanças de assinatura. O [Neural Router](https://arxiv.org/abs/2605.25701) descreve matching com LLM. A prévia aqui usa apenas cálculo local determinístico. A [documentação de cache do RedisVL](https://redis.io/docs/latest/develop/ai/redisvl/api/cache/) oferece outra referência para separar filtros e similaridade. Nenhum desses componentes é dependência de execução.

## Comparar efeitos entre fontes

A biblioteca Rust `chaski_agents::semantic_effect` oferece uma comparação opcional e local. O consumidor guarda cada evento original, resolve a entidade e consulta o último efeito confirmado no seu registro durável. Em seguida chama `compare(&confirmado, &recebido, Some(&politica))`. Sem política explícita, a função nunca recomenda reaproveitar um efeito.

Para duas fontes que relatam o fechamento do mesmo hotel, use o mesmo identificador de ocorrência, a mesma revisão do estado e um efeito canônico que inclua os parâmetros relevantes. O par de origem e ID do evento identifica a evidência individual. A janela usa o horário do evento em milissegundos e inclui o instante limite.

| Retorno | Interpretação |
|---|---|
| `Replay` | A mesma origem repetiu o mesmo evento normalizado. |
| `Corroborated` | Outra evidência confirma o efeito. Preserve ambas as fontes. |
| `Review` | A informação é incompleta, tardia ou contraditória. Reconcilie antes de agir. |
| `Independent` | Siga o processamento normal, incluindo autorização e controles de idempotência. |

Um fechamento temporário e um permanente na mesma ocorrência exigem revisão. A reabertura incrementa a revisão. Um fechamento posterior constitui uma nova ocorrência. O consumidor precisa verificar a revisão vigente antes de aproveitar a recomendação e coordenar os efeitos externos com o registro durável. A comparação não grava estado, concede acesso, altera a entrega ou dá ACK.

Execute `cargo test -p chaski-agents --test semantic_effect` para reproduzir os casos sem rede ou modelo.

## Optional consumer batching under load

Use `chaski_agents::backpressure` on a bounded batch from one ordered consumer partition. The default `Policy::EveryEvent` yields one delivery per operation. A projection that needs only the latest complete state can opt in when lag grows.

```rust
use chaski_agents::backpressure::{batches, Policy, Snapshot};

let events = [Some(1), Some(2), None, Some(3)];
let plan = batches(&events, Policy::LatestSnapshot, |event| {
    event.map(|revision| Snapshot {
        scope: "org1/orders/partition0/v1",
        entity: "order-7",
        revision,
    })
});
assert_eq!(plan.map(|group| group.len()).collect::<Vec<_>>(), [2, 1, 1]);
```

Classify from trusted contracts. Return `None` for payments, deltas, deletes, commands, and ambiguous events. A change in scope or entity, a non-increasing revision or an unknown event breaks the run. Keep audit groups on the default policy.

Apply the last delivery of each group and durably record its revision before acknowledging each original delivery in order. Stop on failure. Guard against stale revisions and duplicate effects on redelivery, including after a crash between acknowledgments. The iterator borrows the input and never edits the log, commits offsets, or sends ACKs. Recovery and idempotency belong to the consumer.

After a restart, an unacknowledged delivery can remain invisible until its lease expires. Later offsets may arrive first. For order-sensitive projections, buffer gaps and restore partition order before planning batches, or use individual delivery with one in-flight record. Never treat arrival order as revision order. The snapshot_restart integration test exits a broker process after two ACKs, checks all pending retries and independently replays the ordered audit stream.

### Ordered recovery after a partial ACK

For a single contiguous, unfiltered sequence owned by one consumer, create
`SequenceBuffer::new(first_uncommitted, capacity)` from a durable checkpoint.
Call `offer(delivery.sequence, delivery)` before grouping snapshots. If 5 and 4
arrive before 3, only the call for 3 releases work, in order 3, 4, 5. Persist the
result and checkpoint before acknowledging each original delivery. An empty
result means wait. The buffer itself is volatile and never acknowledges anything.

Bound capacity by the delivery window and monitor lease expiry.
Size the recovery visibility timeout above the remaining old lease plus retry
polling and durable processing time. Equal timeouts can cause a newly held
delivery to expire just as the missing one returns. On a full window,
an expired lease, a persistent gap or reassignment, stop processing, recover held
handles with `into_pending()` and arrange redelivery from the checkpoint. Handle
rejected items explicitly. A past sequence alone does not prove durable success.
A filtered feed, shared partition or permanent gap can stall indefinitely.
Use ordinary delivery for those cases. See the executable restart example in
`crates/chaski-agents/tests/snapshot_restart.rs`.

## Pinning the preview matcher

Clients of `POST /admin/v1/agents/subscriptions/preview` can send
`Chaski-Matcher: hash-cosine-256-v2`. A mismatch returns 409 before cache lookup.
Duplicate headers received as separate values return 400. Unpinned requests
use the running matcher. Both successful and incompatible responses report
the current matcher in that header. Require the exact expected response header
before trusting results, especially through proxies and during mixed-version
rollouts. Do not silently retry without a pin.

The cache digest includes the server matcher revision and the request, including
the caller's contract version. A matcher revision covers tokenization, feature
hashing, dimensionality, normalization and scoring. Bump it when those semantics
change. Run identical recorded cases against isolated old and new servers,
compare candidate additions and omissions and review differences before
changing the client pin. This checks compatibility for a dry run only. It does
not migrate vectors, grant access, freeze registry membership or deliver messages.
