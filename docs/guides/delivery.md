# Entrega, retenção e recuperação no Chaski

## Antes de atualizar

Revise `retention_max_age_ms`, `retention_max_bytes` e `compaction_enabled` nos streams existentes. A manutenção agora executa essas configurações automaticamente. Pare o broker e faça uma cópia consistente do diretório de dados antes da primeira execução. Preserve os segmentos e o arquivo `meta.redb` juntos. Teste a restauração em um diretório separado. Desativar a limpeza posteriormente não recupera dados removidos.

## Criar e inspecionar um stream

Em um ambiente local de teste, execute `cargo run -p chaski-server`. Em outro terminal, crie um stream de pedidos com quatro partições, sete dias de retenção e orçamento de 1 GiB por partição.

```sh
base=http://127.0.0.1:8080
streams=$base/admin/v1/streams
orders=$streams/default/orders
curl -fsS "$streams" -H 'Content-Type: application/json' -d '{
  "name":"orders","partitions":4,"retention_max_age_ms":604800000,
  "retention_max_bytes":1073741824,"sync_on_publish":true,
  "compaction_enabled":false,"visibility_timeout_ms":30000
}'
curl -fsS "$base/v1/namespaces/default/streams/orders/events" \
  -H 'Content-Type: application/json' -d '{
  "id":"order-42-accepted","source":"agent://orders","type":"order.accepted",
  "partition_key":"order-42","correlation_id":"checkout-7",
  "payload":{"order":42}
}'
curl -fsS "$orders"
```

O consumidor deve confirmar a entrega somente após persistir o resultado. O ACK retira a entrega da lista de pendências daquele grupo. O registro continua disponível no log enquanto a política de armazenamento permitir.

| Configuração | Efeito |
|---|---|
| `sync_on_publish=true` | Usa `sync_data` no log local antes do recibo de uma publicação imediata. O padrão usa sincronização periódica. |
| `retention_max_age_ms` | Considera o maior timestamp de cada segmento. Zero desativa o limite. Relógios incorretos dos produtores afetam a expiração. |
| `retention_max_bytes` | Aplica-se por partição aos arquivos de segmento. Índices e metadados ocupam espaço adicional. Zero desativa o limite. |
| `compaction_enabled` | Preserva a última versão de cada chave e todos os eventos sem chave. Uma chave com payload de zero bytes remove a chave. |
| `visibility_timeout_ms` | Define o prazo da entrega. Zero usa 30 segundos. Ajuste para exceder o tempo normal do processamento. |

O broker inicia uma rodada de manutenção 60 segundos após a inicialização e espera 60 segundos entre rodadas. O primeiro limite atingido pode remover segmentos inteiros, inclusive de grupos atrasados. O broker fecha um segmento ativo vencido ou maior que o limite, mesmo sem novas publicações. Um limite menor que um segmento pode eliminar todo o seu conteúdo. Reserve margem sobre os 64 MiB padrão de rotação. A compactação lê uma partição em memória e prepara a substituição em disco, preservando números de sequência. Dimensione memória e espaço temporário antes de habilitá-la. Evite compactar históricos de auditoria.

## Distribuição, recuperação e replay

O roteamento usa XXHash3 da chave módulo número de partições. Sem chave, usa round-robin. O número de sequência começa em 1 por partição. A ordem de gravação não determina a ordem de conclusão dos consumidores. Para processar em série, limite a uma entrega pendente por consumidor e torne o efeito externo idempotente.

Um grupo durável distribui as partições por ordem de entrada dos assinantes locais. A entrada e a saída de consumidores alteram a atribuição. Quando há mais consumidores que partições, alguns aguardam. Na troca, uma entrega já emitida continua pendente até confirmação ou expiração. A posição de despacho e a entrega pendente compartilham uma transação redb. O offset confirmado fica antes da menor sequência ainda pendente, mesmo quando um ACK posterior chega primeiro.

Para aumentar o número de partições, pause produtores com chave, drene o trabalho e execute o PATCH. Verifique os consumidores e retome a publicação. O módulo muda e uma chave pode passar a outra partição. O histórico permanece na partição original. A redução é rejeitada e o limite administrativo é 4096.

```sh
curl -fsS -X PATCH "$orders" -H 'Content-Type: application/json' -d '{"partitions":6}'
curl -fsS "$orders/consumers"
curl -fsS "$orders/consumers" -H 'Content-Type: application/json' \
  -d '{"group":"billing","partition":0,"from":"sequence","sequence":12}'
```

O POST define a próxima leitura de uma partição de um grupo inativo sem pendências nessa partição. Repita para cada partição desejada. Guarde os offsets anteriores. Para voltar a um offset confirmado N, solicite a sequência N+1. Reprocessar pode repetir efeitos externos.

| `from` | Posição |
|---|---|
| `earliest` | Primeiro registro ainda disponível |
| `latest` | Final atual, aguardando novas publicações |
| `sequence` | Primeira sequência disponível maior ou igual a `sequence` |
| `timestamp` | Primeira sequência com timestamp maior ou igual a `timestamp_ns` em nanossegundos Unix. Sem correspondência, acompanha novas publicações. |

Em assinaturas duráveis, a posição inicial só vale se o grupo ainda não tiver cursor na partição. Por gRPC, use `Ack` e `Nack`. Em `SubscribeBidi`, ligue `report_failed_answers` na assinatura para receber um `Delivery` com `failed_answer` quando um ACK ou NACK não tem efeito. Por SSE com `group`, responda cada entrega com `POST /v1/namespaces/{ns}/streams/{stream}/ack` ou `/nack`, enviando `group` e `delivery_id`; o NACK aceita também `reason` e `retry_delay_ms`. Por WebSocket com `group`, envie `{"ack": "<delivery_id>"}` ou `{"nack": "<delivery_id>"}` na mesma conexão; a resposta traz o mesmo identificador. `acknowledged: false` indica que a entrega não está mais pendente: já foi confirmada, expirou ou é desconhecida. Para inspeção efêmera, use SSE sem grupo em `/v1/namespaces/default/streams/orders/subscribe?from=timestamp&timestamp_ns=1700000000000000000`. Uma tentativa recebe novo identificador. Um ACK da tentativa anterior perde validade. O NACK permite reagendar com atraso ou encaminhar para `orders.dlq`. Caso o registro tenha expirado ou sido compactado, o broker registra um aviso e retira a pendência sem entregar outro registro em seu lugar.

## Monitoramento e agentes

![Atraso de um grupo no painel local](../assets/consumer-lag.png)

Em **Streams & Live Tail → Consumer Groups**, o painel consulta a API a cada cinco segundos. A diferença entre o fim da partição e o offset confirmado inclui lacunas causadas por compactação, retenção e ACKs fora de ordem. Consulte também `in_flight_count`. O atraso é uma distância entre offsets e pode exceder a quantidade de mensagens disponíveis.

```sh
python3 tools/consumer_advisor.py orders billing --seconds 30 --horizon 300
python3 tools/consumer_advisor.py orders billing --budget-bytes 4294967296 --model "$MODEL"
```

O diagnóstico usa duas amostras do broker local e extrapolação linear. O orçamento refere-se ao tamanho do stream, sem medir o espaço livre do disco. Uma mudança de carga ou um reset pode invalidar a tendência. A opção de modelo envia apenas métricas e índices de partição para uma API compatível com OpenAI em 127.0.0.1, porta 11434. Se a consulta falhar, o relatório numérico continua disponível. Nenhuma recomendação altera o broker.

Os capítulos 1 e 2 de *Event-Driven Agentic Architecture* orientaram a separação entre o estado privado dos agentes e os fatos publicados. Publique resultados de negócio com contrato e identificador estável. Preserve `correlation_id` ao longo do fluxo. Uma mensagem na DLQ usa o evento de origem como `causation_id` e conserva a correlação ou usa o ID original quando ela falta. O motivo fica em `x-chaski-dlq-reason`. Evite incluir segredos nesse motivo.

## O que validar em uma falha

- Um recibo com sequência 0 indica agendamento persistido. A promoção grava no log, persiste o recibo e só então remove o agendamento. Uma interrupção entre gravação e recibo ainda pode causar duplicação.
- A deduplicação usa namespace, stream e ID, com verificação do hash do payload. Mantenha uma chave idempotente também no sistema que recebe o efeito.
- A coordenação de grupos é local. O teste de três nós cobre o armazenamento Raft, eleição e troca de líder. A publicação comum usa um log local separado. Não há confirmação distribuída equivalente a `acks=all`.
- O teste de encerramento forçado verifica queda de processo. Perda de energia, corrupção do volume, replicação de metadados de consumidores e leitura transparente de arquivos S3 ficam fora dessa garantia.

## Testes reproduzíveis

```sh
(cd web && npm ci && npm run build)
cargo fmt --all -- --check
cargo clippy --workspace --locked --all-targets -- -D warnings
cargo test --locked --workspace --no-fail-fast
cargo test --locked -p chaski-server --test delivery_restart
cargo build --locked -p chaski-server
python3 -m playwright install chromium
CHASKI_BIN="${CARGO_TARGET_DIR:-target}/debug/chaski-server" python3 tools/check_delivery.py
```

O último teste requer Playwright para Python. Ele usa diretório temporário, portas locais e Chromium. Para validar o modelo local, defina `CHASKI_TEST_MODEL`. Para usar um Chromium instalado separadamente, defina `CHROMIUM_BIN`. Aguarde pelo menos um ciclo real de manutenção.

Os testes cobrem colisões de agendamento, publicações concorrentes, ACK fora de ordem, troca de consumidor, troca interrompida de segmentos e recuperação depois de encerrar o servidor antes do ACK. O teste de navegador verifica o atraso de 2 para 0 e compara streams com retenção, compactação e sem limpeza.

## Referências de projeto

- [Kafka e compactação](https://kafka.apache.org/design/) e [estratégias de atribuição de partições](https://kafka.apache.org/36/configuration/consumer-configs/).
- [JetStream e consumidores duráveis](https://docs.nats.io/nats-concepts/jetstream/consumers).
- [RabbitMQ e a separação entre recibos de publicação e ACKs de consumo](https://www.rabbitmq.com/docs/confirms).

## Recuperar recibos após reiniciar um nó independente

Na primeira abertura após a atualização, reserve tempo para ler os segmentos retidos. O broker sincroniza os arquivos recuperados antes de confirmar os recibos no banco de metadados. A posição antiga em `settled_v1` podia avançar sobre lacunas. Por isso o broker inicia uma nova referência em `settled_v2`. Lotes atrasados não fazem essa posição recuar. Se faltar uma sequência, as confirmações posteriores aguardam a lacuna ser preenchida, inclusive entre lotes. Se o limite de espera em memória for ultrapassado, a recuperação volta a conferir o log. Uma recuperação que confirme o truncamento do log pode reduzir a posição.

Excluir e recriar um stream com o mesmo nome gera outro `stream_id`. O broker confere esse identificador antes de gravar ou consolidar recibos pendentes. Um lote atrasado da criação anterior não pode confirmar uma sequência do novo stream. Pare os produtores antes de substituir o stream e renove as credenciais para o novo identificador.

Cada partição aberta mantém um descritor adicional para sincronização em segundo plano. Confira o limite de arquivos abertos do processo antes de ampliar o número de partições. Cancelar a espera por um flush em andamento permite que a tarefa de sincronização termine enquanto o runtime estiver ativo.

Se o log registrar `receipt recovery failed`, procure o nome do stream e o erro de armazenamento. A publicação nesse stream exige que todas as suas partições passem na conferência, pois o ID de uma mensagem vale para o stream inteiro. Os demais streams podem continuar publicando.

1. Suspenda os produtores afetados e confira o volume montado, o espaço livre e as permissões do diretório. Preserve os arquivos antes de qualquer restauração.
2. Para restaurar arquivos, pare o broker e restaure segmentos e metadados de uma mesma cópia consistente. Evite trocar arquivos abertos pelo processo.
3. Após resolver o erro, repita uma publicação com o mesmo ID e conteúdo. O broker tenta conferir novamente o stream antes de consultar o recibo. Verifique o resultado e a sequência no histórico antes de retomar a carga.

A sincronização em segundo plano ainda admite perda de escritas recentes diante de uma queda de energia. Use `sync_on_publish` quando a confirmação precisar aguardar o disco local. O procedimento acima não certifica replicação nem recuperação por quórum.
