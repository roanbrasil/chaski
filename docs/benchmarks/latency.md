# Armazenamento, latência e contexto de agentes

## O que medir

Uma publicação aceita, o recebimento pelo consumidor e o ACK do processamento são momentos diferentes. O ciclo completo inclui as três etapas. A taxa sequencial não representa a vazão máxima de um broker com produtores paralelos. Os testes abaixo usam dados sintéticos e uma partição por stream. Nenhum desses resultados inclui replicação ou inferência. Use os comandos do [guia de execução](../guides/runtime.md) para repetir o ensaio.

## Diagnóstico do armazenamento

Uma amostra com `strace -f -tt -yy -T -e trace=fsync,fdatasync,msync` encontrou cerca de três sincronizações de `meta.redb` por ciclo. O broker registra a deduplicação, persiste cursor e entrega pendente e remove a pendência no ACK. Os segmentos têm sincronização própria. O rastreamento adiciona custo e deve ser feito em rodada separada.

| Ambiente, 1.000 mensagens de 1 KiB em release | Mediana até receber | p95 | p99 | Máximo | Ciclos/s |
|---|---:|---:|---:|---:|---:|
| AMD64 local, completo, disco | 5,786 ms | 11,091 | 18,419 | 162,090 | 112,77 |
| AMD64 local, leve, disco | 5,659 ms | 10,081 | 14,149 | 509,734 | 109,82 |
| AMD64 local, leve, tmpfs | 0,253 ms | 1,038 | 2,913 | 4,978 | 1.578,92 |
| Pi 5 ARM64, completo, Docker com microSD | 26,898 ms | 30,064 | 33,690 | 62,129 | 27,90 |
| Pi 5 ARM64, leve, Docker com microSD | 26,752 ms | 30,186 | 33,326 | 56,500 | 27,92 |

Os perfis foram medidos antes do agrupamento de metadados, com sincronização do log por intervalo. O cliente do Pi rodou no próprio Pi com volumes descartáveis. [Resultados originais do Pi](results/pi5.txt). O tmpfs é um controle experimental volátil. Não guarde eventos críticos nele. A comparação indica custo de persistência relevante. Não identifica sozinha a causa de cada pico.

### Mudança no código

Uma fila limitada a 1.024 solicitações envia gravações ao mesmo escritor de metadados. Ele junta até 128 operações já disponíveis sem aguardar um temporizador. O resultado individual volta depois do commit. A transação continua validando o cursor esperado e removendo a entrega pelo identificador. Publicações agendadas e rotinas de manutenção continuam com as operações específicas. O teste `cargo test --locked -p chaski-log --test commit_queue` disputa o mesmo cursor e ACK entre dois pedidos e verifica o estado após reabrir o banco.

Em uma rodada local AMD64 com oito processos, cada um em seu stream, cada processo enviou 250 mensagens medidas depois de 50 de aquecimento. A soma das taxas individuais passou de 118,37 para 319,95 ciclos/s. A mediana dos oito p99 de recebimento caiu de 96,15 para 42,92 ms. O maior recebimento observado caiu de 1.331,62 para 108,33 ms. Com um cliente, a taxa passou de 114,01 para 109,12 ciclos/s. Não há evidência de ganho sequencial nessa rodada. [Resultados por cliente](results/concurrency.txt).

```sh
cargo build --release --locked -p chaski-client --example latency
# Servidor leve descartável em execução em 50051. Rodar também com -P1 e um único processo.
seq 8 | xargs -P8 -n1 sh -c 'target/release/examples/latency http://127.0.0.1:50051 250 1024' worker
```

Para o Pi, testar transferência do volume para SSD NVMe mantendo backup, permissões, mesma carga e mesma política de sincronização. Repetir com disco quase cheio, reinício abrupto e intervalos prolongados. Medir separadamente tempo de espera na fila, duração da transação, sincronização de segmentos, pausas do sistema e retransmissões. Considerar um pico de 1 s uma regressão investigável mesmo quando p99 parece bom. O experimento não demonstra eliminação definitiva desses picos.

## Outros brokers

Use um host isolado com Docker e um ambiente Python descartável. O script cria contêineres e volumes temporários nas portas locais 39861–39863. Ele mede 300 ciclos sequenciais por tamanho, após 50 de aquecimento, compara o conteúdo recebido e espera a resposta do ACK. A primeira coluna de latência é até receber. A última inclui o ACK. Valores em ms.

```sh
python3 -m pip install grpcio-tools nats-py redis
cargo build --release --locked -p chaski-server
bash tools/bench_brokers.sh
```

| Broker | Payload | p50 recebimento | p99 recebimento | Máximo recebimento | p50 ciclo | Ciclos/s |
|---|---:|---:|---:|---:|---:|---:|
| Chaski leve com agrupamento | 1 KiB | 8,155 | 16,041 | 18,453 | 11,991 | 79,22 |
| NATS JetStream 2.15.3 | 1 KiB | 4,776 | 13,576 | 26,159 | 5,683 | 161,20 |
| Redis Streams 7.4.8 | 1 KiB | 6,766 | 14,245 | 20,214 | 10,516 | 90,01 |
| Chaski leve com agrupamento | 256 KiB | 9,859 | 18,298 | 29,398 | 13,364 | 70,53 |
| NATS JetStream 2.15.3 | 256 KiB | 6,019 | 12,805 | 15,839 | 7,120 | 134,84 |
| Redis Streams 7.4.8 | 256 KiB | 7,025 | 13,956 | 21,740 | 9,866 | 95,85 |

O Chaski usou gRPC com `FSYNC_POLICY_ALWAYS`. O [JetStream](https://docs.nats.io/concepts/jetstream) usou armazenamento em arquivo, `sync_interval: always`, pull e `ack_sync`. O [Redis](https://redis.io/docs/latest/management/persistence/) usou AOF com `appendfsync always`, XREADGROUP e XACK. Cada produto tem semântica de persistência, bibliotecas e protocolos distintos. O teste usou uma réplica por produto, sem TLS, com o mesmo cliente Python assíncrono e volumes Docker no mesmo host. Houve outros processos no host. É uma comparação exploratória do caminho completo, sem certificação de equivalência de durabilidade após perda de energia. [Resultados por etapa](results/brokers.txt).

## Experimento de compressão, integridade e criptografia

```sh
python3 -m pip install zstandard requests 'cryptography>=42'
cargo build --release --locked -p chaski-server
# Vault instalado e disponível no PATH
PYTHONPATH=sdks/python CHASKI_BENCH_N=30 python3 tools/bench_context.py
```

O script usa um Vault dev isolado, chave pública em cache e abertura da chave de dados por mensagem. O teste HTTP cronometra preparação, POST, GET pelo offset, abertura e validação. O GET não é um ACK. A matriz tem 20 combinações e 30 amostras medidas por combinação após três aquecimentos. Os bytes indicam o corpo JSON enviado, sem cabeçalhos. O tempo inclui operações de rede local. [CSV com tempos por etapa](results/context.csv).

| Conteúdo sintético | Sem proteção | Zstd + hash | Cifrado | Zstd + hash + cifra |
|---|---:|---:|---:|---:|
| Prompt curto, 256 B | 7,46 ms | 7,02 ms | 8,96 ms | 9,00 ms |
| Chamadas de ferramentas, 16 KiB | 6,49 | 5,35 | 7,27 | 7,65 |
| Texto repetitivo, 256 KiB | 7,85 | 5,73 | 10,81 | 7,56 |
| Bytes aleatórios em Base64, 256 KiB | 7,32 | 9,84 | 11,93 | 23,72 |
| Texto repetitivo, 768 KiB | 26,46 | 11,17 | 44,80 | 13,32 |

**Recomendação**. Manter compressão desligada por padrão. Medir uma amostra, exigir ganho líquido mínimo e ignorar mensagens pequenas ou já comprimidas. Os prompts repetidos são um limite favorável artificial. Testar textos reais anonimizados antes de escolher um limiar. Para o mesmo documento reutilizado em muitos eventos, comparar o envio de referência pelo padrão Claim Check.

O experimento comprime cada mensagem com Zstd nível 1, registra tamanho e SHA-256 dentro do envelope, depois cifra. O leitor autentica e abre AES-GCM antes de descomprimir, limita a saída a 1 MiB e verifica o hash. Um hash simples detecta corrupção acidental. Um emissor malicioso pode trocar tanto os dados quanto um hash externo. Para autenticar use o envelope autenticado ou assinatura com identidade confiável. Não exponha um hash de conteúdo sensível no cabeçalho.

Evite comprimir no mesmo contexto segredos e texto controlável por terceiros. A variação do tamanho pode revelar informações mesmo após cifrar. Consulte a discussão de [compressão e confidencialidade na RFC 9114](https://www.rfc-editor.org/rfc/rfc9114.html). A compressão está restrita ao benchmark. O SDK e o protocolo continuam sem ativação automática.

## Repetição nos serviços em execução

A revisão local `91339d4` usou Docker com volumes persistentes. No Pi 5 a revisão foi `45a718a`. Cliente gRPC no próprio host, 1 KiB, 50 aquecimentos, sincronização dos segmentos por intervalo. Tempo em ms entre publicação e recebimento. A taxa inclui o ACK.

| Ambiente | Ciclos | p50 | p99 | Máximo | Ciclos/s |
|---|---:|---:|---:|---:|---:|
| AMD64 completo durante testes | 300 | 6,92 | 95,89 | 565,21 | 60,47 |
| AMD64 leve durante testes | 300 | 6,09 | 918,45 | 2081,63 | 12,05 |
| AMD64 completo após testes | 1000 | 6,68 | 123,02 | 507,97 | 62,02 |
| AMD64 leve após testes | 1000 | 6,84 | 1018,03 | 1838,19 | 12,21 |
| Pi 5 completo | 300 | 26,25 | 35,12 | 70,71 | 28,47 |

Os picos acima de um segundo persistem. O host continuou sob pressão de I/O em ambas as séries. Os perfis rodaram em sequência, sem controle da carga externa. Para verificar causalidade, alternar a ordem em disco dedicado e correlacionar o tempo de espera na fila de commits, a sincronização de cada arquivo e o agendamento do consumidor. Não usar esta amostra para escolher o perfil mais rápido.

### Controle da ordem de execução

Repetimos com a mesma imagem local e os mesmos volumes, alternando a ordem. Cada rodada teve 300 ciclos de 1 KiB e 50 aquecimentos. O indicador Linux de pressão de I/O `some avg10` no início das rodadas ficou entre 1,97% e 7,12%. Em amostras durante a série anterior ele chegou a 37,25%. Esse indicador descreve o host inteiro. Ele não identifica o processo responsável.

| Ordem | Perfil | p50 (ms) | p99 (ms) | Máximo (ms) | Ciclos/s |
|---|---|---:|---:|---:|---:|
| 1 | Leve | 5,75 | 11,58 | 15,53 | 119,09 |
| 2 | Completo | 5,14 | 9,63 | 15,19 | 124,29 |
| 3 | Completo | 6,62 | 10,48 | 13,89 | 106,75 |
| 4 | Leve | 6,54 | 12,06 | 16,19 | 104,57 |

[Resultados brutos](results/profiles.txt). Execute `tools/bench_profiles.sh` com os dois serviços ativos. Defina `LATENCY` para o caminho do binário de benchmark, `FULL` e `LIGHT` para os endpoints gRPC, `COUNT` e `BYTES` para a carga. Cada execução cria quatro streams. O p99 menor desta repetição não garante um limite sob contenção.

### Concurrent durable storage validation

Build the release server and run from the repository root in a Python environment
with grpcio-tools installed. Choose a writable TMPDIR on the drive under test.

```sh
cargo build --locked --release -p chaski-server
bindings=$(mktemp -d)
proto=crates/chaski-proto/proto/chaski/v1
python -m grpc_tools.protoc -I "$proto" --python_out="$bindings" --grpc_python_out="$bindings" "$proto/broker.proto"
PYTHONPATH="$bindings" python tools/bench_storage.py target/release/chaski-server --size 1024 --count 150
CHASKI_SOAK_ROUNDS=10000 cargo test --locked -p chaski-server --test cluster_multinode_e2e -- --nocapture
```

Each worker creates an independent single-partition stream with FsyncAlways.
Ten warmups per worker precede the barrier. Reported client timings include
publish, receive, payload verification and ACK over loopback gRPC. The Python
client also contributes scheduling overhead. Use a new output directory or
rename snapshots between repetitions to retain all results.

The .prom files include warmups. Inspect chaski_storage_duration_microseconds
by stage. Append includes encoding and frame writes, fsync times data syncs,
commit measures metadata transaction commit, writer includes queueing and
ACK includes broker processing. Stages overlap. Do not sum their percentiles.
Divide chaski_commit_changes_total by commit count for mean changes per commit.

The recovery test uses three servers within one process. It elects a replacement
leader and periodically interrupts a follower's HTTP replication path. It checks
sequence and payload on every node after catch-up. It does not test host loss,
persistent consensus state across restarts or storage device failure.

### Protecting the broker during storage stalls

On a multi-thread Tokio runtime a foreground FsyncAlways sync now allows
other tasks to move to another worker. The publisher still waits for the disk
and retains the partition lock. A current-thread runtime still syncs inline.

Set `CHASKI_MAX_INFLIGHT_PUBLISH=16` to allow up to 16 simultaneous external
writes across the HTTP event POST, gRPC Publish and PublishStream methods
of one broker. The default is unlimited. Both profiles reject zero or invalid
values on startup. Tune the value against the actual volume and concurrency.
This controls active publishes, not request body buffering, internal work,
consumer ACKs, or maximum device latency.

HTTP 429 and gRPC RESOURCE_EXHAUSTED from this limit occur before append.
Back off with jitter and reuse the same message ID and payload. A streaming
rejection terminates the RPC. Reconnect and retry unconfirmed IDs. Keep
separate counts for rejected writes and completed writes when reporting latency.
Never treat a client timeout as proof that no record was persisted.

To test overload locally, export CHASKI_BIN pointing to the server and use
`PYTHONPATH=sdks/python python tools/check_publish_pressure.py` for HTTP or
`PYTHONPATH="sdks/python:$bindings" python tools/check_grpc_pressure.py` for gRPC
with the generated bindings above. Both probes create disposable streams and
require actual contention. A run in which all requests serialize cannot
exercise the rejection path.

### Cross-stream Group Commit WAL (`FsyncAlways`)

Under concurrent `FsyncAlways` streams, independent per-segment `fdatasync()` calls
previously serialized on NVMe flush barriers and ext4 metadata journal commits
(5,152 `fdatasync()` calls for 4,800 measured cycles across 32 streams).

`EmbeddedLogStore` now routes `FsyncAlways` appends through a dedicated `chaski-wal`
writer thread backed by a single preallocated 8 MiB CRC32-protected `.group.wal`
(auto-checkpointed at 7 MiB and on graceful shutdown, replayed idempotently on
restart). Additionally, `Broker::publish` skips persisting to `IDEMPOTENCY_TABLE`
when the caller did not supply an explicit `event.id`, and active `.idx`/`.tix`
handles stay open instead of reopening every 4 KiB.

Measured with `tools/bench_storage.py --size 1024 --count 150` (`FsyncAlways`,
publish → subscribe → verify → ACK):

| Drive & Build | Workers | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | `fsync` calls |
|---|---:|---:|---:|---:|---:|---:|
| NVMe 1 (Samsung 970 EVO Plus), before | 1 | 8.844 | 11.688 | 16.109 | 509.441 | 161 |
| NVMe 1 (Samsung 970 EVO Plus), before | 8 | 20.526 | 26.135 | 28.706 | 31.246 | 1,288 |
| NVMe 1 (Samsung 970 EVO Plus), before | 32 | 31.425 | 44.956 | 55.339 | 1,066.923 | 5,152 |
| NVMe 1 (Samsung 970 EVO Plus), **GroupWal + pre-sized meta.redb** | 1 | **6.161** | **8.365** | **9.983** | **10.469** | 162 |
| NVMe 1 (Samsung 970 EVO Plus), **GroupWal + pre-sized meta.redb** | 8 | **11.671** | **16.934** | **18.219** | **19.605** | 564 |
| NVMe 1 (Samsung 970 EVO Plus), **GroupWal + pre-sized meta.redb** | 32 | **19.556** | **25.853** | **30.751** | **43.239** | 715 |
| NVMe 2 (Viper VP4300L), **GroupWal + pre-sized meta.redb** | 8 | **16.564** | **23.472** | **27.361** | **35.641** | 387 |
| NVMe 2 (Viper VP4300L), **GroupWal + pre-sized meta.redb** | 32 | **21.626** | **31.438** | **37.623** | **48.848** | 794 |

Pre-allocating an initial ~4 MiB slab on fresh `meta.redb` creation (plus a 32 MiB
`redb` page cache) eliminated cold file-growth stalls during live `Dispatch`/`Ack`
commits on NVMe 1 (`max = 10.47 ms / 19.61 ms / 43.24 ms` across 1/8/32 workers) and
kept 32-worker `max` at `48.85 ms` on NVMe 2 (down from 1.5 s spikes).
