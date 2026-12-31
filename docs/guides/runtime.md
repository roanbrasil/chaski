# Perfis de execução, Docker, Kubernetes e ARM64

O mesmo binário aceita dois perfis. Omitir `version` ou usar `version = "default"` mantém a instalação completa. Para uma fila local altere apenas a linha abaixo no TOML.

```toml
version = "lightweight"
```

A variável `CHASKI_VERSION` tem precedência. Valores desconhecidos interrompem o início. Confira o campo `profile` em `GET /admin/v1/overview`. O campo `version` dessa resposta continua indicando a versão semântica do software.

| Recurso | default | lightweight |
|---|---|---|
| Log em disco, retenção, partições, grupos, reentrega, offsets, ACK/NACK gRPC | Sim | Sim |
| HTTP, histórico, SSE, WebSocket, registro de schemas e autorização opcional | Sim | Sim |
| Entregas novas em trânsito por assinatura durável | Configurável | Uma |
| Console, AI Gateway, agentes, pipelines, agendador, conectores, ChaskiDB, APIs Raft | Sim | Desligados |

O perfil leve reduz os serviços inicializados. O tamanho do arquivo executável é o mesmo. Use diretórios distintos para cargas independentes. Nunca abra o mesmo diretório em dois processos. Antes de mudar de perfil, pare os clientes, drene trabalho pendente e faça backup. Automações do perfil completo ficam inativas no leve.

## Fila de trabalho local

```sh
CHASKI_CONFIG=deploy/lightweight.toml cargo run --locked -p chaski-server
# Outro terminal
base=http://127.0.0.1:8080
curl -fsS "$base/admin/v1/overview"
curl -fsS "$base/admin/v1/streams" -H 'Content-Type: application/json' \
  -d '{"name":"jobs","visibility_timeout_ms":60000,"retention_max_age_ms":86400000,"sync_on_publish":true}'
curl -fsS "$base/v1/namespaces/default/streams/jobs/events" -H 'Content-Type: application/json' \
  -d '{"id":"job-42","type":"invoice.ready","payload":{"invoice":42}}'
curl -fsS "$base/v1/namespaces/default/streams/jobs/events"
cargo test --locked -p chaski-server --test delivery_restart lightweight
```

O GET consulta o histórico. Para processar use uma assinatura durável gRPC com grupo e envie ACK após concluir. O teste `lightweight_toml_backpressure` mostra como receber a segunda tarefa só depois de liberar a primeira. O teste de recuperação mata o processo sem ACK e verifica reentrega e offset após reiniciar. O prazo de visibilidade pode expirar antes de o trabalho terminar. Escolha um prazo realista e faça o processamento idempotente. A retenção pode remover dados ainda necessários. Consulte [entrega e recuperação](delivery.md).

## Docker Compose

```sh
docker compose up -d --build chaski
curl -fsS http://127.0.0.1:8080/admin/v1/overview
docker compose down
CHASKI_VERSION=lightweight docker compose -p queue up -d --build chaski
docker compose -p queue logs chaski
docker compose -p queue down
```

O Compose publica em loopback. Defina `CHASKI_HTTP_PORT` e `CHASKI_GRPC_PORT` para trocar as portas no host. Cada nome de projeto usa seu próprio volume. Evite `down -v` com dados reais. Para empacotar um binário Linux já compilado use `deploy/package-binary.sh target/release/chaski chaski:local linux/amd64`.

## Kubernetes com Helm

Use uma imagem compilada a partir deste código. No exemplo, Kind carrega a imagem local sem publicar em um registry.

```sh
kind create cluster --name chaski-demo
docker build -t chaski:demo .
kind load docker-image chaski:demo --name chaski-demo
helm lint deploy/helm/chaski
helm install queue deploy/helm/chaski --kube-context kind-chaski-demo \
  --set image.repository=chaski,image.tag=demo,image.pullPolicy=Never \
  -f deploy/helm/chaski/lightweight.yaml --wait
kubectl --context kind-chaski-demo get pods,pvc
kubectl --context kind-chaski-demo port-forward svc/queue-chaski 8080:8080 50051:50051
```

Para o perfil completo omita `-f deploy/helm/chaski/lightweight.yaml`. O StatefulSet usa um PVC de 10 GiB por padrão. Com `persistence.enabled=false` usa armazenamento temporário. No laboratório, publique um evento com gravação síncrona, remova o pod com `kubectl --context kind-chaski-demo delete pod queue-chaski-0`, aguarde o substituto, restabeleça o encaminhamento e confira o histórico. A recuperação pelo PVC depende da disponibilidade do volume. Apenas aumentar o número de pods criaria brokers independentes, por isso o chart standalone exige uma réplica.

## Raspberry Pi com Linux ARM64

Confirme `uname -m` igual a `aarch64`. Os artefatos de release incluem Linux ARM64 e AMD64 a partir do próximo build de tag. Para compilar a imagem antes disso, em um host com Buildx e suporte ARM64 use os comandos abaixo. Em uma máquina AMD64 é possível exportar a imagem com `docker save` e importá-la no Pi com `docker load`.

```sh
docker buildx build --platform linux/arm64 --load -t chaski:arm64 .
docker image inspect chaski:arm64 --format '{{.Architecture}}'
docker compose -p chaski -f deploy/docker-compose.pi.yml up -d
curl -fsS http://127.0.0.1:8090/healthz
```

Esse exemplo usa 8090 para HTTP e 50051 para gRPC no loopback do Pi. A porta 8080 fica livre no host. Para abrir o console padrão de outra máquina use `ssh -N -L 8090:127.0.0.1:8090 usuario@host` e visite `http://127.0.0.1:8090/ui`. Para escolher o perfil leve exporte `CHASKI_VERSION=lightweight` antes do Compose. O console só existe no perfil completo. Veja [proteção das credenciais](stream-access.md) antes de expor portas.

## Benchmark reproduzível

Use um servidor isolado sem autenticação externa, perfil selecionado e um volume descartável. Cada execução cria um stream próprio. O teste faz 50 ciclos de aquecimento, depois publica, recebe, confere sequência e conteúdo e confirma o ACK antes do próximo envio. A medição usa um relógio monotônico no cliente. O intervalo até o recebimento inclui a espera pela resposta de publicação. O teste falha se faltar uma entrega, se o ACK for rejeitado ou se uma operação passar de dez segundos.

```sh
cargo run --locked --release -p chaski-client --example latency -- http://127.0.0.1:50051 1000 1024
```

## Imagens de prévia

Uma tag de versão pode incluir apenas Linux AMD64. O workflow `Container preview` cria imagens em máquinas nativas, testa os dois perfis e só publica o índice combinado após sucesso em ambas. Para uma execução aprovada, use o SHA completo do commit da execução. Confira a presença de `linux/arm64` e `linux/amd64` antes de instalar.

```sh
export CHASKI_IMAGE="ghcr.io/roanbrasil/chaski:preview-${SHA:?defina o SHA da execução aprovada}"
docker buildx imagetools inspect "$CHASKI_IMAGE"
docker compose -p chaski -f deploy/docker-compose.pi.yml pull
docker compose -p chaski -f deploy/docker-compose.pi.yml up -d
```

A prévia preserva a tag estável. Para voltar, restaure o valor anterior de `CHASKI_IMAGE` e recrie o serviço com o mesmo volume após verificar compatibilidade dos dados.

## Storage readiness in both profiles

Use `GET /healthz` for process liveness and `GET /readyz` for routing traffic.
A running process may return 200 for liveness and 503 for readiness. The latter
checks the metadata file (including device and inode on Unix), its read-only
permission flag and one indexed metadata lookup. Probes serialize per broker
and time out after 750 ms including queue time. A blocked filesystem call can
outlive that deadline and retains the probe slot until it finishes.

On 503, drain traffic and check volume attachment, permissions, disk space and
storage latency. Do not create a new metadata file or replace a live database.
Confirm the original volume, readiness and a publish/consume/ACK canary before
resuming. This read-only check cannot establish free space, successful fsync,
replication quorum or end-to-end delivery. Monitor those independently.

### Send publications to the leader

`/readyz` answers 200 on every healthy member of a quorum cluster, so a follower is
not restarted for being a follower. `GET /writez` answers 200 only on a member that
accepts publications: the leader, while it reaches a majority and its storage is
available. A standalone broker answers it like `/readyz`. Neither route needs a
credential.

Give publications their own pool in the load balancer, and leave reads on `/readyz`.
For HAProxy:

```
backend chaski_write
    option httpchk GET /writez
    http-check expect status 200
    default-server check inter 1s fall 1 rise 1 on-marked-down shutdown-sessions
    server m1 10.0.0.1:8080
    server m2 10.0.0.2:8080
    server m3 10.0.0.3:8080
```

After a change of leader, publications can still reach the old one until the next
check. They get 503: publish again with the same event ID. The check does not see
quotas or free space, which are different for each stream.

### Verify a candidate image before rollout

With Docker and Python 3 installed, pull the candidate for the host architecture
and run `python3 tools/check_container_restart.py IMAGE`. Use a trusted digest.
The preview workflow runs this check on both native architectures before push.

The test creates one temporary container per profile on a random loopback port.
It waits for readiness, checks the active profile, publishes a uniquely identified
event with synchronous persistence, kills its own container, restarts it with the
same temporary volume and checks history for exactly one matching ID and payload.
It removes each test container and anonymous volume. It never targets an existing
broker. This is a crash recovery test, not a guarantee of exactly-once consumer
side effects or compatibility with an existing production volume.

The check generates a temporary administrator token and master key for each
container. It requires anonymous overview requests to return 401 and uses
separate producer and consumer grants for the event checks. The consumer
grant is reused across the restart. These credentials are disposable and
visible to Docker administrators. Never supply production secrets.

Run the storage exhaustion check separately on a Linux Docker host.

```sh
python3 tools/check_container_restart.py IMAGE --full-disk
```

This mode mounts a private 64 MiB tmpfs at the disposable container's data
directory. It requires the image's runtime UID 10001 and the Debian utilities
stat, dd and rm. The test writes a baseline event, verifies the mount type
and capacity, fills the remaining blocks with a bounded write and checks
that a larger synchronous publish fails. It removes the filler, retries the
same event ID and reads back both payloads exactly once in order. A successful
retry alone is insufficient. A history error or payload mismatch blocks
image promotion. This test checks recovery in the running process. The
tmpfs disappears on stop, so the separate restart check uses a Docker volume.

## Metadata cache

The broker keeps recently used parts of `meta.redb` in memory, up to 256 MiB.
`CHASKI_META_CACHE_MIB` sets another limit, for example `64`. A smaller cache
reads the disk more often. The limit covers this cache only, not the memory
of the whole process. An invalid value stops startup.

## Segment writers

A standalone broker stores synchronous events with two threads.
`CHASKI_SEGMENT_WRITERS` sets another number, up to 16, and `0` turns them off.
Each partition belongs to one of them. Requests for the
same partition that wait together share one sync. Scheduled events, clusters
and streams that sync at intervals do not use these threads.

If storing fails, the publications of that batch get the error, and other
partitions keep working. After a failed sync the partition refuses events until
the broker restarts. Send uncertain events again with the same ID.

To choose the number for your disk, compare them with independent streams. Every
trial kills the broker, then checks each accepted event and the audit chain:

```sh
export CHASKI_BIN="$PWD/target/release/chaski-server" PYTHONPATH="$PWD/sdks/python"
python3 tools/compare_writer_lanes.py --lanes 2 4 --disks /path/on/disk-a /path/on/disk-b
```

Repeat it several times. A disk that pauses now and then can hide or invent a
difference in one run.

## Memory for retained data

The broker keeps in memory only the index of the segment that takes new events,
one per partition. The index of a closed segment stays in its `.idx` and `.tix`
files and is read when a consumer or a query needs it. Startup writes these
files again from the events. If one is damaged or missing while the broker
runs, reads of that segment start at its first event, which is slower, and the
broker logs a warning. The next start repairs the file. If the disk is full when
a segment closes, its index stays in memory until the next start.

Up to 0.10.5 the index of all retained data stayed in memory, about 6 to 8 GiB
per TiB.

## Limits for publications

`CHASKI_MAX_INFLIGHT_PUBLISH` sets how many publications the broker works on at
once. Further ones are refused with HTTP 429 or gRPC `RESOURCE_EXHAUSTED`. Send
a refused event again with the same ID, with growing pauses and some jitter.
The refusal says when to start: `retry_after_ms` in the HTTP body, the
`Retry-After` header in whole seconds and `google.rpc.RetryInfo` in gRPC. It is
the current wait for a segment writer, between 50 ms and 5 s.

Two optional targets lower the limit under load, down to half of it. Only one
can be set, and both need `CHASKI_MAX_INFLIGHT_PUBLISH`:

| Option | Lowers the limit when |
|---|---|
| `CHASKI_PUBLISH_TARGET_MS` | publications take longer than this in total |
| `CHASKI_QUEUE_TARGET_US` | they wait longer than this for a segment writer or for the metadata writer |

**Prefer the fixed limit alone.** With a lower limit, publications wait for the
limit instead of for the writer, and writers store fewer events per sync.
Compare both on your disk with `tools/check_queue_admission.py` before you set a
target.

`chaski_writer_lane_wait_microseconds` and `chaski_writer_lane_waiting` show how
long publications waited for each segment writer and how many wait now.

## Storage admission and recovery

Both profiles use the same embedded segment writer. Inject CHASKI_STORAGE_LIMITS
as a JSON object at startup. Example for an operator who requires a synchronous
producer receipt for every local segment append and can reserve 2 GiB:

```json
{
  "force_sync": true,
  "reserve_bytes": 2147483648,
  "percent_below_bytes": 18446744073709551615,
  "warning": 70,
  "pressure": 85,
  "critical": 90,
  "stop": 95,
  "resume": 80,
  "namespaces": {"travel": 8589934592},
  "streams": {"travel/agent-results": 1073741824}
}
```

The example is intentionally stricter than the defaults. Size the reserve for
your largest batch, outstanding requests, compaction and recovery. Validate it
against the actual mount. Small edge installations need a smaller reserve.
Unknown fields and inconsistent thresholds prevent startup.

| Default | Effect |
|---|---|
| warning 70 | Log a change of pressure level on an append attempt |
| pressure 85 | Admit at most eight concurrent appends per embedded store |
| critical 95 | Admit at most two concurrent appends |
| stop 99 | Refuse new appends, including internal streams |
| resume 97 | After a stop, require occupancy at or below this percentage and sufficient free bytes |
| reserve_bytes 1048576 | Leave at least 1 MiB after estimated frame, index and outstanding writes |
| percent_below_bytes 1073741824 | Apply the percentages only when less than 1 GiB is available. The example above always applies them |
| force_sync false | Respect the stream's durability setting |
| namespaces and streams empty | No logical quota until configured |

On Unix the check samples available blocks and inode exhaustion on the segment
mount. Other platforms still enforce logical quotas. A separate metadata or
snapshot volume requires independent capacity monitoring. The check is local
to a store. Filesystem accounting can change while writes are in flight.
Only one process should own a data directory. Admission covers embedded segment
appends, not all writes made by the process. It cannot reserve space against
other programs.

Quota keys identify a namespace or a namespace/stream pair. Use a distinct
namespace per tenant. Quotas count retained segment files across partitions.
They conservatively budget a new header and outstanding reservations. The
implementation scans limited directories under the admission lock. Measure
this cost at your expected segment count. Indexes, redb files and snapshots
also consume physical space. Internal streams in a limited namespace count.
Never remove a segment manually to free capacity.

For synchronous persistence set sync_on_publish on the stream or force_sync
at the store. The latter overrides weaker stream policies at append time.
The stream configuration still reports the configured policy. Interval and
OS modes alone do not guarantee durable acknowledgements. A local segment
sync does not prove remote replication or the completion of a tool call.

### Durability levels

The default is comparable to a Kafka broker with replication factor one and
default flush settings: a publication is acknowledged once it is written, and
the disk is synced in the background. Everything stricter is opt-in.

| Level | How to enable | A publication waits for | A power loss can lose |
|---|---|---|---|
| Default | Nothing to set | The write | Events of about the last 10 ms, or more on a slow disk, and the audit entries of that time |
| Synced events | `sync_on_publish` on the stream | One sync, shared with other waiting events | The newest audit entries |
| Synced audit | `CHASKI_AUDIT_DURABILITY=required`, with enforcement on | The sync of the audit entry | Events, unless the stream is synced too |
| Restricted profile | `CHASKI_SECURITY_PROFILE=restricted`, plus `sync_on_publish` | Both | Nothing acknowledged |

Killing the process, as opposed to losing power, loses no acknowledged event at
any level. It can lose background audit entries that were still in the queue.

After a restart the broker compares deduplication receipts with the log. A
retry of an event that survived is still recognized, and an event that was lost
can be published again. Consumer groups that had read lost events move back to
the end of the log.

Receipts wait in memory until their events are synced, up to 384 MiB when the
disk is far behind. A segment that reaches its limit of 64 MiB is closed once
the background sync has caught up. If the segment grows past 1 GiB first,
publications slow down to less than the speed of the disk. At 3 GiB they wait
until everything is synced.

With `sync_on_publish`, only the event is synced. Its receipt is rebuilt from
the log after a power loss. The broker also keeps up to 1 MiB of zeros ahead of
consecutive synced events, because overwriting them needs no update of the file
size and makes each sync faster. They are cut off when the segment or the broker
closes. Streams under a storage quota do not use them.

With background audit, an operation is allowed even if its entry cannot be
stored. Alert on `chaski_security_audit_append_failures_total`.

Kafka usually gets its durability from three replicas. A single Chaski broker
has none, so compare it with replication factor one.

### Handling failures

- HTTP 507 and gRPC RESOURCE_EXHAUSTED signal storage admission failure.
  Check the reason. For pressure use bounded exponential backoff with jitter
  and preserve the event ID. For quotas or a full volume, free capacity or
  expand the allocation before resuming. Do not retry expensive model calls
  just to republish their saved results.
- A partial frame rolls back the batch to its prior file length and cursor.
  If the rollback fails, the next append retries it before writing. Local
  sequence allocation is returned only for a safely rejected batch. An index
  failure is logged and does not fail the append, because indexes are rebuilt
  from the segment.
- A failed sync fences the partition. HTTP 503 or
  gRPC UNAVAILABLE means the outcome may be unknown. Stop the affected
  workload, preserve the volume, verify the device and recover on an isolated
  copy. Reconcile event IDs and downstream receipts before retrying.
- On open, a damaged end of the last segment is truncated when no intact
  record follows it, which is what a crash or power loss leaves behind. The
  removed bytes are kept next to the segment with a damaged-OFFSET extension,
  because a complete record with a bad checksum may have been acknowledged. If
  intact records may follow, the partition refuses to open and the file stays
  unchanged. Restore it from a verified copy. As a last resort, start once with
  CHASKI_DROP_DAMAGED_RECORDS=true: the broker sets aside everything from the
  damage on in the same way and continues without it.

### Design references

[RabbitMQ disk alarms](https://www.rabbitmq.com/docs/disk-alarms) motivate
reserving free space before exhaustion. [Kafka quotas](https://kafka.apache.org/41/design/design/)
illustrate client isolation through rate limits. Chaski applies byte limits
to retained data and bounds concurrent writers. [JetStream discard policies](https://docs.nats.io/nats-concepts/jetstream/streams)
show how to refuse new writes when capacity is exhausted. [etcd space quotas](https://etcd.io/docs/v3.6/op-guide/maintenance/)
illustrate explicit recovery after an alarm. [Rebello et al., USENIX ATC 2020](https://www.usenix.org/conference/atc20/presentation/rebello)
report different filesystem outcomes after sync failure, motivating a fence
when durability cannot be established.

### Repeatable checks

Run the container restart and full-disk checks above. Set CHASKI_BIN to an
absolute path to chaski-server and run the following on a disposable Linux host:

```sh
python3 tools/check_storage_limits.py
python3 tools/check_partial_write.py
cargo test --locked -p chaski-log
```

A power cut can be simulated on x86-64 Linux with QEMU, `mke2fs` and `busybox`:

```sh
CHASKI_BIN=target/release/chaski-server CHASKI_KERNEL=/path/to/vmlinuz \
  python3 tools/check_power_loss.py 8
```

Add `split` to give metadata a disk of its own.

The broker runs in a virtual machine whose disk forgets a random half of the
writes that were not flushed. After each cut, every confirmed event of a
`sync_on_publish` stream must be there. All events of the last round are sent
again, in streams with and without `sync_on_publish`: those that survived must be
recognized, the others stored. The last cut uses a disk that confirms
flushes without doing them, and the check fails unless it notices that loss. The
simulation covers the broker, ext4 and the kernel. It cannot tell whether your
physical disk keeps what it says it flushed.

The process file-size test forces a short write after admission. It limits
only its disposable broker child. The Docker test fills a bounded mount and
can be rejected before any segment bytes are written. Exercise both paths.

### Offline recovery drill

Run the following on a disposable host with a built server. The test creates
its own temporary volumes, grants and keys. It uses both runtime profiles and
both single and split storage layouts.

```sh
CHASKI_BIN="$PWD/target/debug/chaski-server" python3 tools/check_offline_restore.py
```

The drill stops the writer, copies the data and metadata roots while the
broker is down, moves the originals aside and restores to fresh directories.
It verifies anonymous access is denied, existing grants work, three confirmed
events retain their payloads, a retry keeps sequence 3 and a new event gets
sequence 4. A second restart checks the resulting history.

For an operational restore, drain traffic, stop all writers and capture a
consistent copy of every volume. Record the broker build, configuration,
backup time and last confirmed positions. Keep the key material separately.
Keep the original volumes untouched and verify backup integrity before
starting an isolated restore with the original volume layout and keys.
Do not initialize split storage on restored volumes. Disable external
delivery during reconciliation. Reconcile grants and revocations since the
backup, consumer offsets, deduplication state and producer receipts before
opening traffic. Restore missing events from the source where possible.
Measure actual downtime and the gap between the backup and the last confirmed
write against the service recovery objectives. This local drill does not
exercise online snapshots, remote backup media or cluster failover.
