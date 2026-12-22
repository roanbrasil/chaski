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

Teste local de referência em Docker AMD64, cliente e broker em build de desenvolvimento, uma partição, um produtor e um consumidor, payload de 1 KiB e fsync por intervalo. Valores em ms, formatados na ordem p50 / p95 / p99.

| Perfil | Publicação | Até recebimento | ACK | Ciclos/s |
|---|---|---|---|---:|
| default | 6,10 / 10,14 / 13,41 | 9,74 / 14,77 / 17,90 | 5,18 / 9,14 / 11,89 | 63,66 |
| lightweight | 6,33 / 10,39 / 15,05 | 9,65 / 14,91 / 18,92 | 5,45 / 9,43 / 12,69 | 57,05 |

Uma amostra do perfil leve levou cerca de 1 segundo até o recebimento. Antes de ativar TCP_NODELAY a mediana de recebimento era 46,52 ms no completo e 47,01 ms no leve. Houve compilação concorrente na máquina. Esses resultados são de uma rodada por perfil, servem para investigar regressões e não estimam capacidade máxima, desempenho do Pi ou latência de quórum. Repita com o mesmo hardware e política de disco, registrando também piores casos e falhas.

Consulte também os [benchmarks de armazenamento e contexto](../benchmarks/latency.md).

## Imagens de prévia

A tag pública `1.3.0` consultada incluía apenas Linux AMD64. O workflow `Container preview` cria imagens em máquinas nativas, testa os dois perfis e só publica o índice combinado após sucesso em ambas. Para uma execução aprovada, use o SHA completo do commit da execução. Confira a presença de `linux/arm64` e `linux/amd64` antes de instalar.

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
