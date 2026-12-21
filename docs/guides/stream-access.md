# Identidade do stream, permissões e eventos confidenciais

Um stream recebe um UUID único (`stream_id`) ao ser criado. Reiniciar preserva o ID. Apagar e recriar o mesmo nome gera outro ID e exige novas credenciais. O ID é público. O segredo é um token aleatório independente para cada concessão.

Há duas decisões independentes. A autorização é habilitada por instalação. A criptografia é habilitada na criação de cada stream. Ambas começam desligadas em instalações novas. Um stream comum continua aceitando eventos sem Vault. Em implantação compartilhada proteja também o transporte com TLS e restrinja as portas administrativas.

## Cadastro e revogação

Em ambiente descartável, gere o segredo uma vez e inicie o servidor. Em produção injete pelo gerenciador de segredos. O servidor exige pelo menos 32 caracteres ASCII visíveis. Preserve o diretório de dados e o arquivo `stream-access.redb`. Uma instalação protegida recusa iniciar sem o segredo.

```sh
export CHASKI_STREAM_ADMIN_TOKEN="$(openssl rand -hex 32)"
export CHASKI_DATA_DIR="$(mktemp -d)"
cargo run --locked -p chaski-server
```

No processo administrativo use o mesmo segredo. O exemplo assume o SDK Python instalado com `pip install './sdks/python[sealed]' requests`. Em um terminal separado injete o segredo pelo mesmo mecanismo seguro.

```python
import os, requests
from chaski import ChaskiClient

base = "http://127.0.0.1:8080"
token = os.environ["CHASKI_STREAM_ADMIN_TOKEN"]
admin = ChaskiClient(base, api_key=token)
meta = admin.create_stream("tasks", encrypted=True, schemaless=True)
sid = meta["stream_id"]
url = base + "/admin/v1/streams/default/tasks/access"
auth = {"Authorization": "Bearer " + token}

def issue(principal, role, group=""):
    r = requests.post(url, headers=auth, timeout=5, allow_redirects=False, json={
        "principal": principal, "role": role, "group": group,
        "stream_id": sid, "ttl_seconds": 3600,
    })
    r.raise_for_status()
    return r.json()

writer = issue("triage", "producer")
reader = issue("billing", "consumer", "invoices")
catalog = requests.get(url, headers=auth, timeout=5).json()
assert catalog["stream_id"] == sid
```

- Entregue apenas o respectivo `token` e o ID confiável a cada serviço. O POST retorna 201 e revela o token uma vez. O catálogo GET mostra concessões, situação de revogação, expiração e schema, sem o segredo. O armazenamento guarda o resumo SHA-256 do token.
- TTL entre 1 e 86400 segundos. Produtores não recebem grupo. Consumidores precisam de grupo. Em streams tipados, registre primeiro o contrato `namespace/stream-value` ou o fallback `stream-value`. ID incorreto ou contrato ausente gera 409. Um `schema_id` de outro assunto é recusado em streams tipados.
- Use `Authorization: Bearer <token>` em HTTP ou metadados gRPC. Em Rust use `ChaskiClient::connect_with_token`. POST de eventos exige produtor. GET histórico permite ao consumidor ler o stream independentemente do cursor. Assinatura exige seu grupo. Use gRPC para ACK/NACK. Revogue com `DELETE /admin/v1/streams/default/tasks/access/{id}` usando `reader["grant"]["id"]` e a autorização administrativa. O retorno esperado é 204.
- Saúde permanece pública. Rotas administrativas, UI e demais APIs exigem o token administrativo no perfil protegido. Navegadores com SSE ou WebSocket nativos precisam de um gateway autenticado que injete a credencial adequada. Nunca envie tokens na URL ou embuta o administrador no cliente. Nesse perfil o mesmo cabeçalho não comporta simultaneamente chave virtual do AI Gateway e administrador. Request/reply gRPC dinâmico é restrito. Valide a autenticação entre nós antes de implantar em cluster. As concessões são locais.

## Conteúdo confidencial entre agentes

Habilite [Vault Transit](https://developer.hashicorp.com/vault/docs/secrets/transit) e uma chave RSA não exportável por domínio de acesso. Exemplo para uma montagem nova e sessão administrativa autenticada no Vault.

```sh
vault secrets enable transit
vault write transit/keys/agents type=rsa-3072 exportable=false
```

Aplique separadamente as políticas abaixo a identidades distintas. O produtor lê a chave pública. O consumidor solicita ao Vault a abertura da chave de dados.

```hcl
# Política exclusiva do produtor
path "transit/keys/agents" { capabilities = ["read"] }
```

```hcl
# Política exclusiva do consumidor
path "transit/decrypt/agents" { capabilities = ["update"] }
```

O exemplo reúne os dois papéis para demonstração local. Separe credenciais e processos na implantação.

```python
from chaski.sealed import VaultTransit

addr = os.environ["VAULT_ADDR"]
recipient = VaultTransit(addr, "agents", os.environ["VAULT_WRITER"]).recipient()
sealed = recipient.seal(sid, {"type": "case.created", "task_id": "42",
                              "payload": {"customer": "exemplo"}})
ChaskiClient(base, api_key=writer["token"]).publish_sealed("tasks", sealed)

vault = VaultTransit(addr, "agents", os.environ["VAULT_READER"])
consumer = ChaskiClient(base, api_key=reader["token"])
for event in consumer.read_events("tasks"):
    original = vault.open(sid, event)
    assert original["task_id"] == "42"
```

Cada mensagem usa uma nova chave AES-256-GCM e nonce de 12 bytes. RSA-OAEP com SHA-256 protege a chave de dados. A autenticação vincula versão, evento e stream. A chave privada permanece no Vault. O tipo externo é `chaski.sealed.v1`. Tamanho, identificadores externos, versão, horários e tráfego continuam observáveis. Coloque nomes, prompts, dados de ferramentas, correlação e contexto dentro do conteúdo cifrado.

O broker verifica o formato e rejeita publicação comum com 400. A autenticidade do conteúdo é verificada ao abrir. O broker não consegue validar o JSON interno, fazer busca semântica nem filtrar PII nesse conteúdo. Valide nos clientes antes e depois da criptografia. Exige `schemaless=true` e compactação desligada. O envelope cobre o evento inteiro, enquanto a [Confluent documenta também proteção seletiva de campos](https://docs.confluent.io/platform/current/security/protect-data/csfle/client-side.html).

Reutilize o mesmo envelope em retries. Atualize a chave pública em cache após `vault write -f transit/keys/agents/rotate`. Preserve as versões necessárias ao replay e aos backups. Cada leitura precisa de uma operação de abertura no Vault. Meça a latência e teste falhas antes de dimensionar consumidores. Revogar o token do stream não invalida cópias já entregues ou a política do Vault.

## Validação local

Com o binário Vault no PATH, use uma instalação de testes descartável. O script usa um Vault dev temporário, verifica rotação, negação de leitura pelo produtor, rejeição de texto aberto, adulteração do ID e ausência de dados privados nos segmentos.

```sh
cargo build --locked -p chaski-server
PYTHONPATH=sdks/python python3 tools/check_sealed.py
cargo test --locked -p chaski-server --test delivery_restart
```

### Teste de integração contínua

A CI executa `tools/check_sealed.py` no Linux x86_64 e ARM64 com um Vault de
desenvolvimento temporário em loopback. A imagem de teste tem digest fixado.
O teste rejeita publicação em texto claro no stream protegido, verifica rotação
e permissões separadas de produtor e consumidor, altera o identificador para
validar a rejeição e exige segmentos persistidos antes de procurar os dados de
teste em claro. O teste não usa credenciais ou arquivos de produção. Vault em
modo de desenvolvimento serve exclusivamente para o teste isolado.
