# MS-AV-03 — Microsserviços com Kafka

Quatro microsserviços Spring Boot (`config-server`, `ticket-service`, `technical-service`, `financial-service`) que se comunicam por Kafka. O cliente abre um chamado no `ticket-service`; o chamado é encaminhado ao setor técnico ou financeiro por um tópico; o setor registra o recebimento e o atendimento por um tópico de retorno, e o `ticket-service` mantém o histórico e fecha o chamado. O [plano de implementação](PLANO_IMPLEMENTACAO.md) descreve os contratos e as decisões.

## Arquitetura

```mermaid
flowchart LR
    C([Cliente]) -->|REST| T[ticket-service :8081]
    T -->|chamado-tecnico| TE[technical-service :8082]
    T -->|chamado-financeiro| F[financial-service :8083]
    TE -->|chamado-atualizado| T
    F -->|chamado-atualizado| T
    CS[config-server :8888] -.configuração.-> T
    CS -.configuração.-> TE
    CS -.configuração.-> F
    T --- DT[(H2 ticketdb)]
    TE --- DTE[(H2 technicaldb)]
    F --- DF[(H2 financialdb)]
    C -->|PUT/GET| TE
    C -->|PUT/GET| F
```

Cada serviço tem seu próprio banco H2 em arquivo. Os três serviços de negócio só têm localmente o nome e o endereço do config-server; porta, Kafka e H2 vêm do config-server.

## Tecnologias

Java 21, Spring Boot 4.1.2, Spring Cloud 2025.1.5, springdoc 3.2.0, Maven Wrapper, `apache/kafka:4.3.2` (KRaft), `kafbat/kafka-ui:v1.5.1` e imagens Eclipse Temurin 21.0.8_9.

## Portas e URLs

| Componente | URL |
| --- | --- |
| config-server | http://localhost:8888 (ex.: `/ticket-service/default`) |
| ticket-service | http://localhost:8081 — Swagger http://localhost:8081/swagger-ui.html |
| technical-service | http://localhost:8082 — Swagger http://localhost:8082/swagger-ui.html |
| financial-service | http://localhost:8083 — Swagger http://localhost:8083/swagger-ui.html |
| Console H2 | `/h2-console` em cada serviço (8081, 8082, 8083) |
| Kafka UI | http://localhost:8090 (cluster `av3`) |
| Kafka (host) | `localhost:9092` (na rede Docker: `kafka:29092`) |

Console H2: JDBC URL `jdbc:h2:file:/app/data/<svc>db` (`ticketdb`, `technicaldb` ou `financialdb`), usuário `sa`, senha vazia. Todas as portas são publicadas só em `127.0.0.1`.

## Como rodar

Testes de cada serviço (H2 em memória e Kafka embarcado; ajuste o caminho do JDK se necessário):

```powershell
$env:JAVA_HOME = 'C:\Program Files\Eclipse Adoptium\jdk-21.0.5.11-hotspot'
$env:PATH = "$env:JAVA_HOME\bin;$env:PATH"
foreach ($s in 'config-server','ticket-service','technical-service','financial-service') {
    Push-Location $s; ./mvnw.cmd test; Pop-Location
}
```

Stack completa (Docker Desktop em execução):

```powershell
docker compose up --build -d
docker compose ps
./scripts/testar-api.ps1
docker compose down
```

O roteiro `testar-api.ps1` abre chamados de cada categoria, faz os PUTs e confere o histórico e os casos 400/404; ele cria chamados novos a cada execução. `down` preserva os volumes; `down -v` apaga os dados (bancos H2 e tópicos Kafka).

## Rotas

IDs são numéricos e positivos. Erros têm corpo `{"mensagem":"..."}`.

| Serviço | Método e caminho | Entrada | Sucesso | Falhas |
| --- | --- | --- | --- | --- |
| ticket | `POST /api/chamados` | `nomeCliente`, `email`, `telefone`, `categoria` (TECNICO/FINANCEIRO), `descricao` | 201 + chamado + `Location` | 400; 503 Kafka indisponível |
| ticket | `GET /api/chamados/{id}` | — | 200 | 400; 404 |
| ticket | `GET /api/chamados` | — | 200, lista | — |
| ticket | `GET /api/chamados/{id}/historico` | — | 200, lista cronológica | 400; 404 |
| technical | `PUT /api/chamados/tecnico/{id}` | `tipoConexao` (FIBRA/RADIO/CABO), `velocidadeContratada`, `velocidadeInformada` (Mbps, ≥ 0), `possuiSinal`, `enderecoInstalacao`, `necessitaVisita` — todos obrigatórios | 200 + chamado | 400; 404 |
| technical | `GET /api/chamados/tecnico/{id}` | — | 200 | 400; 404 |
| technical | `GET /api/chamados/tecnico` | — | 200, lista | — |
| financial | `PUT /api/chamados/financeiro/{id}` | `numeroFatura`, `valorFatura` (> 0), `dataVencimento` obrigatórios; `dataPagamento` e `formaPagamento` (PIX/BOLETO/CARTAO) opcionais, mas informados juntos | 200 + chamado | 400; 404 |
| financial | `GET /api/chamados/financeiro/{id}` | — | 200 | 400; 404 |
| financial | `GET /api/chamados/financeiro` | — | 200, lista | — |

Exemplos em PowerShell. No Windows PowerShell 5.1, `curl.exe -d '{"a":"b"}'` perde as aspas internas; por isso o corpo vai em arquivo. Os ids 8 (técnico) e 9 (financeiro) são ilustrativos: use os ids retornados pelo `POST` (o chamado só aparece nos serviços de setor depois de consumido; aguarde um instante).

```powershell
# ticket-service: abrir chamados
Set-Content -Encoding ascii body.json '{"nomeCliente":"Maria Souza","email":"maria@example.com","telefone":"11999990000","categoria":"TECNICO","descricao":"Internet sem sinal desde ontem"}'
curl.exe -i -X POST http://localhost:8081/api/chamados -H "Content-Type: application/json" --data-binary '@body.json'
Set-Content -Encoding ascii body.json '{"nomeCliente":"Joao Lima","email":"joao@example.com","telefone":"11988880000","categoria":"FINANCEIRO","descricao":"Cobranca em duplicidade"}'
curl.exe -i -X POST http://localhost:8081/api/chamados -H "Content-Type: application/json" --data-binary '@body.json'

# ticket-service: consultas
curl.exe -i http://localhost:8081/api/chamados/8
curl.exe -i http://localhost:8081/api/chamados
curl.exe -i http://localhost:8081/api/chamados/8/historico

# technical-service
Set-Content -Encoding ascii body.json '{"tipoConexao":"FIBRA","velocidadeContratada":500,"velocidadeInformada":120,"possuiSinal":true,"enderecoInstalacao":"Rua das Flores, 100, Sao Paulo","necessitaVisita":true}'
curl.exe -i -X PUT http://localhost:8082/api/chamados/tecnico/8 -H "Content-Type: application/json" --data-binary '@body.json'
curl.exe -i http://localhost:8082/api/chamados/tecnico/8
curl.exe -i http://localhost:8082/api/chamados/tecnico

# financial-service
Set-Content -Encoding ascii body.json '{"numeroFatura":"FAT-2026-002","valorFatura":149.90,"dataVencimento":"2026-11-10","dataPagamento":"2026-11-09","formaPagamento":"PIX"}'
curl.exe -i -X PUT http://localhost:8083/api/chamados/financeiro/9 -H "Content-Type: application/json" --data-binary '@body.json'
curl.exe -i http://localhost:8083/api/chamados/financeiro/9
curl.exe -i http://localhost:8083/api/chamados/financeiro
```

Casos de erro: corpo inválido (400), id inexistente (404) e id não numérico (400), por exemplo `curl.exe -i http://localhost:8081/api/chamados/999` (404).

## Mensagens Kafka

Serialização `String` com JSON montado via Jackson, sem cabeçalhos de tipo Java (os serviços não compartilham classes). A chave da mensagem é o id do chamado, o que garante ordem por chamado. Tópicos com 1 partição e réplica 1, criados pelos produtores (`NewTopic`).

| Tópico | Produtor | Consumidor | Exemplo de corpo |
| --- | --- | --- | --- |
| `chamado-tecnico` | ticket-service | technical-service | `{"id":1,"nomeCliente":"Cliente Tecnico 1aa891","descricao":"Sem conexao desde ontem"}` |
| `chamado-financeiro` | ticket-service | financial-service | `{"id":2,"nomeCliente":"Cliente Financeiro 1aa891","descricao":"Cobranca em duplicidade"}` |
| `chamado-atualizado` | technical-service, financial-service | ticket-service | `{"id":1,"setor":"TECNICO","evento":"RECEBIDO","dataHora":"2026-12-01T18:24:18.004852390Z"}` |

`evento` é `RECEBIDO` (ao consumir o chamado) ou `ATUALIZADO` (após cada PUT). Para ler um tópico:

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:29092 --topic chamado-atualizado --from-beginning --timeout-ms 5000
```

Fluxo do histórico no ticket-service: `ABERTO` → `ENCAMINHADO` → `RECEBIDO_<SETOR>` → `ATUALIZADO_<SETOR>` → `FECHADO`. O primeiro PUT no serviço do setor fecha o chamado; PUTs seguintes continuam gerando `ATUALIZADO_<SETOR>`.

## Decisões

- **Estrutura multi-projeto:** cada serviço é um projeto Maven independente (pom, Wrapper, Dockerfile), como na AV2; persistência com `JdbcTemplate` e `schema.sql` idempotente, sem JPA.
- **Configuração só via config-server** (backend `native`, arquivos em `config-server/src/main/resources/config`). Placeholders como `${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}` são resolvidos no cliente (`localhost` local, `kafka:29092` no Compose). O import é obrigatório, sem `optional:`; o perfil `test` desliga o import.
- **`spring-retry`** habilita o retry do config client junto de `fail-fast`.
- **Fechamento no primeiro PUT** e **tópico de retorno** `chamado-atualizado` para o ticket-service gravar histórico e status.
- **JSON String sem headers de tipo, chave = id.**
- **Idempotência:** consumidores ignoram id já existente; mensagem inválida é registrada em log e descartada.
- **POST transacional:** se o envio ao Kafka falhar, nada é gravado e a resposta é 503; `max.block.ms` de 5 s limita a espera.
- **GETs financeiros:** o enunciado os chama de "chamado técnico"; tratamos como erro de digitação e o Swagger diz "chamado financeiro".
- **Versões:** Boot 4.1.2 como na AV2 (Spring Cloud 2025.1.5 é compatível); Kafka UI `kafbat` porque o `provectuslabs/kafka-ui` está abandonado.

## Limitações conhecidas

Não há outbox transacional (decisão do plano):

1. O ticket-service envia a mensagem dentro da transação do POST. Se o `RECEBIDO` chegar antes do commit, o evento é descartado (janela de milissegundos).
2. technical/financial gravam e depois publicam fora de transação: falha síncrona no envio perde `RECEBIDO`/`ATUALIZADO`.
3. Os consumidores descartam, com log, também erros transitórios de banco.
4. Com o Kafka fora, o POST responde 503 em cerca de 5 s (até cerca de 10 s no pior caso).

## Evidências

Kafka UI com os três tópicos:

![Tópicos no Kafka UI](docs/kafka-ui-topicos.png)

Mensagens do tópico `chamado-tecnico` (chave = id do chamado):

![Mensagens de chamado-tecnico](docs/kafka-ui-mensagens.png)

Swagger do ticket-service:

![Swagger do ticket-service](docs/swagger-ticket.png)

Histórico de um chamado (`GET /api/chamados/8/historico`), com `ABERTO`, `ENCAMINHADO`, `RECEBIDO_TECNICO`, `ATUALIZADO_TECNICO` e `FECHADO`:

![Histórico do chamado](docs/historico-chamado.png)
