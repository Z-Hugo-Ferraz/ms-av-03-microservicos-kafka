# Plano de implementação — MS-AV-03: Microsserviços com Kafka

Repositório: `av3` (MS-AV-03). Base de código e arquitetura: AV2 (`ms-av-02-seguranca-observabilidade`).

Este documento é o plano seguido na implementação. O estado final, como rodar e as limitações estão no `README.md`. Tudo que for produzido nesta atividade fica dentro de `av3`, que será publicada em um repositório público no GitHub.

Ajustes feitos durante a implementação:

- `spring-retry` é necessário para o retry do config client.
- O import do config-server fica desligado no perfil `test` (documento `on-profile: "!test"`).
- `spring.kafka.producer.properties.max.block.ms: 5000` no config-server.
- Actuator expõe só `health` nos 4 serviços, para os healthchecks do Compose.

## 1. Escopo e decisões fechadas

- Quatro microsserviços Spring Boot: `config-server`, `ticket-service`, `technical-service` e `financial-service`, mais Kafka, Kafka UI e Docker Compose.
- **Estrutura igual à AV2:** cada serviço é um projeto Maven independente em sua própria pasta (`pom.xml`, Maven Wrapper, `Dockerfile`, `src/`). Na raiz de `av3` ficam apenas `compose.yml`, `README.md`, este plano, `scripts/` e `docs/`.
- **Stack igual à AV2:** Java 21, Spring Boot **4.1.2** (mesma versão da AV2), Maven Wrapper, springdoc **3.2.0**, imagens Eclipse Temurin 21 (`21.0.8_9`, como na AV2). Spring Cloud **2025.1.5**, BOM importado em `dependencyManagement` (o start.spring.io, consultado em 01/12/2026, indica essa versão para Boot `>=4.0.0 <4.2.0-M1`).
- **Módulos do Boot 4** (modularizado): Kafka via `spring-boot-starter-kafka` (testes: `spring-boot-starter-kafka-test`, que traz `@EmbeddedKafka`); console H2 via `spring-boot-h2console`; web via `spring-boot-starter-webmvc`, como na AV2.
- **Persistência igual à AV2** (a AV3 não especifica): `JdbcTemplate` + `schema.sql` idempotente, sem JPA, organização controller → service → JDBC, sem interfaces ou camadas desnecessárias. Cada serviço tem seu próprio banco H2 em arquivo.
- **Configuração centralizada:** os três serviços de negócio só têm localmente `spring.application.name` e `spring.config.import=configserver:...`. Porta, Kafka e H2 vêm do config-server (backend `native`, arquivos dentro do próprio projeto `config-server`).
- **Histórico com tópico de retorno:** `technical-service` e `financial-service` publicam eventos no tópico `chamado-atualizado`; o `ticket-service` consome e grava no histórico e no status.
- **Regra de fechamento:** o primeiro `PUT` bem-sucedido no serviço do setor registra o atendimento e o chamado passa a `FECHADO` no `ticket-service`. PUTs posteriores continuam gerando eventos de histórico.
- **Extras escolhidos:** Swagger/OpenAPI em cada serviço, console H2 em cada serviço (uso local), Kafka UI no Compose e roteiro PowerShell ponta a ponta.
- Erros JSON simples com campo `mensagem`, como na AV2.

Não implementar: segurança/autenticação, Prometheus/Grafana, Eureka/Gateway, JPA, framework de migrações, outbox transacional, paginação, frontend, Kubernetes.

## 2. Contratos

### 2.1. Portas e infraestrutura

| Componente | Porta host | Nome na rede Docker |
| --- | --- | --- |
| config-server | 8888 | `config-server:8888` |
| ticket-service | 8081 | `ticket-service:8081` |
| technical-service | 8082 | `technical-service:8082` |
| financial-service | 8083 | `financial-service:8083` |
| Kafka (KRaft, nó único, imagem `apache/kafka:4.3.2`) | 9092 (host) | `kafka:29092` (interno) |
| Kafka UI | 8090 | — |

Todas as portas publicadas só em `127.0.0.1`, como na AV2.

### 2.2. Config Server (MS 4)

- Dependência `spring-cloud-config-server`, `@EnableConfigServer`, `server.port=8888`, perfil `native` com `search-locations: classpath:/config`.
- Arquivos `config/ticket-service.yml`, `config/technical-service.yml`, `config/financial-service.yml`, cada um com:
  - `server.port`;
  - `spring.kafka.bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}` (o placeholder é resolvido no cliente: `localhost` ao rodar local, `kafka:29092` no Compose), serializadores String, `group-id` próprio, `auto-offset-reset: earliest`;
  - `spring.datasource.url: ${DB_URL:jdbc:h2:file:./data/<servico>db}`, usuário `sa`, senha vazia, `spring.sql.init.mode: always`;
  - `spring.h2.console.enabled: true` e `spring.h2.console.settings.web-allow-others` conforme necessário no container.
- Actuator `health` exposto para o healthcheck do Compose.
- Serviços clientes: `spring-cloud-starter-config` e `spring.config.import=configserver:${CONFIG_SERVER_URL:http://localhost:8888}` (obrigatório, sem `optional:`, para provar que a configuração vem do servidor), com `spring.cloud.config.fail-fast=true` e retry.
- Testes dos clientes desligam o config server (`spring.cloud.config.enabled=false`) e usam H2 em memória + Kafka embarcado.

### 2.3. Mensagens Kafka

Serialização: `StringSerializer`/`StringDeserializer` com JSON montado via Jackson nas aplicações, sem cabeçalhos de tipo Java (os serviços não compartilham classes). Chave da mensagem = id do chamado (garante ordem por chamado).

| Tópico | Produtor | Consumidor | Corpo |
| --- | --- | --- | --- |
| `chamado-tecnico` | ticket-service | technical-service | `{"id":1,"nomeCliente":"...","descricao":"..."}` |
| `chamado-financeiro` | ticket-service | financial-service | `{"id":2,"nomeCliente":"...","descricao":"..."}` |
| `chamado-atualizado` | technical-service, financial-service | ticket-service | `{"id":1,"setor":"TECNICO","evento":"RECEBIDO"\|"ATUALIZADO","dataHora":"..."}` |

Tópicos criados por beans `NewTopic` (1 partição, réplica 1) no serviço produtor. Os dois tópicos de entrada carregam **apenas** id, nomeCliente e descricao, como pede o enunciado.

Idempotência: consumidores ignoram mensagem cujo id já existe (reentrega não duplica nem sobrescreve dados preenchidos pelo PUT). Mensagem inválida é registrada em log e descartada, sem travar o consumidor.

### 2.4. ticket-service (MS 1)

Tabelas:

| Tabela | Colunas |
| --- | --- |
| `chamados` | `id BIGINT IDENTITY PK`; `nome_cliente VARCHAR(150) NOT NULL`; `email VARCHAR(150) NOT NULL`; `telefone VARCHAR(30) NOT NULL`; `categoria VARCHAR(20) NOT NULL` (TECNICO/FINANCEIRO); `descricao VARCHAR(2000) NOT NULL`; `status VARCHAR(10) NOT NULL` (ABERTO/FECHADO); `data_abertura TIMESTAMP NOT NULL` |
| `historico_chamados` | `id BIGINT IDENTITY PK`; `chamado_id BIGINT NOT NULL REFERENCES chamados(id)`; `evento VARCHAR(30) NOT NULL`; `descricao VARCHAR(255)`; `data_hora TIMESTAMP NOT NULL` |

Endpoints:

| Método e rota | Entrada | Sucesso | Falhas |
| --- | --- | --- | --- |
| `POST /api/chamados` | `nomeCliente`, `email`, `telefone`, `categoria`, `descricao` | 201 + chamado completo + `Location` | 400 entrada inválida; 503 Kafka indisponível |
| `GET /api/chamados/{id}` | — | 200 | 400 id inválido; 404 |
| `GET /api/chamados` | — | 200, lista | — |
| `GET /api/chamados/{id}/historico` | — | 200, lista em ordem cronológica `{evento, descricao, dataHora}` | 400; 404 |

Fluxo do POST: validar → gravar chamado `ABERTO` com `dataAbertura` do servidor → evento `ABERTO` → enviar para o tópico da categoria aguardando confirmação (timeout curto) → evento `ENCAMINHADO` ("fila chamado-tecnico"). Tudo em uma transação: se o envio falhar, nada fica gravado e a resposta é 503. `id`, `status` e `dataAbertura` enviados pelo cliente são ignorados.

Consumo de `chamado-atualizado`: grava evento `RECEBIDO_<SETOR>` ou `ATUALIZADO_<SETOR>` no histórico; no primeiro `ATUALIZADO` grava também `FECHADO` e muda o status. Id desconhecido é registrado em log e ignorado.

### 2.5. technical-service (MS 2)

Tabela `chamados_tecnicos`: `id BIGINT PK` (vem da mensagem, não é identity); `nome_cliente`; `descricao`; `tipo_conexao VARCHAR(10)` (FIBRA/RADIO/CABO); `velocidade_contratada INT` (Mbps); `velocidade_informada INT` (Mbps); `possui_sinal BOOLEAN`; `endereco_instalacao VARCHAR(255)`; `necessita_visita BOOLEAN`. Campos complementares nulos até o PUT.

| Método e rota | Entrada | Sucesso | Falhas |
| --- | --- | --- | --- |
| `PUT /api/chamados/tecnico/{id}` | os 6 campos complementares, todos obrigatórios; velocidades ≥ 0 | 200 + chamado | 400; 404 |
| `GET /api/chamados/tecnico/{id}` | — | 200 | 400; 404 |
| `GET /api/chamados/tecnico` | — | 200, lista | — |

Ao consumir de `chamado-tecnico`: grava os 3 campos e publica `RECEBIDO`. Após cada PUT: publica `ATUALIZADO`. A simulação de encaminhamento à equipe técnica é um log informativo (incluindo "visita técnica agendada" quando `necessitaVisita=true`). id, nomeCliente e descricao não são alteráveis pelo PUT.

### 2.6. financial-service (MS 3)

Tabela `chamados_financeiros`: `id BIGINT PK`; `nome_cliente`; `descricao`; `numero_fatura VARCHAR(50)`; `valor_fatura DECIMAL(12,2)`; `data_vencimento DATE`; `data_pagamento DATE`; `forma_pagamento VARCHAR(10)` (PIX/BOLETO/CARTAO).

| Método e rota | Entrada | Sucesso | Falhas |
| --- | --- | --- | --- |
| `PUT /api/chamados/financeiro/{id}` | `numeroFatura`, `valorFatura` (> 0) e `dataVencimento` obrigatórios; `dataPagamento` e `formaPagamento` opcionais (fatura em aberto), mas informados juntos | 200 + chamado | 400; 404 |
| `GET /api/chamados/financeiro/{id}` | — | 200 | 400; 404 |
| `GET /api/chamados/financeiro` | — | 200, lista | — |

O enunciado descreve os GETs financeiros como "chamado técnico"; tratamos como erro de digitação e o Swagger dirá "chamado financeiro". Eventos e idempotência iguais ao technical-service.

## 3. Docker Compose

`compose.yml` na raiz de `av3`, com build de cada pasta:

- `kafka` (`apache/kafka:4.3.2`, KRaft, listeners `PLAINTEXT://kafka:29092` e `PLAINTEXT_HOST://localhost:9092`, healthcheck);
- `kafka-ui` (`kafbat/kafka-ui:v1.5.1`, continuação mantida do `provectuslabs/kafka-ui`, abandonado desde 2024) apontando para `kafka:29092`;
- `config-server` com healthcheck em `/actuator/health`;
- os três serviços com `depends_on` saudável de `kafka` e `config-server`, variáveis `CONFIG_SERVER_URL`, `KAFKA_BOOTSTRAP_SERVERS`, `DB_URL=jdbc:h2:file:/app/data/<servico>db` e um volume de dados por serviço.

Todas as imagens com versão fixa. Dockerfile de cada serviço no padrão da AV2 (build multi-stage com Temurin 21).

## 4. Testes

- Cada serviço: testes com H2 em memória e `@EmbeddedKafka` (spring-kafka-test), config server desligado no perfil `test`.
  - ticket: validação 400, POST grava + publica no tópico certo com apenas os 3 campos, 404, listagem, histórico, consumo de `chamado-atualizado` fecha o chamado, falha de envio → 503 sem gravação.
  - technical/financial: consumo grava os 3 campos e publica `RECEBIDO`; reentrega não duplica; PUT válido/ inválido/ 404; PUT publica `ATUALIZADO`; listagem.
  - config-server: sobe e entrega `server.port`, Kafka e H2 de cada serviço (`/ticket-service/default` etc.).
- `scripts/testar-api.ps1`: com a stack de pé, abre um chamado de cada categoria, aguarda (polling com timeout) a chegada nos serviços consumidores, faz os PUTs, confere `FECHADO` e o histórico completo no ticket-service e casos 400/404.

## 5. Ordem de execução

1. (Compatibilidade Boot × Cloud já verificada, ver seção 1.) Gerar os 4 projetos (Wrapper, pom, Dockerfile, `.gitignore`, `.dockerignore`), `git init` em `av3`.
2. config-server com os três arquivos de configuração e teste.
3. ticket-service (schema, POST/GET/histórico, produtor, consumidor de retorno, testes).
4. technical-service e financial-service (independentes entre si).
5. `compose.yml` + Kafka UI; subir a stack e rodar `scripts/testar-api.ps1`.
6. README (arquitetura com diagrama, portas, comandos Windows, exemplos curl, Swagger, H2 console, Kafka UI, decisões) e capturas em `docs/` (Kafka UI com os tópicos, Swagger).
7. Revisão final; criar o repositório público `ms-av-03-microservicos-kafka` na conta GitHub já autenticada e enviar (pedir confirmação antes de publicar).

Comandos no Windows seguem a AV2 (`$env:JAVA_HOME = 'C:\Program Files\Eclipse Adoptium\jdk-21.0.5.11-hotspot'`, `./mvnw.cmd test` em cada pasta, `docker compose up --build -d` na raiz).

## 6. Critérios de conclusão

- Os 10 endpoints do enunciado (4 no ticket, 3 no technical, 3 no financial) respondem com os caminhos exatos.
- Chamado TECNICO chega só em `chamado-tecnico`; FINANCEIRO só em `chamado-financeiro`; mensagens com apenas id, nomeCliente e descricao.
- Consumidores persistem os 3 campos iniciais com os demais nulos; PUT preenche os demais.
- Histórico mostra ABERTO → ENCAMINHADO → RECEBIDO → ATUALIZADO → FECHADO; status muda para FECHADO.
- Porta, Kafka e H2 de cada serviço vêm exclusivamente do config-server.
- Cada serviço tem seu próprio banco H2, visível no console H2.
- Testes de todos os serviços passam; stack sobe com um comando; roteiro ponta a ponta passa.
- Repositório público com README e evidências.
