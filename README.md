# pedido-estoque-lab-kafka

> Dois microsserviços Spring Boot que conversam por eventos no Apache Kafka: a **API de Pedidos** registra o pedido e a **API de Estoque** decide, de forma assíncrona e idempotente, se ele é aprovado ou rejeitado.

![Java](https://img.shields.io/badge/Java-21-ED8B00?logo=openjdk&logoColor=white)
![Spring Boot](https://img.shields.io/badge/Spring_Boot-3-6DB33F?logo=springboot&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-KRaft-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-17-4169E1?logo=postgresql&logoColor=white)
![Flyway](https://img.shields.io/badge/Flyway-migrations-CC0200?logo=flyway&logoColor=white)
![License](https://img.shields.io/badge/license-MIT-blue)

Projeto de laboratório para estudar **arquitetura orientada a eventos**: comunicação entre microsserviços sem chamadas HTTP diretas, consistência eventual e processamento idempotente de mensagens.

---

## Fluxo

```
  Cliente                API de Pedidos (8081)              Kafka                  API de Estoque (8082)
     │   POST /pedidos          │                              │                              │
     │ ───────────────────────► │  salva pedido (PENDENTE)     │                              │
     │ ◄─── 201 Created ─────── │ ── PedidoCriado ───────────► │  tópico: pedido-criado       │
     │                          │                              │ ───────────────────────────► │  já processado? (idempotência)
     │                          │                              │                              │  há saldo? baixa no estoque
     │                          │                              │  tópico: pedido-processado   │
     │                          │ ◄─────────────────────────── │ ◄── PedidoProcessado ─────── │
     │                          │  status → APROVADO/REJEITADO │                              │
```

1. `POST /pedidos` grava o pedido como **PENDENTE** e publica `PedidoCriado` no tópico `pedido-criado`.
2. A API de Estoque consome o evento e, numa única transação:
   - verifica se aquele pedido **já foi processado** (tabela `processamentos_pedido`). Se sim, reenvia o resultado original sem mexer no saldo;
   - se o produto não existe ou o saldo é insuficiente, **rejeita** com o motivo;
   - se há saldo, **dá baixa** no estoque e aprova.
3. O resultado vai para o tópico `pedido-processado`, e a API de Pedidos atualiza o status do pedido.

## Destaques técnicos

- **Idempotência no consumidor**: o mesmo evento entregue duas vezes não baixa o estoque duas vezes.
- **Transação antes do evento**: a resposta só é publicada depois que a baixa e o registro de processamento foram gravados.
- **Rejeição como resposta de negócio**: produto inexistente ou sem saldo gera `REJEITADO` com motivo, em vez de exceção.
- **Eventos JSON sem acoplamento de classes**: cada serviço tem seus próprios DTOs de evento (`spring.json.add.type.headers=false`).
- **Confirmação manual (`ack`)**: o offset só avança depois que o pedido foi processado e a resposta publicada. Se a aplicação cair no meio, a mensagem volta.
- **Retry e Dead Letter Topic**: falhas técnicas são repetidas 3 vezes (2 s de intervalo) e, se persistirem, a mensagem vai para `<tópico>.DLT` em vez de travar a fila.
- **Mensagens inválidas não travam o consumidor**: JSON malformado vai direto para a DLT (`ErrorHandlingDeserializer`).
- Validação com Bean Validation, mapeamento com **MapStruct**, migrações com **Flyway**, tratamento global de exceções, **OpenAPI/Swagger** e **Actuator**.
- Perfis `dev` e `prod` separados.

## Stack

| Camada | Tecnologia |
|---|---|
| Linguagem | Java 21 |
| Framework | Spring Boot (Web, Data JPA, Validation, Actuator) |
| Mensageria | Apache Kafka 4 (KRaft) com Spring Kafka |
| Banco | PostgreSQL 17 + Flyway |
| Outros | MapStruct, Lombok, springdoc-openapi, JaCoCo |
| Testes | JUnit 5, Mockito, AssertJ |
| Infraestrutura | [backend-lab](https://github.com/victor-maciel/backend-lab) (Docker Compose) |

## Endpoints

| Serviço | Método | Rota | Descrição |
|---|---|---|---|
| Pedidos | `POST` | `/pedidos` | Cria o pedido e dispara o evento |
| Pedidos | `GET` | `/pedidos` / `/pedidos/{id}` | Lista ou busca pedidos |
| Pedidos | `PUT` / `DELETE` | `/pedidos/{id}` | Atualiza ou remove |
| Estoque | `POST` | `/estoques` | Cadastra produto e saldo |
| Estoque | `GET` | `/estoques` / `/estoques/{id}` | Lista ou busca itens |
| Estoque | `PUT` / `DELETE` | `/estoques/{id}` | Atualiza ou remove |

A documentação interativa fica em `/swagger-ui.html` em cada serviço.

## Como rodar

1. Suba a infraestrutura (PostgreSQL + Kafka) com o [backend-lab](https://github.com/victor-maciel/backend-lab):

   ```bash
   git clone https://github.com/victor-maciel/backend-lab.git
   cd backend-lab && cp .env.example .env && make start
   ```

2. Crie os bancos `pedidos` e `estoque` no PostgreSQL (o Compose só cria o banco definido em `POSTGRES_DB`) e ajuste host/credenciais em `application.properties` de cada API.

   O IP do servidor está fixo nos dois `application.properties` (banco e `spring.kafka.bootstrap-servers`) e precisa ser igual ao `HOST_IP` do `.env` do backend-lab, porque é o endereço que o Kafka anuncia aos clientes.

3. Rode cada serviço:

   ```bash
   cd api-estoque && ./mvnw spring-boot:run   # porta 8082
   cd api-pedidos && ./mvnw spring-boot:run   # porta 8081
   ```

4. Teste o fluxo:

   ```bash
   curl -X POST localhost:8082/estoques -H "Content-Type: application/json" \
        -d '{"produto":"Teclado","quantidade":10}'

   curl -X POST localhost:8081/pedidos -H "Content-Type: application/json" \
        -d '{"cliente":"Victor","produto":"Teclado","quantidade":2}'

   curl localhost:8081/pedidos   # o status muda de PENDENTE para APROVADO
   ```

## Confiabilidade

| Problema | Solução |
|---|---|
| O Kafka entrega a mesma mensagem duas vezes | Idempotência: tabela `processamentos_pedido` no Estoque; o Pedidos só aceita resultado para pedido `PENDENTE` |
| Falha temporária (banco ou broker fora do ar) | Retry: 3 repetições com 2 s de intervalo |
| Falha permanente (JSON inválido, dado impossível) | Envio direto para `pedido-criado.DLT` ou `pedido-processado.DLT` |
| Resposta perdida depois da baixa | Sem `ack`, a mensagem volta e o Estoque reenvia o resultado original sem baixar de novo |

Faltar saldo ou produto **não** é erro: é um resultado de negócio (`REJEITADO`). Só falhas técnicas passam por retry e DLT.

Detalhes da implementação, no backend-lab e nas APIs, e os limites conhecidos: [docs/kafka.md](docs/kafka.md).

## Testes

Dentro de `api-pedidos` e de `api-estoque`:

```bash
./mvnw test "-Dtest=*ServiceTest,*ConsumerTest,*ProducerTest,KafkaConsumerConfigTest"
```

Esses testes usam Mockito e o contêiner do Spring: **não precisam de banco nem de Kafka**. Não rode `./mvnw test` sem filtro com as APIs ativas: os `*ApplicationTests` sobem a aplicação inteira contra o banco e o Kafka reais e entram no mesmo consumer group da aplicação em execução.

| Teste | O que garante |
|---|---|
| `EstoqueServiceTest` | aprovação, rejeições e idempotência (sem baixa dupla) |
| `PedidoServiceTest` | atualização de status e proteção contra resultado repetido ou inválido |
| `PedidoCriadoConsumerTest`, `PedidoProcessadoConsumerTest` | ordem: processar, publicar e só então confirmar; falha não confirma |
| `PedidoProducerTest`, `PedidoProcessadoProducerTest` | tópico, chave e comportamento diante de falha |
| `KafkaConsumerConfigTest` | retry, DLT e confirmação manual montados corretamente |

### Roteiro manual no Kafbat

Pré-requisito: as duas APIs no ar e um `Mouse` com saldo em `POST /estoques`. Use **Topics → (tópico) → Produce Message**.

| # | Ação | Resultado esperado |
|---|---|---|
| 1 | Pedido de `Mouse`, quantidade 2 | `APROVADO`; saldo diminui 2 |
| 2 | Pedido de `Mouse`, quantidade 999 | `REJEITADO`; saldo igual |
| 3 | Pedido de produto inexistente | `REJEITADO`; saldo igual |
| 4 | Republicar o `PedidoCriado` de um pedido já aprovado | log `já processado` no Estoque; saldo igual |
| 5 | Texto que não é JSON em `pedido-criado` | vai direto para `pedido-criado.DLT`, sem retry |
| 6 | `PedidoCriado` com `"quantidade": null` | 3 avisos de nova tentativa e depois `pedido-criado.DLT` |
| 7 | Resultado para um pedido inexistente em `pedido-processado` | vai direto para `pedido-processado.DLT` |
| 8 | Pedido normal depois de qualquer falha | continua sendo processado |

## Próximos passos

- [ ] Testes de integração com Testcontainers
- [ ] Observabilidade com Prometheus e Grafana
- [ ] Pipeline de CI com GitHub Actions

## Licença

[MIT](LICENSE)
