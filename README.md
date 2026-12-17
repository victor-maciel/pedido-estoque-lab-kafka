# pedido-estoque-lab-kafka

Laboratório de aprendizado de **Spring Boot**, **Apache Kafka** e **arquitetura de microsserviços**.

Duas APIs independentes, uma de **Pedidos** e outra de **Estoque**, conversam apenas por eventos no Kafka. Nenhuma conhece a implementação da outra.

```
                 pedido-criado                      pedido-processado
  API Pedidos ─────────────────▶  Kafka  ─────────────────────────▶ API Pedidos
   (8081)                         (backend-lab)                       (consome)
      │                              │
      │                              ▼ pedido-criado
      ▼                         API Estoque (8082)
  PostgreSQL "pedidos"          baixa o saldo e publica o resultado
                                     │
                                     ▼
                                PostgreSQL "estoque"
```

## Fluxo de negócio

1. `POST /pedidos` salva o pedido com status `PENDENTE` e publica `PedidoCriado`.
2. A API de Estoque recebe o evento e procura o produto pelo nome (sem diferenciar maiúsculas).
   - Há saldo: dá baixa e responde `APROVADO`.
   - Saldo insuficiente ou produto inexistente: não altera o saldo e responde `REJEITADO` com o motivo.
3. A API de Pedidos recebe o resultado e atualiza o pedido para `APROVADO` ou `REJEITADO`.

## Tecnologias

Java 21 · Spring Boot 3.5 · Spring Kafka · Spring Data JPA · PostgreSQL · Flyway · MapStruct · Lombok · Springdoc (Swagger) · JUnit 5 e Mockito.

## Infraestrutura

PostgreSQL, Kafka e ferramentas administrativas vêm do repositório irmão **backend-lab** (Docker Compose). Este repositório não sobe infraestrutura.

| Item | Observação |
|---|---|
| Kafka | `apache/kafka:4.0.0`, modo KRaft, porta 9092 |
| PostgreSQL | porta 5432; crie os bancos `pedidos` e `estoque` (o Compose cria apenas o definido em `POSTGRES_DB`) |
| Kafbat UI | porta 8080 do servidor; mostra tópicos, mensagens e consumer groups |
| pgAdmin | porta 5050 do servidor |

O IP do servidor está fixo nos dois `application.properties` (datasource e `spring.kafka.bootstrap-servers`). Ele precisa ser igual ao `HOST_IP` do `.env` do backend-lab, porque é o endereço que o Kafka anuncia aos clientes.

## Como executar

Cada API é um projeto Maven independente. Em dois terminais:

```powershell
cd api-pedidos
.\mvnw.cmd spring-boot:run     # http://localhost:8081  (Swagger em /swagger-ui.html)

cd api-estoque
.\mvnw.cmd spring-boot:run     # http://localhost:8082
```

O Flyway cria as tabelas na primeira inicialização.

## Endpoints

| API | Método e rota | Função |
|---|---|---|
| Pedidos | `POST /pedidos` | cria o pedido e publica `PedidoCriado` |
| Pedidos | `GET /pedidos`, `GET /pedidos/{id}` | consulta |
| Pedidos | `PUT /pedidos/{id}`, `DELETE /pedidos/{id}` | altera e remove |
| Estoque | `POST /estoques`, `GET /estoques`, `GET /estoques/{id}` | cadastro e consulta |
| Estoque | `PUT /estoques/{id}`, `DELETE /estoques/{id}` | altera e remove |

## Testes

```powershell
.\mvnw.cmd test "-Dtest=*ServiceTest,*ConsumerTest,*ProducerTest,KafkaConsumerConfigTest"
```

Execute dentro de `api-pedidos` e de `api-estoque`. Esses testes usam Mockito e o contêiner do Spring: **não precisam de banco nem de Kafka**.

Não rode `.\mvnw.cmd test` sem filtro com as APIs ativas: os testes `*ApplicationTests` sobem a aplicação inteira contra o banco e o Kafka reais e entram no mesmo consumer group da aplicação em execução.

| Teste | O que garante |
|---|---|
| `EstoqueServiceTest` | aprovação, rejeições e idempotência (sem baixa dupla) |
| `PedidoServiceTest` | atualização de status e proteção contra resultado repetido ou inválido |
| `PedidoCriadoConsumerTest` | ordem: processar, publicar e só então confirmar; falha não confirma |
| `PedidoProcessadoConsumerTest` | atualiza o pedido e confirma; falha não confirma |
| `PedidoProducerTest`, `PedidoProcessadoProducerTest` | tópico, chave e comportamento diante de falha |
| `KafkaConsumerConfigTest` | retry, DLT e confirmação manual montados corretamente |

## Roteiro de testes manuais

Pré-requisito: as duas APIs no ar e um registro `Mouse` com saldo em `POST /estoques`.

| # | Ação | Resultado esperado |
|---|---|---|
| 1 | Pedido de `Mouse`, quantidade 2 | `APROVADO`; saldo diminui 2 |
| 2 | Pedido de `Mouse`, quantidade 999 | `REJEITADO`; saldo igual |
| 3 | Pedido de produto inexistente | `REJEITADO`; saldo igual |
| 4 | Republicar o `PedidoCriado` de um pedido já aprovado, pelo Kafbat | log `já processado` no Estoque; saldo igual; Pedidos ignora o resultado repetido |
| 5 | Publicar texto que não é JSON em `pedido-criado` | vai direto para `pedido-criado.DLT`, sem retry |
| 6 | Publicar `PedidoCriado` com `"quantidade": null` | 3 avisos de nova tentativa (2 s de intervalo) e depois `pedido-criado.DLT` |
| 7 | Publicar em `pedido-processado` um resultado para um pedido que não existe | vai direto para `pedido-processado.DLT` |
| 8 | Depois de qualquer falha, criar um pedido normal | continua sendo processado |

## Documentação

- [docs/kafka.md](docs/kafka.md): como o Kafka foi implementado, nas APIs e no backend-lab.

## Progresso

- [x] 2.0 Estrutura e documentação inicial
- [x] 2.1 API de Pedidos
- [x] 2.2 API de Estoque
- [x] 2.3 Kafka Producer
- [x] 2.4 Kafka Consumer
- [x] 2.5 Confiabilidade: tratamento de erros, confirmação manual, retry, DLT, idempotência, testes automatizados e documentação
