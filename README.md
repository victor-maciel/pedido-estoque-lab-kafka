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

2. Crie os bancos `pedidos` e `estoque` no PostgreSQL e ajuste host/credenciais em `application.properties` de cada API.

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

## Próximos passos

- [ ] Dead Letter Topic para mensagens com erro
- [ ] Testes de integração com Testcontainers
- [ ] Observabilidade com Prometheus e Grafana
- [ ] Pipeline de CI com GitHub Actions

## Licença

[MIT](LICENSE)
