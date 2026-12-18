# Como o Kafka foi implementado

## 1. Lado da infraestrutura (backend-lab)

O repositório **backend-lab** entrega um Kafka pronto para qualquer projeto, com um único `docker compose up`.

| Decisão | Como está | Por quê |
|---|---|---|
| Imagem | `apache/kafka:4.0.0` | Kafka oficial, sem ZooKeeper |
| Modo | **KRaft**: o mesmo processo é `broker` e `controller` | um nó só, suficiente para laboratório |
| Listeners | `PLAINTEXT://:9092` e `CONTROLLER://:9093` | o 9093 é interno ao Kafka |
| Endereço anunciado | `PLAINTEXT://${HOST_IP}:${KAFKA_PORT}` | **é o ponto mais importante**, veja abaixo |
| Fatores de replicação | `1` nos tópicos internos | só existe um broker |
| Dados | volume `backend-lab_kafka_data` | os tópicos sobrevivem a `docker compose down` |
| Healthcheck | lista tópicos com `kafka-topics.sh` | o Kafbat só inicia quando o broker responde |
| Rede | `backend-network` | os contêineres se encontram pelo nome |
| Kafbat UI | porta 8080, aponta para `backend-kafka:9092` | visualizar tópicos, mensagens e grupos |

**Endereço anunciado.** Ao conectar, o cliente recebe do broker o endereço para o qual deve falar dali em diante. As APIs rodam **fora** do Docker, na máquina de desenvolvimento, então o broker precisa anunciar o IP do servidor (`HOST_IP`) e não o nome interno `backend-kafka`. Se `HOST_IP` estiver errado, a conexão inicial funciona e o envio e o consumo falham. Por isso o mesmo IP está nos `application.properties` das duas APIs.

**Tópicos.** O projeto não define tópicos no código. Eles são criados pelo broker (criação automática) ou pelo Kafbat. Os tópicos de falha (`*.DLT`) nascem na primeira mensagem que falhar. Todos têm 1 partição, porque há 1 consumidor por serviço.

## 2. Lado das APIs

### Tópicos e contratos

| Tópico | Quem publica | Quem consome | Conteúdo |
|---|---|---|---|
| `pedido-criado` | Pedidos | Estoque (grupo `api-estoque`) | `pedidoId`, `cliente`, `produto`, `quantidade` |
| `pedido-processado` | Estoque | Pedidos (grupo `api-pedidos`) | `pedidoId`, `status` (`APROVADO`/`REJEITADO`), `motivo` |
| `pedido-criado.DLT` | Estoque | análise manual | mensagens que falharam |
| `pedido-processado.DLT` | Pedidos | análise manual | mensagens que falharam |

**O contrato é o JSON.** Não há biblioteca compartilhada: cada API tem a sua cópia das classes do evento (`PedidoCriado` é um `record` em Pedidos e uma classe Lombok em Estoque). Os nomes dos campos precisam coincidir. Isso mantém os serviços desacoplados, ao custo de manter as duas cópias alinhadas.

### Publicar (producer)

- Serialização: chave com `StringSerializer` (o id do pedido) e valor com `JsonSerializer`, sem cabeçalho de tipo (`spring.json.add.type.headers=false`). Assim o consumidor não precisa ter a mesma classe Java nem o mesmo pacote.
- **Chave = id do pedido.** O Kafka garante ordem dentro de uma partição, e a chave decide a partição. Eventos do mesmo pedido ficam sempre em sequência.
- **Pedidos** envia de forma assíncrona e registra sucesso ou falha no log.
- **Estoque** espera a confirmação do broker (`join()`). Se o envio falhar, o listener lança exceção e a mensagem de origem **não** é confirmada, então será reprocessada.

### Consumir (consumer)

Cada API tem um `KafkaConsumerConfig` próprio, em Java (não por propriedades), que define:

1. **Desserialização.** `JsonDeserializer` para o tipo do evento, embrulhado em `ErrorHandlingDeserializer`. Sem esse invólucro, uma mensagem com JSON inválido derrubaria o consumidor num laço, tentando ler sempre o mesmo registro.
2. **Confirmação manual (`MANUAL_IMMEDIATE`).** O offset só avança quando o listener chama `ack.acknowledge()`, e isso acontece por último. Se a aplicação cair no meio, a mensagem volta.
3. **Tratador de erros.** Veja a seção seguinte.

### Ordem das operações no Estoque

```
recebe PedidoCriado
  └─ processarPedido()  [transação do banco]
       ├─ pedido já registrado?  sim → devolve o resultado guardado
       └─ não → decide, dá baixa e registra  (tudo na mesma transação)
  └─ publica PedidoProcessado   (aguarda o broker)
  └─ ack.acknowledge()
```

## 3. Confiabilidade

### Por que cada peça existe

| Problema | Solução | Onde |
|---|---|---|
| A mesma mensagem chega duas vezes (o Kafka entrega *pelo menos uma vez*) | **Idempotência:** tabela `processamentos_pedido` com `pedido_id` como chave primária; repetição devolve a resposta original sem tocar no saldo | Estoque, migração `V2` |
| Resultado repetido ou fora de ordem | Só um pedido `PENDENTE` aceita resultado | Pedidos, `processarResultado` |
| Falha temporária (banco ou broker fora do ar) | **Retry:** 3 repetições com 2 s de intervalo | tratador de erros |
| Falha permanente (JSON inválido, dado impossível) | **DLT:** a mensagem vai para `<tópico>.DLT` e o consumo segue | tratador de erros |
| Falha em um item trava a fila inteira | Após esgotar as tentativas, a mensagem é desviada e o offset avança | `DeadLetterPublishingRecoverer` + `commitRecovered` |
| Banco gravado, mas resposta não publicada (*dual write*) | Sem `ack`, a mensagem volta; a idempotência reenvia a resposta sem baixar de novo | consumer + service |

### O que vai direto para a DLT, sem retry

- Mensagem que não vira o objeto esperado (`DeserializationException`).
- Em Pedidos: pedido inexistente, status inválido e texto que não é um status. Repetir não muda o resultado.

### Rejeição não é erro

Faltar saldo ou produto é um **resultado de negócio**: gera o evento `REJEITADO`, e o pedido termina com o status certo. Apenas falhas **técnicas** passam por retry e DLT.

### Limites conhecidos

- Durante o retry, a partição inteira espera. Isso preserva a ordem, mas atrasa as mensagens seguintes (cerca de 6 s por mensagem problemática).
- Nada reprocessa a DLT automaticamente. Hoje a análise e o reenvio são manuais, pelo Kafbat.
- A idempotência assume que `pedidoId` identifica um único pedido. Se o banco de Pedidos for recriado e os ids recomeçarem, o Estoque tratará pedidos novos como repetidos.
- O motivo da rejeição não é gravado no pedido, apenas registrado no log. Guardá-lo exigiria uma coluna nova e uma migração.
- Em Pedidos, `PedidoCriado` usa *Transactional Outbox*: `PedidoService.criar` grava o pedido e uma linha em `outbox_eventos` na mesma transação, e o `OutboxRelay` (`@Scheduled`, 1 s) publica no Kafka e só então preenche `publicado_em`. Garantia *pelo menos uma vez*: duplicatas são absorvidas pela idempotência do Estoque. Não há limpeza das linhas antigas nem proteção para várias instâncias (`SKIP LOCKED`).
