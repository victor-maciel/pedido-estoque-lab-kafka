-- Transactional Outbox: eventos gravados na mesma transação do pedido
-- e publicados no Kafka por um relay (OutboxRelay).
CREATE TABLE outbox_eventos (

    id           BIGSERIAL    PRIMARY KEY,

    topico       VARCHAR(100) NOT NULL,   -- destino: pedido-criado

    chave        VARCHAR(100) NOT NULL,   -- chave Kafka: id do pedido

    payload      TEXT         NOT NULL,   -- JSON do evento

    criado_em    TIMESTAMP    NOT NULL,

    publicado_em TIMESTAMP                -- nulo = ainda não publicado

);

-- Acelera a busca do que falta publicar.
CREATE INDEX idx_outbox_pendentes ON outbox_eventos (id) WHERE publicado_em IS NULL;
