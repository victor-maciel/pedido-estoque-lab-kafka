package br.com.api_pedidos.producer;

import br.com.api_pedidos.event.PedidoCriado;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

@Slf4j
@Component
@RequiredArgsConstructor
public class PedidoProducer {

    /*
     * Producer responsável por publicar eventos de pedidos
     * no tópico Kafka "pedido-criado".
     */
    public static final String TOPIC = "pedido-criado";

    private final KafkaTemplate<String, PedidoCriado> kafkaTemplate;

    /**
     * Publica um evento de pedido criado no Kafka.
     *
     * O envio é assíncrono; o resultado é registrado no log e o future é
     * devolvido para o OutboxRelay aguardar a confirmação do broker.
     *
     * @param evento evento contendo os dados do pedido criado
     */
    public CompletableFuture<SendResult<String, PedidoCriado>> enviar(PedidoCriado evento) {

        return kafkaTemplate.send(
                TOPIC,
                String.valueOf(evento.pedidoId()),
                evento
        ).whenComplete((resultado, erro) -> {
            if (erro != null) {
                log.error("Falha ao publicar PedidoCriado do pedido {}",
                        evento.pedidoId(), erro);
            } else {
                log.info("PedidoCriado publicado: pedido {} -> {}-{}@{}",
                        evento.pedidoId(),
                        resultado.getRecordMetadata().topic(),
                        resultado.getRecordMetadata().partition(),
                        resultado.getRecordMetadata().offset());
            }
        });
    }
}
