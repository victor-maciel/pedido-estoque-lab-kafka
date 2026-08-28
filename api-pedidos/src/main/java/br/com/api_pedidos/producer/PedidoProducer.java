package br.com.api_pedidos.producer;

import br.com.api_pedidos.event.PedidoCriado;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class PedidoProducer {

    /*
     * Producer responsável por publicar eventos de pedidos
     * no tópico Kafka "pedido-criado".
     */
    private static final String TOPIC = "pedido-criado";

    private final KafkaTemplate<String, PedidoCriado> kafkaTemplate;

    /**
     * Publica um evento de pedido criado no Kafka.
     *
     * @param evento evento contendo os dados do pedido criado
     */
    public void enviar(PedidoCriado evento) {

        kafkaTemplate.send(
                TOPIC,
                String.valueOf(evento.pedidoId()),
                evento
        );
    }
}