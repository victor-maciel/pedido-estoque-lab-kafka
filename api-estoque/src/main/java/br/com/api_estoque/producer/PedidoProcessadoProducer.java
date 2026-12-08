package br.com.api_estoque.producer;

import br.com.api_estoque.event.PedidoProcessado;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class PedidoProcessadoProducer {

    private static final String TOPIC = "pedido-processado";

    private final KafkaTemplate<String, PedidoProcessado> kafkaTemplate;

    public void enviar(PedidoProcessado evento) {

        // A chave garante que eventos do mesmo pedido vão para a mesma partição.
        // join() espera o Kafka confirmar; se o envio falhar, lança exceção.
        kafkaTemplate.send(TOPIC, String.valueOf(evento.pedidoId()), evento)
                .join();
    }
}