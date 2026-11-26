package br.com.api_estoque.consumer;

import br.com.api_estoque.event.PedidoCriado;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PedidoCriadoConsumer {

    /*
     * Consome os eventos de criação de pedidos publicados
     * pela API de Pedidos.
     */
    @KafkaListener(
            topics = "pedido-criado",
            groupId = "api-estoque",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumir(PedidoCriado evento) {

        System.out.println("Pedido recebido pelo estoque:");
        System.out.println(evento);
    }
}