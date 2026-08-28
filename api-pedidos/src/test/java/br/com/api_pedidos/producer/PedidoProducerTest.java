package br.com.api_pedidos.producer;

import br.com.api_pedidos.event.PedidoCriado;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest
class PedidoProducerTest {

    @Autowired
    private PedidoProducer pedidoProducer;

    @Test
    void devePublicarPedidoCriadoNoKafka() {

        PedidoCriado evento = new PedidoCriado(
                1L,
                "Victor",
                "Notebook",
                2
        );

        pedidoProducer.enviar(evento);
    }
}