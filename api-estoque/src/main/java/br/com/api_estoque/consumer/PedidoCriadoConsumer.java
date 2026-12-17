package br.com.api_estoque.consumer;

import br.com.api_estoque.event.PedidoCriado;
import br.com.api_estoque.event.PedidoProcessado;
import br.com.api_estoque.producer.PedidoProcessadoProducer;
import br.com.api_estoque.service.EstoqueService;
import lombok.RequiredArgsConstructor;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class PedidoCriadoConsumer {

    private final EstoqueService estoqueService;
    private final PedidoProcessadoProducer pedidoProcessadoProducer;

    /**
     * Recebe eventos de criação de pedidos, solicita a baixa do estoque
     * e publica o resultado para a API de Pedidos.
     *
     * Se qualquer etapa lançar exceção, o acknowledge não acontece e o
     * tratador de erros (retry + DLT) assume a mensagem.
     */
    @KafkaListener(
            topics = "pedido-criado",
            groupId = "api-estoque",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumir(PedidoCriado evento, Acknowledgment ack) {

        // 1. Processa; a transação do banco termina quando o método retorna.
        PedidoProcessado resultado = estoqueService.processarPedido(evento);

        // 2. Só então avisa a API de Pedidos (aguarda a confirmação do Kafka).
        pedidoProcessadoProducer.enviar(resultado);

        // 3. Por último, confirma a mensagem. Se a aplicação cair antes
        //    deste ponto, a mensagem é entregue de novo e a idempotência
        //    do service impede a baixa duplicada.
        ack.acknowledge();
    }
}
