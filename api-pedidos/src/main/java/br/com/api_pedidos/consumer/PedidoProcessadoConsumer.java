package br.com.api_pedidos.consumer;

import br.com.api_pedidos.event.PedidoProcessado;
import br.com.api_pedidos.service.PedidoService;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class PedidoProcessadoConsumer {

    private final PedidoService pedidoService;

    /**
     * Recebe o resultado do processamento feito pela API de Estoque.
     *
     * A mensagem só é confirmada depois que o pedido foi atualizado.
     * Se houver exceção, o tratador de erros (retry + DLT) assume.
     */
    @KafkaListener(
            topics = "pedido-processado",
            groupId = "api-pedidos",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumir(PedidoProcessado evento, Acknowledgment ack) {

        // O consumer só recebe e repassa; a regra fica no service.
        pedidoService.processarResultado(evento);

        ack.acknowledge();
    }
}
