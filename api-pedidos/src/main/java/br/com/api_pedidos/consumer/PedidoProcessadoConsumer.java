package br.com.api_pedidos.consumer;

import br.com.api_pedidos.event.PedidoProcessado;
import br.com.api_pedidos.service.PedidoService;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class PedidoProcessadoConsumer {

    private final PedidoService pedidoService;

    /**
     * Recebe o resultado do processamento feito pela API de Estoque.
     */
    @KafkaListener(
            topics = "pedido-processado",                    // tópico de resposta
            groupId = "api-pedidos",                         // grupo deste serviço
            containerFactory = "kafkaListenerContainerFactory" // converte o JSON
    )
    public void consumir(PedidoProcessado evento) {

        // O consumer só recebe e repassa; a regra fica no service.
        pedidoService.processarResultado(evento);
    }
}