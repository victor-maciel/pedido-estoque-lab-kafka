package br.com.api_estoque.consumer;

import br.com.api_estoque.event.PedidoCriado;
import br.com.api_estoque.service.EstoqueService;
import lombok.RequiredArgsConstructor;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class PedidoCriadoConsumer {

    private final EstoqueService estoqueService;

    /**
     * Recebe eventos de criação de pedidos e solicita a baixa do estoque.
     */
    @KafkaListener(
            topics = "pedido-criado",
            groupId = "api-estoque",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumir(PedidoCriado evento) {

        estoqueService.processarPedido(evento);
    }
}

