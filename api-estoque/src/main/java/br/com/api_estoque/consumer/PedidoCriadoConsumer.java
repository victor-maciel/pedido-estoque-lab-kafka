package br.com.api_estoque.consumer;

import br.com.api_estoque.event.PedidoCriado;
import br.com.api_estoque.event.PedidoProcessado;
import br.com.api_estoque.producer.PedidoProcessadoProducer;
import br.com.api_estoque.service.EstoqueService;
import lombok.RequiredArgsConstructor;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class PedidoCriadoConsumer {

    private final EstoqueService estoqueService;
    private final PedidoProcessadoProducer pedidoProcessadoProducer;

    /**
     * Recebe eventos de criação de pedidos e solicita a baixa do estoque.
     */
    @KafkaListener(
            topics = "pedido-criado",
            groupId = "api-estoque",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumir(PedidoCriado evento) {

    // 1. Processa; a transação do banco termina quando o método retorna.
    PedidoProcessado resultado = estoqueService.processarPedido(evento);

    // 2. Só então avisa a API de Pedidos.
    pedidoProcessadoProducer.enviar(resultado);
    }
}

