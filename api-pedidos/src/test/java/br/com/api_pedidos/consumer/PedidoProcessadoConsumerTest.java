package br.com.api_pedidos.consumer;

import br.com.api_pedidos.event.PedidoProcessado;
import br.com.api_pedidos.exception.ResourceNotFoundException;
import br.com.api_pedidos.service.PedidoService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.support.Acknowledgment;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class PedidoProcessadoConsumerTest {

    @Mock
    private PedidoService pedidoService;

    @Mock
    private Acknowledgment ack;

    @InjectMocks
    private PedidoProcessadoConsumer consumer;

    private final PedidoProcessado evento = new PedidoProcessado(5L, "APROVADO", null);

    @Test
    void deveAtualizarOPedidoEDepoisConfirmarAMensagem() {

        consumer.consumir(evento, ack);

        InOrder ordem = inOrder(pedidoService, ack);
        ordem.verify(pedidoService).processarResultado(evento);
        ordem.verify(ack).acknowledge();
    }

    @Test
    void naoDeveConfirmarAMensagemQuandoOServiceFalha() {

        doThrow(new ResourceNotFoundException("Pedido não encontrado: 5"))
                .when(pedidoService).processarResultado(evento);

        assertThatThrownBy(() -> consumer.consumir(evento, ack))
                .isInstanceOf(ResourceNotFoundException.class);

        // Sem acknowledge, o tratador de erros decide: retry ou DLT.
        verify(ack, never()).acknowledge();
    }
}
