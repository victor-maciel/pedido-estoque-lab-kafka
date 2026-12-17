package br.com.api_estoque.consumer;

import br.com.api_estoque.event.PedidoCriado;
import br.com.api_estoque.event.PedidoProcessado;
import br.com.api_estoque.producer.PedidoProcessadoProducer;
import br.com.api_estoque.service.EstoqueService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.support.Acknowledgment;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PedidoCriadoConsumerTest {

    @Mock
    private EstoqueService estoqueService;

    @Mock
    private PedidoProcessadoProducer producer;

    @Mock
    private Acknowledgment ack;

    @InjectMocks
    private PedidoCriadoConsumer consumer;

    private final PedidoCriado evento = new PedidoCriado(5L, "Victor", "Mouse", 2);
    private final PedidoProcessado resultado = new PedidoProcessado(5L, "APROVADO", null);

    @Test
    void deveProcessarPublicarEPorUltimoConfirmar() {

        when(estoqueService.processarPedido(evento)).thenReturn(resultado);

        consumer.consumir(evento, ack);

        // A ordem é o ponto central: confirmar antes de publicar perderia a resposta.
        InOrder ordem = inOrder(estoqueService, producer, ack);
        ordem.verify(estoqueService).processarPedido(evento);
        ordem.verify(producer).enviar(resultado);
        ordem.verify(ack).acknowledge();
    }

    @Test
    void naoDevePublicarNemConfirmarQuandoOProcessamentoFalha() {

        when(estoqueService.processarPedido(evento))
                .thenThrow(new IllegalStateException("banco indisponível"));

        assertThatThrownBy(() -> consumer.consumir(evento, ack))
                .isInstanceOf(IllegalStateException.class);

        verify(producer, never()).enviar(any());
        verify(ack, never()).acknowledge();
    }

    @Test
    void naoDeveConfirmarQuandoAPublicacaoDoResultadoFalha() {

        when(estoqueService.processarPedido(evento)).thenReturn(resultado);
        doThrow(new IllegalStateException("kafka indisponível"))
                .when(producer).enviar(resultado);

        assertThatThrownBy(() -> consumer.consumir(evento, ack))
                .isInstanceOf(IllegalStateException.class);

        // Sem ack, a mensagem volta; a idempotência evita a baixa dupla.
        verify(ack, never()).acknowledge();
    }
}
