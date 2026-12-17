package br.com.api_estoque.producer;

import br.com.api_estoque.event.PedidoProcessado;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PedidoProcessadoProducerTest {

    @Mock
    private KafkaTemplate<String, PedidoProcessado> kafkaTemplate;

    @InjectMocks
    private PedidoProcessadoProducer producer;

    private final PedidoProcessado evento =
            new PedidoProcessado(5L, "REJEITADO", "Estoque insuficiente");

    @Test
    void devePublicarNoTopicoPedidoProcessadoUsandoOIdComoChave() {

        when(kafkaTemplate.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));

        producer.enviar(evento);

        verify(kafkaTemplate).send("pedido-processado", "5", evento);
    }

    @Test
    void deveLancarExcecaoQuandoOEnvioFalhaParaQueAMensagemNaoSejaConfirmada() {

        when(kafkaTemplate.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.failedFuture(
                        new RuntimeException("broker indisponível")));

        // O join() propaga a falha; sem exceção, o consumer confirmaria a
        // mensagem de origem e a resposta seria perdida.
        assertThatThrownBy(() -> producer.enviar(evento))
                .isInstanceOf(CompletionException.class);
    }
}
