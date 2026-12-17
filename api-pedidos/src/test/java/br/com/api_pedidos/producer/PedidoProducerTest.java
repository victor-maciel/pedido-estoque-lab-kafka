package br.com.api_pedidos.producer;

import br.com.api_pedidos.event.PedidoCriado;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Teste unitário: não usa Kafka nem banco, apenas verifica o que o
 * producer entrega ao KafkaTemplate.
 */
@ExtendWith(MockitoExtension.class)
class PedidoProducerTest {

    @Mock
    private KafkaTemplate<String, PedidoCriado> kafkaTemplate;

    @InjectMocks
    private PedidoProducer pedidoProducer;

    private final PedidoCriado evento = new PedidoCriado(7L, "Victor", "Notebook", 2);

    @Test
    void devePublicarNoTopicoPedidoCriadoUsandoOIdComoChave() {

        ProducerRecord<String, PedidoCriado> registro =
                new ProducerRecord<>("pedido-criado", "7", evento);
        RecordMetadata metadados =
                new RecordMetadata(new TopicPartition("pedido-criado", 0), 0, 0, 0L, 0, 0);

        when(kafkaTemplate.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.completedFuture(
                        new SendResult<>(registro, metadados)));

        pedidoProducer.enviar(evento);

        // A chave é o id do pedido: eventos do mesmo pedido ficam na mesma partição.
        verify(kafkaTemplate).send("pedido-criado", "7", evento);
    }

    @Test
    void naoDeveLancarExcecaoQuandoOEnvioFalha() {

        when(kafkaTemplate.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.failedFuture(
                        new RuntimeException("broker indisponível")));

        // A falha é apenas registrada no log; a criação do pedido não é desfeita.
        assertThatCode(() -> pedidoProducer.enviar(evento)).doesNotThrowAnyException();
    }
}
