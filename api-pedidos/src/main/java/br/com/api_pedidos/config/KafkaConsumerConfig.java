package br.com.api_pedidos.config;

import br.com.api_pedidos.event.PedidoProcessado;
import br.com.api_pedidos.exception.BusinessException;
import br.com.api_pedidos.exception.ResourceNotFoundException;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

@Slf4j
@Configuration
public class KafkaConsumerConfig {

    /*
     * Configuração responsável por definir como a API de Pedidos
     * se conecta ao Kafka, como as mensagens recebidas são convertidas
     * para PedidoProcessado e o que fazer quando o consumo falha.
     */

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id}")
    private String groupId;

    @Bean
    public ConsumerFactory<String, PedidoProcessado> consumerFactory() {

        Map<String, Object> properties = new HashMap<>();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // Define a classe que representa o JSON recebido.
        // O segundo parâmetro desativa o uso de type headers.
        JsonDeserializer<PedidoProcessado> json =
                new JsonDeserializer<>(PedidoProcessado.class, false);
        json.addTrustedPackages("br.com.api_pedidos.event");

        // Se o JSON for inválido, o erro vai para o tratador (DLT)
        // em vez de travar o consumer repetindo a mesma mensagem.
        return new DefaultKafkaConsumerFactory<>(
                properties,
                new StringDeserializer(),
                new ErrorHandlingDeserializer<>(json));
    }

    /**
     * Define o que fazer quando o consumo de uma mensagem falha:
     * repete algumas vezes e, se não der, envia para "pedido-processado.DLT".
     */
    @Bean
    public DefaultErrorHandler errorHandler(
            KafkaTemplate<Object, Object> jsonTemplate,
            ProducerFactory<String, byte[]> producerFactory) {

        // Mensagem que não virou objeto continua em bytes e é gravada como chegou.
        KafkaTemplate<String, byte[]> bytesTemplate = new KafkaTemplate<>(
                producerFactory,
                Map.of(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                        ByteArraySerializer.class));

        // A ordem importa: primeiro o caso específico (bytes).
        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, bytesTemplate);
        templates.put(Object.class, jsonTemplate);

        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(
                        templates,
                        (record, ex) -> new TopicPartition(
                                record.topic() + ".DLT", record.partition()));

        // 2 segundos entre tentativas, 3 repetições (4 tentativas no total).
        DefaultErrorHandler handler =
                new DefaultErrorHandler(recoverer, new FixedBackOff(2000L, 3));

        // Falhas que repetir não resolve vão direto para a DLT:
        // pedido inexistente, status fora do esperado ou texto que não é um status.
        handler.addNotRetryableExceptions(
                ResourceNotFoundException.class,
                BusinessException.class,
                IllegalArgumentException.class);

        handler.setRetryListeners((record, ex, attempt) ->
                log.warn("Tentativa {} falhou: {}-{}@{}",
                        attempt, record.topic(),
                        record.partition(), record.offset()));

        // Com confirmação manual, o offset da mensagem enviada para a DLT
        // precisa ser confirmado pelo próprio tratador.
        handler.setCommitRecovered(true);

        return handler;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, PedidoProcessado>
    kafkaListenerContainerFactory(DefaultErrorHandler errorHandler) {

        ConcurrentKafkaListenerContainerFactory<String, PedidoProcessado> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(consumerFactory());
        factory.setCommonErrorHandler(errorHandler);

        // O offset só avança quando o listener chamar ack.acknowledge().
        factory.getContainerProperties()
                .setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);

        return factory;
    }
}
