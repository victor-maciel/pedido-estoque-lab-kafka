package br.com.api_estoque.config;

import br.com.api_estoque.event.PedidoCriado;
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
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.ContainerProperties;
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

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id}")
    private String groupId;

    @Bean
    public ConsumerFactory<String, PedidoCriado> consumerFactory() {

        Map<String, Object> properties = new HashMap<>();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        JsonDeserializer<PedidoCriado> json =
                new JsonDeserializer<>(PedidoCriado.class);
        json.addTrustedPackages("br.com.api_estoque.event");

        // ErrorHandlingDeserializer "embrulha" o JSON: se a conversão falhar,
        // o erro vai para o tratador em vez de travar o consumer.
        return new DefaultKafkaConsumerFactory<>(
                properties,
                new StringDeserializer(),
                new ErrorHandlingDeserializer<>(json));
    }

    /**
     * Define o que fazer quando o consumo de uma mensagem falha.
     */
    @Bean
    public DefaultErrorHandler errorHandler(
            KafkaTemplate<Object, Object> jsonTemplate,
            ProducerFactory<String, byte[]> producerFactory) {

        // Mensagem que não virou objeto continua em bytes:
        // precisa ser gravada como chegou, sem passar pelo JSON.
        KafkaTemplate<String, byte[]> bytesTemplate = new KafkaTemplate<>(
                producerFactory,
                Map.of(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                        ByteArraySerializer.class));

        // A ordem importa: primeiro o caso específico (bytes).
        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, bytesTemplate);
        templates.put(Object.class, jsonTemplate);

        // Para onde vai a mensagem que não teve jeito.
        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(
                        templates,
                        (record, ex) -> new TopicPartition(
                                record.topic() + ".DLT", record.partition()));

        // 2 segundos entre tentativas, 3 repetições (4 tentativas no total).
        DefaultErrorHandler handler =
                new DefaultErrorHandler(recoverer, new FixedBackOff(2000L, 3));

        // Apenas para enxergarmos cada tentativa no log.
        handler.setRetryListeners((record, ex, attempt) ->
                log.warn("Tentativa {} falhou: {}-{}@{}",
                        attempt, record.topic(),
                        record.partition(), record.offset()));

        // Com confirmação manual (MANUAL_IMMEDIATE), o offset de uma mensagem
        // enviada para a DLT precisa ser confirmado pelo próprio tratador.
        // Sem isso, ela voltaria a ser entregue depois de um reinício.
        handler.setCommitRecovered(true);

        return handler;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, PedidoCriado>
    kafkaListenerContainerFactory(DefaultErrorHandler errorHandler) {

        ConcurrentKafkaListenerContainerFactory<String, PedidoCriado> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(consumerFactory());
        factory.setCommonErrorHandler(errorHandler); // liga o tratador

        // Confirmação manual: o offset só avança quando o listener chamar
        // ack.acknowledge(), isto é, depois que a resposta foi publicada.
        factory.getContainerProperties()
                .setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);

        return factory;
    }
}