package br.com.sensato.financial.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicsConfig {
    public static final String TOPICO_ENTRADA = "chamado-financeiro";
    public static final String TOPICO_ATUALIZADO = "chamado-atualizado";

    @Bean
    NewTopic chamadoAtualizado() {
        return TopicBuilder.name(TOPICO_ATUALIZADO).partitions(1).replicas(1).build();
    }
}
