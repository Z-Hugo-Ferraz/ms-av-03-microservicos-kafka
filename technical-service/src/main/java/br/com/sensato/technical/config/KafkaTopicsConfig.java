package br.com.sensato.technical.config;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
@Configuration
public class KafkaTopicsConfig {
 public static final String CHAMADO_TECNICO = "chamado-tecnico";
 public static final String CHAMADO_ATUALIZADO = "chamado-atualizado";
 @Bean NewTopic chamadoAtualizadoTopic() { return TopicBuilder.name(CHAMADO_ATUALIZADO).partitions(1).replicas(1).build(); }
}
