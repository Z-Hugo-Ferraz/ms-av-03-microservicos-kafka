package br.com.sensato.configserver;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.web.client.RestClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;

@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT)
class ConfigServerApplicationTests {

    @LocalServerPort
    int porta;

    RestClient rest() {
        return RestClient.create("http://localhost:" + porta);
    }

    @ParameterizedTest
    @CsvSource({
        "ticket-service,8081,ticketdb",
        "technical-service,8082,technicaldb",
        "financial-service,8083,financialdb"
    })
    @SuppressWarnings("unchecked")
    void servePropriedadesDoServico(String app, String porta, String db) {
        Map<String, Object> corpo = rest().get().uri("/" + app + "/default").retrieve().body(Map.class);
        Map<String, Object> props = ((java.util.List<Map<String, Object>>) corpo.get("propertySources"))
                .get(0).get("source") instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();

        assertThat(String.valueOf(props.get("server.port"))).isEqualTo(porta);
        assertThat(props.get("spring.kafka.bootstrap-servers"))
                .isEqualTo("${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}");
        assertThat(props.get("spring.kafka.consumer.group-id")).isEqualTo(app);
        assertThat(String.valueOf(props.get("spring.kafka.producer.properties.max.block.ms")))
                .isEqualTo("5000");
        assertThat(props.get("spring.datasource.url"))
                .isEqualTo("${DB_URL:jdbc:h2:file:./data/" + db + "}");
    }

    @Test
    void healthEstaUp() {
        Map<?, ?> corpo = rest().get().uri("/actuator/health").retrieve().body(Map.class);
        assertThat(corpo.get("status")).isEqualTo("UP");
    }
}
