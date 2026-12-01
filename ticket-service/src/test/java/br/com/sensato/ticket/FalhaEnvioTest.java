package br.com.sensato.ticket;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest(properties = {"spring.cloud.config.enabled=false", "spring.datasource.url=jdbc:h2:mem:falhadb"})
@AutoConfigureMockMvc
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = {"chamado-tecnico", "chamado-financeiro", "chamado-atualizado"})
class FalhaEnvioTest {
    @Autowired MockMvc mvc;
    @Autowired JdbcTemplate jdbc;
    @MockitoBean KafkaTemplate<String, String> kafka;

    @Test
    void falhaNoEnvioRetorna503ESemGravacao() throws Exception {
        when(kafka.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("kafka fora")));

        mvc.perform(post("/api/chamados").contentType(MediaType.APPLICATION_JSON).content(
                        "{\"nomeCliente\":\"A\",\"email\":\"a@b.com\",\"telefone\":\"1\",\"categoria\":\"TECNICO\",\"descricao\":\"d\"}"))
                .andExpect(status().isServiceUnavailable()).andExpect(jsonPath("$.mensagem").exists());

        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM chamados", Integer.class)).isZero();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM historico_chamados", Integer.class)).isZero();
    }
}
