package br.com.sensato.ticket;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest(properties = "spring.cloud.config.enabled=false")
@AutoConfigureMockMvc
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = {"chamado-tecnico", "chamado-financeiro", "chamado-atualizado"})
class ChamadoApiTest {
    @Autowired MockMvc mvc;
    @Autowired JdbcTemplate jdbc;
    @Autowired JsonMapper mapper;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired EmbeddedKafkaBroker broker;

    @BeforeEach
    void limpar() {
        jdbc.update("DELETE FROM historico_chamados");
        jdbc.update("DELETE FROM chamados");
    }

    private static String corpo(String categoria) {
        return """
                {"nomeCliente":"Maria","email":"maria@exemplo.com","telefone":"11999990000",
                 "categoria":"%s","descricao":"Sem internet","id":99,"status":"FECHADO","dataAbertura":"2000-01-01T00:00:00"}
                """.formatted(categoria);
    }

    private long abrir(String categoria) throws Exception {
        String r = mvc.perform(post("/api/chamados").contentType(MediaType.APPLICATION_JSON).content(corpo(categoria)))
                .andExpect(status().isCreated()).andReturn().getResponse().getContentAsString();
        return mapper.readTree(r).get("id").asLong();
    }

    private ConsumerRecord<String, String> receber(String topico, String chave) {
        var props = KafkaTestUtils.consumerProps(broker, "teste-" + UUID.randomUUID(), true);
        props.put("auto.offset.reset", "earliest");
        try (Consumer<String, String> c = new DefaultKafkaConsumerFactory<>(props, new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            c.subscribe(List.of(topico));
            long fim = System.currentTimeMillis() + 10_000;
            while (System.currentTimeMillis() < fim) {
                for (ConsumerRecord<String, String> rec : c.poll(Duration.ofMillis(500))) {
                    if (chave.equals(rec.key())) {
                        return rec;
                    }
                }
            }
        }
        throw new AssertionError("Mensagem não recebida em " + topico);
    }

    private void esperarHistorico(long id, int qtd) throws Exception {
        long fim = System.currentTimeMillis() + 10_000;
        while (System.currentTimeMillis() < fim) {
            Integer n = jdbc.queryForObject("SELECT COUNT(*) FROM historico_chamados WHERE chamado_id = ?", Integer.class, id);
            if (n != null && n >= qtd) {
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("Histórico não atingiu " + qtd + " eventos");
    }

    private void atualizar(long id, String setor, String evento) throws Exception {
        kafka.send("chamado-atualizado", String.valueOf(id),
                "{\"id\":%d,\"setor\":\"%s\",\"evento\":\"%s\",\"dataHora\":\"2026-12-01T10:00:00\"}".formatted(id, setor, evento)).get();
    }

    private List<String> eventos(long id) {
        return jdbc.queryForList("SELECT evento FROM historico_chamados WHERE chamado_id = ? ORDER BY data_hora, id", String.class, id);
    }

    @Test
    void validacaoRetorna400() throws Exception {
        for (String json : List.of(
                "{}",
                "{\"nomeCliente\":\"A\",\"email\":\"invalido\",\"telefone\":\"1\",\"categoria\":\"TECNICO\",\"descricao\":\"d\"}",
                "{\"nomeCliente\":\"A\",\"email\":\"a@b.com\",\"telefone\":\"1\",\"categoria\":\"OUTRA\",\"descricao\":\"d\"}",
                "{\"nomeCliente\":\"A\",\"email\":\"a@b.com\",\"telefone\":\"1\",\"categoria\":\"TECNICO\",\"descricao\":\" \"}")) {
            mvc.perform(post("/api/chamados").contentType(MediaType.APPLICATION_JSON).content(json))
                    .andExpect(status().isBadRequest()).andExpect(jsonPath("$.mensagem").exists());
        }
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM chamados", Integer.class)).isZero();
    }

    @Test
    void postGravaEPublicaSoTresCamposNoTopicoCerto() throws Exception {
        String r = mvc.perform(post("/api/chamados").contentType(MediaType.APPLICATION_JSON).content(corpo("TECNICO")))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.status").value("ABERTO"))
                .andExpect(jsonPath("$.categoria").value("TECNICO"))
                .andReturn().getResponse().getContentAsString();
        JsonNode c = mapper.readTree(r);
        long id = c.get("id").asLong();
        assertThat(id).isNotEqualTo(99);
        assertThat(c.get("dataAbertura").asString()).doesNotStartWith("2000");

        ConsumerRecord<String, String> rec = receber("chamado-tecnico", String.valueOf(id));
        JsonNode msg = mapper.readTree(rec.value());
        assertThat(msg.propertyNames()).containsExactlyInAnyOrder("id", "nomeCliente", "descricao");
        assertThat(msg.get("id").asLong()).isEqualTo(id);
        assertThat(msg.get("nomeCliente").asString()).isEqualTo("Maria");
        assertThat(msg.get("descricao").asString()).isEqualTo("Sem internet");
        assertThat(rec.headers().toArray()).isEmpty();
        assertThat(eventos(id)).containsExactly("ABERTO", "ENCAMINHADO");
        assertThat(jdbc.queryForObject("SELECT descricao FROM historico_chamados WHERE evento = 'ENCAMINHADO'", String.class))
                .isEqualTo("fila chamado-tecnico");
    }

    @Test
    void financeiroVaiParaTopicoFinanceiro() throws Exception {
        long id = abrir("FINANCEIRO");
        ConsumerRecord<String, String> rec = receber("chamado-financeiro", String.valueOf(id));
        assertThat(mapper.readTree(rec.value()).get("id").asLong()).isEqualTo(id);
        assertThat(jdbc.queryForObject("SELECT descricao FROM historico_chamados WHERE evento = 'ENCAMINHADO'", String.class))
                .isEqualTo("fila chamado-financeiro");
    }

    @Test
    void postRetornaLocation() throws Exception {
        mvc.perform(post("/api/chamados").contentType(MediaType.APPLICATION_JSON).content(corpo("TECNICO")))
                .andExpect(status().isCreated()).andExpect(header().string("Location", org.hamcrest.Matchers.matchesPattern(".*/api/chamados/\\d+")));
    }

    @Test
    void buscaListaE404E400() throws Exception {
        long id = abrir("TECNICO");
        abrir("FINANCEIRO");
        mvc.perform(get("/api/chamados/" + id)).andExpect(status().isOk()).andExpect(jsonPath("$.nomeCliente").value("Maria"));
        mvc.perform(get("/api/chamados")).andExpect(status().isOk()).andExpect(jsonPath("$.length()").value(2));
        mvc.perform(get("/api/chamados/999999")).andExpect(status().isNotFound()).andExpect(jsonPath("$.mensagem").exists());
        mvc.perform(get("/api/chamados/abc")).andExpect(status().isBadRequest());
        mvc.perform(get("/api/chamados/0")).andExpect(status().isBadRequest());
        mvc.perform(get("/api/chamados/-1/historico")).andExpect(status().isBadRequest());
        mvc.perform(get("/api/chamados/999999/historico")).andExpect(status().isNotFound());
    }

    @Test
    void historicoEmOrdemCronologica() throws Exception {
        long id = abrir("TECNICO");
        mvc.perform(get("/api/chamados/" + id + "/historico")).andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(2))
                .andExpect(jsonPath("$[0].evento").value("ABERTO"))
                .andExpect(jsonPath("$[1].evento").value("ENCAMINHADO"))
                .andExpect(jsonPath("$[1].descricao").value("fila chamado-tecnico"))
                .andExpect(jsonPath("$[1].dataHora").exists());
    }

    @Test
    void atualizadoFechaOChamadoEApenasOPrimeiroGravaFechado() throws Exception {
        long id = abrir("TECNICO");
        atualizar(id, "TECNICO", "RECEBIDO");
        esperarHistorico(id, 3);
        atualizar(id, "TECNICO", "ATUALIZADO");
        esperarHistorico(id, 5);
        atualizar(id, "TECNICO", "ATUALIZADO");
        esperarHistorico(id, 6);

        assertThat(eventos(id)).containsExactly("ABERTO", "ENCAMINHADO", "RECEBIDO_TECNICO", "ATUALIZADO_TECNICO", "FECHADO", "ATUALIZADO_TECNICO");
        mvc.perform(get("/api/chamados/" + id)).andExpect(jsonPath("$.status").value("FECHADO"));
    }

    @Test
    void mensagensInvalidasOuDesconhecidasNaoTravamOConsumidor() throws Exception {
        kafka.send("chamado-atualizado", "x", "isto não é json").get();
        atualizar(424242, "TECNICO", "ATUALIZADO");
        long id = abrir("FINANCEIRO");
        atualizar(id, "FINANCEIRO", "RECEBIDO");
        esperarHistorico(id, 3);
        assertThat(eventos(id)).contains("RECEBIDO_FINANCEIRO");
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM historico_chamados WHERE chamado_id = 424242", Integer.class)).isZero();
    }
}
