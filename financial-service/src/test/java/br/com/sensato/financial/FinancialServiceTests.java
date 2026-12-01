package br.com.sensato.financial;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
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

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = {"chamado-financeiro", "chamado-atualizado"})
class FinancialServiceTests {
    private static final String PUT_OK = "{\"numeroFatura\":\"F-1\",\"valorFatura\":150.50,\"dataVencimento\":\"2026-12-10\"}";

    @Autowired MockMvc mvc;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired EmbeddedKafkaBroker broker;
    @Autowired JdbcTemplate jdbc;
    @Autowired JsonMapper json;

    Consumer<String, String> consumer;

    @BeforeEach
    void abrirConsumidor() {
        var props = KafkaTestUtils.consumerProps(broker, "teste-" + System.nanoTime(), true);
        props.put("auto.offset.reset", "earliest");
        consumer = new DefaultKafkaConsumerFactory<>(props, new StringDeserializer(), new StringDeserializer()).createConsumer();
        consumer.subscribe(List.of("chamado-atualizado"));
    }

    @AfterEach
    void fechar() {
        consumer.close();
    }

    private void enviar(long id) throws Exception {
        kafka.send("chamado-financeiro", String.valueOf(id),
                "{\"id\":" + id + ",\"nomeCliente\":\"Maria\",\"descricao\":\"Cobrança indevida\"}").get();
    }

    private void aguardarChamado(long id) throws Exception {
        for (int i = 0; i < 100; i++) {
            if (jdbc.queryForObject("SELECT COUNT(*) FROM chamados_financeiros WHERE id=?", Integer.class, id) > 0) {
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("chamado " + id + " não gravado");
    }

    /** Lê chamado-atualizado do início até aparecer o evento (id, evento) e devolve todos os lidos. */
    private List<JsonNode> lerAte(long id, String evento) throws Exception {
        List<JsonNode> lidos = new ArrayList<>();
        long fim = System.currentTimeMillis() + 15000;
        while (System.currentTimeMillis() < fim) {
            for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(300))) {
                JsonNode n = json.readTree(r.value());
                assertThat(r.key()).isEqualTo(n.get("id").asString());
                lidos.add(n);
                if (n.get("id").asLong() == id && evento.equals(n.get("evento").asString())) {
                    return lidos;
                }
            }
        }
        throw new AssertionError("evento " + evento + " do chamado " + id + " não publicado");
    }

    private JsonNode evento(long id, String evento) throws Exception {
        List<JsonNode> l = lerAte(id, evento);
        return l.get(l.size() - 1);
    }

    @Test
    void consumoGravaTresCamposEPublicaRecebido() throws Exception {
        enviar(101);
        JsonNode ev = evento(101, "RECEBIDO");
        assertThat(ev.get("setor").asString()).isEqualTo("FINANCEIRO");
        assertThat(java.time.OffsetDateTime.parse(ev.get("dataHora").asString())).isNotNull();
        mvc.perform(get("/api/chamados/financeiro/101")).andExpect(status().isOk())
                .andExpect(jsonPath("$.nomeCliente").value("Maria"))
                .andExpect(jsonPath("$.descricao").value("Cobrança indevida"))
                .andExpect(jsonPath("$.numeroFatura").doesNotExist())
                .andExpect(jsonPath("$.valorFatura").doesNotExist())
                .andExpect(jsonPath("$.dataVencimento").doesNotExist())
                .andExpect(jsonPath("$.dataPagamento").doesNotExist())
                .andExpect(jsonPath("$.formaPagamento").doesNotExist());
    }

    @Test
    void reentregaNaoDuplicaNemSobrescreve() throws Exception {
        enviar(102);
        aguardarChamado(102);
        mvc.perform(put("/api/chamados/financeiro/102").contentType(MediaType.APPLICATION_JSON).content(PUT_OK))
                .andExpect(status().isOk());
        kafka.send("chamado-financeiro", "102", "{\"id\":102,\"nomeCliente\":\"Outro\",\"descricao\":\"Outra\"}").get();
        enviar(103); // sentinela: ao ver o RECEBIDO de 103, a reentrega de 102 já foi processada
        List<JsonNode> lidos = lerAte(103, "RECEBIDO");
        long recebidos102 = lidos.stream()
                .filter(n -> n.get("id").asLong() == 102 && "RECEBIDO".equals(n.get("evento").asString())).count();
        assertThat(recebidos102).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM chamados_financeiros WHERE id=102", Integer.class)).isEqualTo(1);
        mvc.perform(get("/api/chamados/financeiro/102")).andExpect(status().isOk())
                .andExpect(jsonPath("$.nomeCliente").value("Maria"))
                .andExpect(jsonPath("$.descricao").value("Cobrança indevida"))
                .andExpect(jsonPath("$.numeroFatura").value("F-1"));
    }

    @Test
    void putValidoSemPagamentoEComPagamento() throws Exception {
        enviar(104);
        aguardarChamado(104);
        mvc.perform(put("/api/chamados/financeiro/104").contentType(MediaType.APPLICATION_JSON).content(PUT_OK))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.numeroFatura").value("F-1"))
                .andExpect(jsonPath("$.valorFatura").value(150.50))
                .andExpect(jsonPath("$.dataVencimento").value("2026-12-10"))
                .andExpect(jsonPath("$.dataPagamento").doesNotExist());
        evento(104, "ATUALIZADO");
        mvc.perform(put("/api/chamados/financeiro/104").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"numeroFatura\":\"F-1\",\"valorFatura\":150.50,\"dataVencimento\":\"2026-12-10\",\"dataPagamento\":\"2026-12-05\",\"formaPagamento\":\"PIX\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.dataPagamento").value("2026-12-05"))
                .andExpect(jsonPath("$.formaPagamento").value("PIX"))
                .andExpect(jsonPath("$.nomeCliente").value("Maria"));
        evento(104, "ATUALIZADO");
    }

    @Test
    void putInvalidoRetorna400() throws Exception {
        enviar(105);
        aguardarChamado(105);
        String[] corpos = {
                "{\"numeroFatura\":\"F-1\",\"valorFatura\":0,\"dataVencimento\":\"2026-12-10\"}",
                "{\"numeroFatura\":\"F-1\",\"valorFatura\":-3,\"dataVencimento\":\"2026-12-10\"}",
                "{\"numeroFatura\":\"F-1\",\"valorFatura\":10.123,\"dataVencimento\":\"2026-12-10\"}",
                "{\"numeroFatura\":\"\",\"valorFatura\":10,\"dataVencimento\":\"2026-12-10\"}",
                "{\"valorFatura\":10,\"dataVencimento\":\"2026-12-10\"}",
                "{\"numeroFatura\":\"F-1\",\"valorFatura\":10}",
                "{\"numeroFatura\":\"F-1\",\"valorFatura\":10,\"dataVencimento\":\"2026-12-10\",\"dataPagamento\":\"2026-12-05\"}",
                "{\"numeroFatura\":\"F-1\",\"valorFatura\":10,\"dataVencimento\":\"2026-12-10\",\"formaPagamento\":\"PIX\"}",
                "{\"numeroFatura\":\"F-1\",\"valorFatura\":10,\"dataVencimento\":\"2026-12-10\",\"dataPagamento\":\"2026-12-05\",\"formaPagamento\":\"DINHEIRO\"}",
                "{\"numeroFatura\":\"F-1\",\"valorFatura\":10,\"dataVencimento\":\"10/12/2026\"}",
                "{malformado"};
        for (String c : corpos) {
            mvc.perform(put("/api/chamados/financeiro/105").contentType(MediaType.APPLICATION_JSON).content(c))
                    .andExpect(status().isBadRequest()).andExpect(jsonPath("$.mensagem").exists());
        }
        mvc.perform(get("/api/chamados/financeiro/105")).andExpect(jsonPath("$.numeroFatura").doesNotExist());
    }

    @Test
    void inexistenteEIdInvalido() throws Exception {
        mvc.perform(get("/api/chamados/financeiro/99999")).andExpect(status().isNotFound())
                .andExpect(jsonPath("$.mensagem").exists());
        mvc.perform(put("/api/chamados/financeiro/99999").contentType(MediaType.APPLICATION_JSON).content(PUT_OK))
                .andExpect(status().isNotFound());
        mvc.perform(get("/api/chamados/financeiro/abc")).andExpect(status().isBadRequest());
        mvc.perform(get("/api/chamados/financeiro/0")).andExpect(status().isBadRequest());
    }

    @Test
    void mensagemInvalidaEDescartadaEListagem() throws Exception {
        kafka.send("chamado-financeiro", "x", "isso não é json").get();
        kafka.send("chamado-financeiro", "y", "{\"id\":106}").get();
        enviar(107);
        evento(107, "RECEBIDO");
        mvc.perform(get("/api/chamados/financeiro/106")).andExpect(status().isNotFound());
        var body = mvc.perform(get("/api/chamados/financeiro")).andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(json.readTree(body).isArray()).isTrue();
        assertThat(body).contains("\"id\":107");
    }
}
