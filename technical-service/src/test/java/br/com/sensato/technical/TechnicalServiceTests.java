package br.com.sensato.technical;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;
import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = "chamado-tecnico")
class TechnicalServiceTests {
 @Autowired MockMvc mvc;
 @Autowired JdbcTemplate jdbc;
 @Autowired KafkaTemplate<String,String> kafka;
 @Autowired EmbeddedKafkaBroker broker;
 @Autowired JsonMapper json;
 static final String PUT_OK = "{\"tipoConexao\":\"FIBRA\",\"velocidadeContratada\":500,\"velocidadeInformada\":120,\"possuiSinal\":true,\"enderecoInstalacao\":\"Rua A, 10\",\"necessitaVisita\":true}";
 KafkaConsumer<String,String> out;

 @BeforeEach void setup() {
  jdbc.update("DELETE FROM chamados_tecnicos");
  Map<String,Object> p = new HashMap<>(Map.of("bootstrap.servers", broker.getBrokersAsString(), "group.id", "test-" + UUID.randomUUID(), "auto.offset.reset", "earliest"));
  out = new KafkaConsumer<>(p, new StringDeserializer(), new StringDeserializer());
  out.subscribe(List.of("chamado-atualizado"));
 }
 @AfterEach void close() { out.close(); }

 List<JsonNode> eventos(long id, int esperados) {
  List<JsonNode> r = new ArrayList<>();
  long fim = System.currentTimeMillis() + 15000;
  while (r.size() < esperados && System.currentTimeMillis() < fim) {
   for (ConsumerRecord<String,String> rec : out.poll(Duration.ofMillis(300))) {
    JsonNode n = json.readTree(rec.value());
    if (n.get("id").asLong() == id) { assertThat(rec.key()).isEqualTo(String.valueOf(id)); r.add(n); }
   }
  }
  return r;
 }
 void aguardarLinhas(long id) throws Exception {
  for (int i = 0; i < 100; i++) { if (jdbc.queryForObject("SELECT COUNT(*) FROM chamados_tecnicos WHERE id=?", Integer.class, id) > 0) return; Thread.sleep(150); }
  Assertions.fail("chamado não gravado");
 }
 void enviar(long id) throws Exception {
  kafka.send("chamado-tecnico", String.valueOf(id), "{\"id\":" + id + ",\"nomeCliente\":\"Ana\",\"descricao\":\"Sem internet\"}").get();
 }

 @Test void consumoGravaTresCamposEPublicaRecebido() throws Exception {
  enviar(1); aguardarLinhas(1);
  mvc.perform(get("/api/chamados/tecnico/1")).andExpect(status().isOk())
   .andExpect(jsonPath("$.nomeCliente").value("Ana")).andExpect(jsonPath("$.descricao").value("Sem internet"))
   .andExpect(jsonPath("$.tipoConexao").doesNotExist()).andExpect(jsonPath("$.velocidadeContratada").doesNotExist())
   .andExpect(jsonPath("$.necessitaVisita").doesNotExist());
  List<JsonNode> ev = eventos(1, 1);
  assertThat(ev).hasSize(1);
  assertThat(ev.get(0).get("setor").asString()).isEqualTo("TECNICO");
  assertThat(ev.get(0).get("evento").asString()).isEqualTo("RECEBIDO");
  assertThat(ev.get(0).get("dataHora").asString()).isNotBlank();
 }

 @Test void reentregaNaoDuplicaNemSobrescreve() throws Exception {
  enviar(2); aguardarLinhas(2);
  mvc.perform(put("/api/chamados/tecnico/2").contentType(MediaType.APPLICATION_JSON).content(PUT_OK)).andExpect(status().isOk());
  kafka.send("chamado-tecnico", "2", "{\"id\":2,\"nomeCliente\":\"Outro\",\"descricao\":\"Outra\"}").get();
  enviar(3); aguardarLinhas(3);
  assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM chamados_tecnicos WHERE id=2", Integer.class)).isEqualTo(1);
  mvc.perform(get("/api/chamados/tecnico/2")).andExpect(jsonPath("$.nomeCliente").value("Ana")).andExpect(jsonPath("$.tipoConexao").value("FIBRA"));
  List<JsonNode> ev = eventos(2, 3);
  assertThat(ev).extracting(n -> n.get("evento").asString()).containsExactly("RECEBIDO", "ATUALIZADO");
 }

 @Test void jsonInvalidoEDescartadoSemTravar() throws Exception {
  kafka.send("chamado-tecnico", "x", "nao-e-json").get();
  kafka.send("chamado-tecnico", "x", "{\"id\":null}").get();
  enviar(4); aguardarLinhas(4);
  assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM chamados_tecnicos", Integer.class)).isEqualTo(1);
 }

 @Test void putValidoRetorna200EPublicaAtualizado() throws Exception {
  enviar(5); aguardarLinhas(5);
  mvc.perform(put("/api/chamados/tecnico/5").contentType(MediaType.APPLICATION_JSON).content(PUT_OK))
   .andExpect(status().isOk()).andExpect(jsonPath("$.id").value(5)).andExpect(jsonPath("$.nomeCliente").value("Ana"))
   .andExpect(jsonPath("$.tipoConexao").value("FIBRA")).andExpect(jsonPath("$.velocidadeInformada").value(120))
   .andExpect(jsonPath("$.possuiSinal").value(true)).andExpect(jsonPath("$.necessitaVisita").value(true));
  assertThat(eventos(5, 2)).extracting(n -> n.get("evento").asString()).containsExactly("RECEBIDO", "ATUALIZADO");
 }

 @Test void putInvalidoRetorna400() throws Exception {
  enviar(6); aguardarLinhas(6);
  for (String body : List.of("{}", PUT_OK.replace("FIBRA", "SATELITE"), PUT_OK.replace("500", "-1"), PUT_OK.replace("Rua A, 10", " "), "{malformado", PUT_OK.replace("\"possuiSinal\":true,", "")))
   mvc.perform(put("/api/chamados/tecnico/6").contentType(MediaType.APPLICATION_JSON).content(body))
    .andExpect(status().isBadRequest()).andExpect(jsonPath("$.mensagem").exists());
  mvc.perform(get("/api/chamados/tecnico/6")).andExpect(jsonPath("$.tipoConexao").doesNotExist());
 }

 @Test void inexistenteRetorna404eIdInvalido400() throws Exception {
  mvc.perform(put("/api/chamados/tecnico/999").contentType(MediaType.APPLICATION_JSON).content(PUT_OK)).andExpect(status().isNotFound()).andExpect(jsonPath("$.mensagem").exists());
  mvc.perform(get("/api/chamados/tecnico/999")).andExpect(status().isNotFound());
  mvc.perform(get("/api/chamados/tecnico/abc")).andExpect(status().isBadRequest());
 }

 @Test void listagem() throws Exception {
  enviar(7); enviar(8); aguardarLinhas(7); aguardarLinhas(8);
  mvc.perform(get("/api/chamados/tecnico")).andExpect(status().isOk()).andExpect(jsonPath("$.length()").value(2)).andExpect(jsonPath("$[0].id").value(7));
 }
}
