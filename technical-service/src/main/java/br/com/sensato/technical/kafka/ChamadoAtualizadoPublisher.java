package br.com.sensato.technical.kafka;
import br.com.sensato.technical.config.KafkaTopicsConfig;
import br.com.sensato.technical.dto.ChamadoAtualizado;
import java.time.OffsetDateTime;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;
@Component
public class ChamadoAtualizadoPublisher {
 private static final Logger log = LoggerFactory.getLogger(ChamadoAtualizadoPublisher.class);
 private final KafkaTemplate<String,String> kafka;
 private final JsonMapper mapper;
 public ChamadoAtualizadoPublisher(KafkaTemplate<String,String> kafka, JsonMapper mapper) { this.kafka=kafka; this.mapper=mapper; }
 public void publicar(long id, String evento) {
  String json = mapper.writeValueAsString(new ChamadoAtualizado(id, "TECNICO", evento, OffsetDateTime.now().toString()));
  kafka.send(KafkaTopicsConfig.CHAMADO_ATUALIZADO, String.valueOf(id), json).whenComplete((r, ex) -> {
   if (ex != null) log.error("Falha ao publicar {} do chamado {}", evento, id, ex);
   else log.info("Evento {} do chamado {} publicado", evento, id);
  });
 }
}
