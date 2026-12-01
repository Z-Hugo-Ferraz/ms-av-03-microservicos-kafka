package br.com.sensato.financial.kafka;

import br.com.sensato.financial.config.KafkaTopicsConfig;
import br.com.sensato.financial.dto.ChamadoAtualizadoEvento;
import java.time.OffsetDateTime;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
public class ChamadoAtualizadoProducer {
    private static final Logger log = LoggerFactory.getLogger(ChamadoAtualizadoProducer.class);
    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper json;

    public ChamadoAtualizadoProducer(KafkaTemplate<String, String> kafka, JsonMapper json) {
        this.kafka = kafka;
        this.json = json;
    }

    public void publicar(Long id, String evento) {
        var corpo = new ChamadoAtualizadoEvento(id, "FINANCEIRO", evento, OffsetDateTime.now().toString());
        kafka.send(KafkaTopicsConfig.TOPICO_ATUALIZADO, String.valueOf(id), json.writeValueAsString(corpo))
                .whenComplete((r, e) -> {
                    if (e != null) {
                        log.error("Falha ao publicar evento {} do chamado {}", evento, id, e);
                    }
                });
    }
}
