package br.com.sensato.ticket.kafka;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
public class ChamadoProducer {
    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper mapper;

    public ChamadoProducer(KafkaTemplate<String, String> kafka, JsonMapper mapper) {
        this.kafka = kafka;
        this.mapper = mapper;
    }

    public void enviar(String topico, long id, String nomeCliente, String descricao) throws Exception {
        Map<String, Object> corpo = new LinkedHashMap<>();
        corpo.put("id", id);
        corpo.put("nomeCliente", nomeCliente);
        corpo.put("descricao", descricao);
        kafka.send(topico, String.valueOf(id), mapper.writeValueAsString(corpo)).get(5, TimeUnit.SECONDS);
    }
}
