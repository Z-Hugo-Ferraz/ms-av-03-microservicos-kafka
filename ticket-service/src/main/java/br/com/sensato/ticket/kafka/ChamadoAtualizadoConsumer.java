package br.com.sensato.ticket.kafka;

import br.com.sensato.ticket.service.ChamadoService;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@Component
public class ChamadoAtualizadoConsumer {
    private static final Logger log = LoggerFactory.getLogger(ChamadoAtualizadoConsumer.class);
    private final ChamadoService service;
    private final JsonMapper mapper;

    public ChamadoAtualizadoConsumer(ChamadoService service, JsonMapper mapper) {
        this.service = service;
        this.mapper = mapper;
    }

    @KafkaListener(topics = "chamado-atualizado")
    public void consumir(String mensagem) {
        try {
            JsonNode n = mapper.readTree(mensagem);
            String setor = n.path("setor").asString("");
            String evento = n.path("evento").asString("");
            if (!n.path("id").canConvertToLong() || !Set.of("TECNICO", "FINANCEIRO").contains(setor)
                    || !Set.of("RECEBIDO", "ATUALIZADO").contains(evento)) {
                log.warn("Mensagem de chamado-atualizado inválida descartada: {}", mensagem);
                return;
            }
            service.registrarRetorno(n.get("id").asLong(), setor, evento);
        } catch (Exception e) {
            log.warn("Mensagem de chamado-atualizado descartada ({}): {}", e.getMessage(), mensagem);
        }
    }
}
