package br.com.sensato.financial.kafka;

import br.com.sensato.financial.config.KafkaTopicsConfig;
import br.com.sensato.financial.dto.ChamadoMensagem;
import br.com.sensato.financial.service.ChamadoFinanceiroService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
public class ChamadoFinanceiroConsumer {
    private static final Logger log = LoggerFactory.getLogger(ChamadoFinanceiroConsumer.class);
    private final ChamadoFinanceiroService service;
    private final JsonMapper json;

    public ChamadoFinanceiroConsumer(ChamadoFinanceiroService service, JsonMapper json) {
        this.service = service;
        this.json = json;
    }

    @KafkaListener(topics = KafkaTopicsConfig.TOPICO_ENTRADA)
    public void consumir(String payload) {
        ChamadoMensagem msg;
        try {
            msg = json.readValue(payload, ChamadoMensagem.class);
        } catch (RuntimeException e) {
            log.warn("Mensagem inválida descartada em {}: {}", KafkaTopicsConfig.TOPICO_ENTRADA, payload);
            return;
        }
        if (msg == null || msg.id() == null || msg.id() <= 0 || blank(msg.nomeCliente()) || blank(msg.descricao())
                || msg.nomeCliente().length() > 150 || msg.descricao().length() > 2000) {
            log.warn("Mensagem incompleta descartada em {}: {}", KafkaTopicsConfig.TOPICO_ENTRADA, payload);
            return;
        }
        try {
            service.receber(msg);
        } catch (RuntimeException e) {
            log.error("Falha ao processar chamado {}; mensagem descartada", msg.id(), e);
        }
    }

    private static boolean blank(String s) {
        return s == null || s.isBlank();
    }
}
