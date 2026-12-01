package br.com.sensato.technical.kafka;
import br.com.sensato.technical.config.KafkaTopicsConfig;
import br.com.sensato.technical.dto.ChamadoRecebido;
import br.com.sensato.technical.service.ChamadoTecnicoService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;
@Component
public class ChamadoTecnicoListener {
 private static final Logger log = LoggerFactory.getLogger(ChamadoTecnicoListener.class);
 private final ChamadoTecnicoService service;
 private final JsonMapper mapper;
 public ChamadoTecnicoListener(ChamadoTecnicoService service, JsonMapper mapper) { this.service=service; this.mapper=mapper; }
 @KafkaListener(topics = KafkaTopicsConfig.CHAMADO_TECNICO)
 public void consumir(String mensagem) {
  ChamadoRecebido c;
  try { c = mapper.readValue(mensagem, ChamadoRecebido.class); }
  catch (Exception e) { log.warn("Mensagem inválida descartada: {}", mensagem); return; }
  if (c == null || c.id() == null || c.nomeCliente() == null || c.nomeCliente().isBlank() || c.nomeCliente().length() > 150
    || c.descricao() == null || c.descricao().isBlank() || c.descricao().length() > 2000) {
   log.warn("Mensagem incompleta descartada: {}", mensagem); return;
  }
  service.registrar(c);
 }
}
