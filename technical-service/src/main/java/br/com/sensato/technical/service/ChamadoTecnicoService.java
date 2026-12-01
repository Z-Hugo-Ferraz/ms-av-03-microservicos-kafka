package br.com.sensato.technical.service;
import br.com.sensato.technical.dto.*;
import br.com.sensato.technical.exception.ApiException;
import br.com.sensato.technical.kafka.ChamadoAtualizadoPublisher;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Service;
@Service
public class ChamadoTecnicoService {
 private static final Logger log = LoggerFactory.getLogger(ChamadoTecnicoService.class);
 private static final String COLUNAS = "id, nome_cliente, descricao, tipo_conexao, velocidade_contratada, velocidade_informada, possui_sinal, endereco_instalacao, necessita_visita";
 private final JdbcTemplate jdbc;
 private final ChamadoAtualizadoPublisher publisher;
 private final RowMapper<ChamadoTecnicoResposta> mapper = (rs, n) -> {
  String tipo = rs.getString("tipo_conexao");
  Integer vc = (Integer) rs.getObject("velocidade_contratada");
  Integer vi = (Integer) rs.getObject("velocidade_informada");
  Boolean sinal = (Boolean) rs.getObject("possui_sinal");
  Boolean visita = (Boolean) rs.getObject("necessita_visita");
  return new ChamadoTecnicoResposta(rs.getLong("id"), rs.getString("nome_cliente"), rs.getString("descricao"),
   tipo == null ? null : TipoConexao.valueOf(tipo), vc, vi, sinal, rs.getString("endereco_instalacao"), visita);
 };
 public ChamadoTecnicoService(JdbcTemplate jdbc, ChamadoAtualizadoPublisher publisher) { this.jdbc=jdbc; this.publisher=publisher; }

 public void registrar(ChamadoRecebido c) {
  try {
   int n = jdbc.update("INSERT INTO chamados_tecnicos (id, nome_cliente, descricao) SELECT ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM chamados_tecnicos WHERE id = ?)",
    c.id(), c.nomeCliente(), c.descricao(), c.id());
   if (n == 0) { log.info("Chamado {} já registrado; mensagem ignorada", c.id()); return; }
  } catch (DuplicateKeyException e) { log.info("Chamado {} já registrado; mensagem ignorada", c.id()); return; }
  log.info("Chamado técnico {} recebido", c.id());
  publisher.publicar(c.id(), "RECEBIDO");
 }

 public ChamadoTecnicoResposta buscar(long id) {
  List<ChamadoTecnicoResposta> r = jdbc.query("SELECT " + COLUNAS + " FROM chamados_tecnicos WHERE id = ?", mapper, id);
  if (r.isEmpty()) throw new ApiException(HttpStatus.NOT_FOUND, "Chamado técnico não encontrado");
  return r.get(0);
 }

 public List<ChamadoTecnicoResposta> listar() { return jdbc.query("SELECT " + COLUNAS + " FROM chamados_tecnicos ORDER BY id", mapper); }

 public ChamadoTecnicoResposta atualizar(long id, ChamadoTecnicoRequest r) {
  int n = jdbc.update("UPDATE chamados_tecnicos SET tipo_conexao=?, velocidade_contratada=?, velocidade_informada=?, possui_sinal=?, endereco_instalacao=?, necessita_visita=? WHERE id=?",
   r.tipoConexao().name(), r.velocidadeContratada(), r.velocidadeInformada(), r.possuiSinal(), r.enderecoInstalacao(), r.necessitaVisita(), id);
  if (n == 0) throw new ApiException(HttpStatus.NOT_FOUND, "Chamado técnico não encontrado");
  log.info("Chamado técnico {} encaminhado à equipe técnica ({}, contratada {} Mbps, informada {} Mbps)", id, r.tipoConexao(), r.velocidadeContratada(), r.velocidadeInformada());
  if (r.necessitaVisita()) log.info("Chamado técnico {}: visita técnica agendada em {}", id, r.enderecoInstalacao());
  publisher.publicar(id, "ATUALIZADO");
  return buscar(id);
 }
}
