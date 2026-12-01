package br.com.sensato.ticket.service;

import br.com.sensato.ticket.dto.ChamadoRequest;
import br.com.sensato.ticket.dto.ChamadoResponse;
import br.com.sensato.ticket.dto.HistoricoResponse;
import br.com.sensato.ticket.exception.ApiException;
import br.com.sensato.ticket.kafka.ChamadoProducer;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.support.GeneratedKeyHolder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ChamadoService {
    private static final Logger log = LoggerFactory.getLogger(ChamadoService.class);
    private static final RowMapper<ChamadoResponse> CHAMADO = (rs, n) -> new ChamadoResponse(
            rs.getLong("id"), rs.getString("nome_cliente"), rs.getString("email"), rs.getString("telefone"),
            rs.getString("categoria"), rs.getString("descricao"), rs.getString("status"),
            rs.getTimestamp("data_abertura").toLocalDateTime());

    private final JdbcTemplate jdbc;
    private final ChamadoProducer producer;

    public ChamadoService(JdbcTemplate jdbc, ChamadoProducer producer) {
        this.jdbc = jdbc;
        this.producer = producer;
    }

    @Transactional
    public ChamadoResponse abrir(ChamadoRequest r) {
        LocalDateTime agora = LocalDateTime.now();
        var keys = new GeneratedKeyHolder();
        jdbc.update(con -> {
            PreparedStatement ps = con.prepareStatement(
                    "INSERT INTO chamados (nome_cliente, email, telefone, categoria, descricao, status, data_abertura) VALUES (?,?,?,?,?,'ABERTO',?)",
                    Statement.RETURN_GENERATED_KEYS);
            ps.setString(1, r.nomeCliente());
            ps.setString(2, r.email());
            ps.setString(3, r.telefone());
            ps.setString(4, r.categoria());
            ps.setString(5, r.descricao());
            ps.setTimestamp(6, Timestamp.valueOf(agora));
            return ps;
        }, keys);
        long id = ((Number) keys.getKeys().get("ID")).longValue();
        registrar(id, "ABERTO", null);
        String fila = "TECNICO".equals(r.categoria()) ? "chamado-tecnico" : "chamado-financeiro";
        try {
            producer.enviar(fila, id, r.nomeCliente(), r.descricao());
        } catch (Exception e) {
            log.error("Falha ao enviar chamado {} para {}", id, fila, e);
            throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE, "Serviço de mensageria indisponível");
        }
        registrar(id, "ENCAMINHADO", "fila " + fila);
        return buscar(id);
    }

    public ChamadoResponse buscar(long id) {
        if (id <= 0) {
            throw new ApiException(HttpStatus.BAD_REQUEST, "Id inválido");
        }
        List<ChamadoResponse> l = jdbc.query("SELECT * FROM chamados WHERE id = ?", CHAMADO, id);
        if (l.isEmpty()) {
            throw new ApiException(HttpStatus.NOT_FOUND, "Chamado não encontrado");
        }
        return l.get(0);
    }

    public List<ChamadoResponse> listar() {
        return jdbc.query("SELECT * FROM chamados ORDER BY id", CHAMADO);
    }

    public List<HistoricoResponse> historico(long id) {
        buscar(id);
        return jdbc.query("SELECT evento, descricao, data_hora FROM historico_chamados WHERE chamado_id = ? ORDER BY data_hora, id",
                (rs, n) -> new HistoricoResponse(rs.getString("evento"), rs.getString("descricao"),
                        rs.getTimestamp("data_hora").toLocalDateTime()), id);
    }

    @Transactional
    public void registrarRetorno(long id, String setor, String evento) {
        Integer existe = jdbc.queryForObject("SELECT COUNT(*) FROM chamados WHERE id = ?", Integer.class, id);
        if (existe == null || existe == 0) {
            log.warn("Retorno ignorado: chamado {} desconhecido", id);
            return;
        }
        registrar(id, evento + "_" + setor, null);
        if ("ATUALIZADO".equals(evento)
                && jdbc.update("UPDATE chamados SET status = 'FECHADO' WHERE id = ? AND status = 'ABERTO'", id) > 0) {
            registrar(id, "FECHADO", null);
        }
    }

    private void registrar(long id, String evento, String descricao) {
        jdbc.update("INSERT INTO historico_chamados (chamado_id, evento, descricao, data_hora) VALUES (?,?,?,?)",
                id, evento, descricao, Timestamp.valueOf(LocalDateTime.now()));
    }
}
