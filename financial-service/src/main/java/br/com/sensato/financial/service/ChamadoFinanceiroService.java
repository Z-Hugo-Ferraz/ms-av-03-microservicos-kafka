package br.com.sensato.financial.service;

import br.com.sensato.financial.dto.ChamadoFinanceiroRequest;
import br.com.sensato.financial.dto.ChamadoFinanceiroResponse;
import br.com.sensato.financial.dto.ChamadoMensagem;
import br.com.sensato.financial.dto.FormaPagamento;
import br.com.sensato.financial.exception.ApiException;
import br.com.sensato.financial.kafka.ChamadoAtualizadoProducer;
import java.sql.Date;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Service;

@Service
public class ChamadoFinanceiroService {
    private static final Logger log = LoggerFactory.getLogger(ChamadoFinanceiroService.class);
    private static final String SELECT = "SELECT id, nome_cliente, descricao, numero_fatura, valor_fatura, data_vencimento, data_pagamento, forma_pagamento FROM chamados_financeiros";
    private static final RowMapper<ChamadoFinanceiroResponse> MAPPER = (rs, i) -> {
        Date venc = rs.getDate("data_vencimento");
        Date pag = rs.getDate("data_pagamento");
        String forma = rs.getString("forma_pagamento");
        return new ChamadoFinanceiroResponse(rs.getLong("id"), rs.getString("nome_cliente"), rs.getString("descricao"),
                rs.getString("numero_fatura"), rs.getBigDecimal("valor_fatura"),
                venc == null ? null : venc.toLocalDate(), pag == null ? null : pag.toLocalDate(),
                forma == null ? null : FormaPagamento.valueOf(forma));
    };

    private final JdbcTemplate jdbc;
    private final ChamadoAtualizadoProducer producer;

    public ChamadoFinanceiroService(JdbcTemplate jdbc, ChamadoAtualizadoProducer producer) {
        this.jdbc = jdbc;
        this.producer = producer;
    }

    public void receber(ChamadoMensagem msg) {
        try {
            jdbc.update("INSERT INTO chamados_financeiros (id, nome_cliente, descricao) VALUES (?, ?, ?)",
                    msg.id(), msg.nomeCliente(), msg.descricao());
        } catch (DuplicateKeyException e) {
            log.info("Chamado financeiro {} já existe; mensagem repetida ignorada", msg.id());
            return;
        }
        log.info("Chamado financeiro {} recebido", msg.id());
        producer.publicar(msg.id(), "RECEBIDO");
    }

    public ChamadoFinanceiroResponse atualizar(Long id, ChamadoFinanceiroRequest req) {
        validarId(id);
        if ((req.dataPagamento() == null) != (req.formaPagamento() == null)) {
            throw new ApiException(HttpStatus.BAD_REQUEST, "dataPagamento e formaPagamento devem ser informadas juntas");
        }
        String fatura = req.numeroFatura().trim();
        int n = jdbc.update("UPDATE chamados_financeiros SET numero_fatura=?, valor_fatura=?, data_vencimento=?, data_pagamento=?, forma_pagamento=? WHERE id=?",
                fatura, req.valorFatura(), Date.valueOf(req.dataVencimento()),
                req.dataPagamento() == null ? null : Date.valueOf(req.dataPagamento()),
                req.formaPagamento() == null ? null : req.formaPagamento().name(), id);
        if (n == 0) {
            throw naoEncontrado(id);
        }
        log.info("Chamado financeiro {} encaminhado ao setor financeiro (fatura {}, {})", id, fatura,
                req.dataPagamento() == null ? "em aberto" : "paga em " + req.dataPagamento() + " via " + req.formaPagamento());
        producer.publicar(id, "ATUALIZADO");
        return buscar(id);
    }

    public ChamadoFinanceiroResponse buscar(Long id) {
        validarId(id);
        List<ChamadoFinanceiroResponse> r = jdbc.query(SELECT + " WHERE id=?", MAPPER, id);
        if (r.isEmpty()) {
            throw naoEncontrado(id);
        }
        return r.get(0);
    }

    public List<ChamadoFinanceiroResponse> listar() {
        return jdbc.query(SELECT + " ORDER BY id", MAPPER);
    }

    private static void validarId(Long id) {
        if (id == null || id <= 0) {
            throw new ApiException(HttpStatus.BAD_REQUEST, "Id inválido");
        }
    }

    private static ApiException naoEncontrado(Long id) {
        return new ApiException(HttpStatus.NOT_FOUND, "Chamado financeiro não encontrado: " + id);
    }
}
