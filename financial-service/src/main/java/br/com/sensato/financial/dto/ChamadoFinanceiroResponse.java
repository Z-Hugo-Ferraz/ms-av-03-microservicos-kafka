package br.com.sensato.financial.dto;

import java.math.BigDecimal;
import java.time.LocalDate;

public record ChamadoFinanceiroResponse(
        Long id,
        String nomeCliente,
        String descricao,
        String numeroFatura,
        BigDecimal valorFatura,
        LocalDate dataVencimento,
        LocalDate dataPagamento,
        FormaPagamento formaPagamento) {
}
