package br.com.sensato.ticket.dto;

import java.time.LocalDateTime;

public record HistoricoResponse(String evento, String descricao, LocalDateTime dataHora) {
}
