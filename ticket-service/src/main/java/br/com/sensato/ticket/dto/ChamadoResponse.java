package br.com.sensato.ticket.dto;

import java.time.LocalDateTime;

public record ChamadoResponse(Long id, String nomeCliente, String email, String telefone, String categoria,
                              String descricao, String status, LocalDateTime dataAbertura) {
}
