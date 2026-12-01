package br.com.sensato.ticket.dto;

import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

public record ChamadoRequest(
        @NotBlank @Size(max = 150) String nomeCliente,
        @NotBlank @Email @Size(max = 150) String email,
        @NotBlank @Size(max = 30) String telefone,
        @NotBlank @Pattern(regexp = "TECNICO|FINANCEIRO") String categoria,
        @NotBlank @Size(max = 2000) String descricao) {
}
