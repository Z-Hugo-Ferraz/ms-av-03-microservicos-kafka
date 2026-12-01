package br.com.sensato.technical.dto;
import jakarta.validation.constraints.*;
public record ChamadoTecnicoRequest(
 @NotNull TipoConexao tipoConexao,
 @NotNull @Min(0) Integer velocidadeContratada,
 @NotNull @Min(0) Integer velocidadeInformada,
 @NotNull Boolean possuiSinal,
 @NotBlank @Size(max=255) String enderecoInstalacao,
 @NotNull Boolean necessitaVisita) { }
