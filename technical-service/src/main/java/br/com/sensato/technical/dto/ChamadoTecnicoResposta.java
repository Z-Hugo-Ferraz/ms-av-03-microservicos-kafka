package br.com.sensato.technical.dto;
public record ChamadoTecnicoResposta(long id, String nomeCliente, String descricao, TipoConexao tipoConexao,
 Integer velocidadeContratada, Integer velocidadeInformada, Boolean possuiSinal, String enderecoInstalacao, Boolean necessitaVisita) { }
