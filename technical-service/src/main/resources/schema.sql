CREATE TABLE IF NOT EXISTS chamados_tecnicos (
  id BIGINT PRIMARY KEY,
  nome_cliente VARCHAR(150) NOT NULL,
  descricao VARCHAR(2000) NOT NULL,
  tipo_conexao VARCHAR(10),
  velocidade_contratada INT,
  velocidade_informada INT,
  possui_sinal BOOLEAN,
  endereco_instalacao VARCHAR(255),
  necessita_visita BOOLEAN
);
