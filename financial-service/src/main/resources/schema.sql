CREATE TABLE IF NOT EXISTS chamados_financeiros (
    id BIGINT PRIMARY KEY,
    nome_cliente VARCHAR(150) NOT NULL,
    descricao VARCHAR(2000) NOT NULL,
    numero_fatura VARCHAR(50),
    valor_fatura DECIMAL(12,2),
    data_vencimento DATE,
    data_pagamento DATE,
    forma_pagamento VARCHAR(10)
);
