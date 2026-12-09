-- ============================================================================
-- Modelo dimensional da MercadoFacil — esquema estrela (star schema)
-- ----------------------------------------------------------------------------
-- Grão da fato: 1 linha por EVENTO (view / add_to_cart / purchase).
-- Dialeto: ANSI SQL (compatível com o Athena/Presto; tipos ajustáveis).
-- ============================================================================

-- ---------------------------------------------------------------------------
-- Dimensões
-- ---------------------------------------------------------------------------

-- Produto (origem: products). Chave natural product_id = chave substituta aqui,
-- pois já é um inteiro estável vindo do catálogo.
CREATE TABLE dim_produto (
    product_id   BIGINT       NOT NULL,   -- PK (chave natural estável)
    category     VARCHAR(40)  NOT NULL,
    brand        VARCHAR(40)  NOT NULL,
    price        DECIMAL(10,2) NOT NULL,  -- preço de catálogo
    title        VARCHAR(200) NOT NULL,
    CONSTRAINT pk_dim_produto PRIMARY KEY (product_id)
);

-- Usuário (origem: user_id dos eventos). user_bucket apoia amostragem/ML.
CREATE TABLE dim_usuario (
    user_id      BIGINT  NOT NULL,        -- PK
    user_bucket  INT     NOT NULL,        -- user_id % 10 (coorte técnica)
    CONSTRAINT pk_dim_usuario PRIMARY KEY (user_id)
);

-- Tipo de evento (dimensão pequena/fixa — view, add_to_cart, purchase).
CREATE TABLE dim_tipo_evento (
    event_type_id INT          NOT NULL,  -- PK substituta (0,1,2)
    event_type    VARCHAR(20)  NOT NULL,  -- rótulo legível
    is_conversao  BOOLEAN      NOT NULL,  -- TRUE apenas para purchase
    CONSTRAINT pk_dim_tipo_evento PRIMARY KEY (event_type_id)
);

-- Tempo (derivada de ts). Chave inteira no formato YYYYMMDD facilita partição.
CREATE TABLE dim_tempo (
    date_id   INT     NOT NULL,           -- PK (ex.: 20240101)
    data      DATE    NOT NULL,
    ano       INT     NOT NULL,
    mes       INT     NOT NULL,
    dia       INT     NOT NULL,
    dia_semana INT    NOT NULL,           -- 1=segunda ... 7=domingo
    CONSTRAINT pk_dim_tempo PRIMARY KEY (date_id)
);

-- ---------------------------------------------------------------------------
-- Fato (grão = 1 evento)
-- ---------------------------------------------------------------------------
CREATE TABLE fato_evento (
    event_id      VARCHAR(32) NOT NULL,   -- chave degenerada (id do evento)
    product_id    BIGINT      NOT NULL,   -- FK -> dim_produto
    user_id       BIGINT      NOT NULL,   -- FK -> dim_usuario
    event_type_id INT         NOT NULL,   -- FK -> dim_tipo_evento
    date_id       INT         NOT NULL,   -- FK -> dim_tempo
    ts            BIGINT      NOT NULL,   -- epoch (segundos), grão fino
    price         DECIMAL(10,2) NOT NULL, -- MEDIDA: valor do evento
    price_ratio   DECIMAL(10,4),          -- MEDIDA: price / preço de catálogo
    quantidade    INT         NOT NULL DEFAULT 1, -- MEDIDA aditiva (contagem)
    CONSTRAINT pk_fato_evento PRIMARY KEY (event_id),
    CONSTRAINT fk_fe_produto     FOREIGN KEY (product_id)    REFERENCES dim_produto (product_id),
    CONSTRAINT fk_fe_usuario     FOREIGN KEY (user_id)       REFERENCES dim_usuario (user_id),
    CONSTRAINT fk_fe_tipo        FOREIGN KEY (event_type_id) REFERENCES dim_tipo_evento (event_type_id),
    CONSTRAINT fk_fe_tempo       FOREIGN KEY (date_id)       REFERENCES dim_tempo (date_id)
);

-- ============================================================================
-- Consulta analítica
-- Pergunta de negócio: "Qual a receita e a taxa de conversão (compras/views)
-- por categoria e por mês, para priorizar estoque e campanhas?"
-- ============================================================================
SELECT
    p.category                                         AS categoria,
    t.ano,
    t.mes,
    SUM(CASE WHEN te.event_type = 'purchase' THEN f.price ELSE 0 END)        AS receita,
    SUM(CASE WHEN te.event_type = 'purchase' THEN 1 ELSE 0 END)             AS compras,
    SUM(CASE WHEN te.event_type = 'view'     THEN 1 ELSE 0 END)             AS visualizacoes,
    ROUND(
        CAST(SUM(CASE WHEN te.event_type = 'purchase' THEN 1 ELSE 0 END) AS DECIMAL(18,4))
        / NULLIF(SUM(CASE WHEN te.event_type = 'view' THEN 1 ELSE 0 END), 0),
        4
    )                                                   AS taxa_conversao
FROM fato_evento f
JOIN dim_produto     p  ON f.product_id    = p.product_id
JOIN dim_tipo_evento te ON f.event_type_id = te.event_type_id
JOIN dim_tempo       t  ON f.date_id       = t.date_id
GROUP BY p.category, t.ano, t.mes
ORDER BY receita DESC, categoria;
