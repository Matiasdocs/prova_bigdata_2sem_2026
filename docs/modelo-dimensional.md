# Modelo dimensional — MercadoFacil

Proponho um **esquema estrela** (star schema) com uma tabela fato de eventos e
quatro dimensões. O DDL completo e a consulta analítica estão em
[`modelo-dimensional.sql`](modelo-dimensional.sql).

## Grão

**Uma linha por evento** (`view`, `add_to_cart` ou `purchase`) na tabela
`fato_evento`. Escolhi o grão mais fino possível — o próprio evento — porque:

- é o grão em que os dados chegam (`events.jsonl`/`events.parquet`), sem perda
  de informação por pré-agregação;
- permite responder tanto perguntas de receita (filtrando `purchase`) quanto de
  **funil de conversão** (comparando contagens de `view`, `add_to_cart` e
  `purchase`), que seria impossível se eu agregasse por compra;
- agregações de nível mais alto (por categoria, por mês) são derivadas por
  `GROUP BY`, enquanto o inverso (desagregar uma fato já somada) não é possível.

## Tabelas

| Tabela | Tipo | Papel |
|--------|------|-------|
| `fato_evento` | Fato | 1 linha por evento; guarda as medidas e as FKs |
| `dim_produto` | Dimensão | atributos do produto (categoria, marca, preço, título) |
| `dim_usuario` | Dimensão | usuário e sua coorte técnica (`user_bucket`) |
| `dim_tipo_evento` | Dimensão | domínio fechado do tipo de evento + flag de conversão |
| `dim_tempo` | Dimensão | calendário derivado de `ts` (ano, mês, dia, dia da semana) |

## Chaves

- **`dim_produto.product_id`** e **`dim_usuario.user_id`**: uso as chaves
  naturais como PK, pois já são inteiros estáveis e únicos vindos da origem —
  não há necessidade de chave substituta (surrogate) nem histórico SCD aqui.
- **`dim_tipo_evento.event_type_id`**: chave substituta pequena (0,1,2) para o
  domínio fixo, com o rótulo legível (`event_type`) e `is_conversao`.
- **`dim_tempo.date_id`**: inteiro no formato `YYYYMMDD` — padrão de DW, porque
  é compacto, ordenável e ótimo para **particionar** a fato por data.
- **`fato_evento.event_id`**: chave **degenerada** (identificador operacional do
  evento que não vira dimensão própria) e PK da fato, garantindo unicidade e
  deduplicação (mesma regra da silver).
- FKs da fato para todas as dimensões (ver constraints no `.sql`).

## Medidas

Na `fato_evento`:

- **`price`** — valor monetário do evento; medida aditiva (soma vira receita
  quando filtrada por `purchase`).
- **`quantidade`** — constante 1 por linha; medida aditiva que, somada, dá a
  **contagem de eventos** (base do funil).
- **`price_ratio`** — `price / preço de catálogo`; medida **semiaditiva**
  (faz sentido em média, não em soma), útil para detectar desconto/sobrepreço.

## Justificativa do desenho (ligada ao problema)

- **Estrela, não floco de neve:** as dimensões são pequenas e pouco
  normalizáveis (categoria e marca têm baixa cardinalidade — 5 cada na origem);
  manter tudo em `dim_produto` evita joins extras e acelera as consultas
  analíticas típicas (“receita por categoria”, “funil por categoria/mês”).
- **Compatível com o lake:** a `gold` do pipeline (receita por categoria, funil
  por categoria) é exatamente uma materialização de consultas sobre este
  modelo; o grão de evento na fato espelha a silver.
- **Pronto para particionar:** `date_id` como partição física no S3/Athena
  reduz o volume escaneado por consulta (ver `aws-lab/nuvem.md`).

## Pergunta de negócio respondida pela consulta

> *“Qual a receita e a taxa de conversão (compras/views) por categoria e por
> mês, para priorizar estoque e campanhas?”*

A consulta (no `.sql`) junta a fato com produto, tipo de evento e tempo, e em
uma passada calcula, por categoria e mês: receita (soma de `price` das
compras), número de compras, número de visualizações e a **taxa de conversão**
(`compras / views`). É a métrica que liga tráfego a receita e orienta onde
investir — categorias com muita view e baixa conversão pedem ação diferente de
categorias com alta conversão e pouco tráfego.
