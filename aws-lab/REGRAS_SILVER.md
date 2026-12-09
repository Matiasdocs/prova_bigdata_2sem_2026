# Regras da camada Silver

A camada **silver** recebe os eventos da camada **raw** (dados brutos, sem
alteração) e produz um Parquet **tipado e validado**. Todo registro que viola
uma regra vai para `quarentena/events/` com a coluna `motivo_rejeicao`, em vez
de ser silenciosamente descartado — assim a perda de dados é auditável.

As regras são aplicadas na função `marcar_rejeicoes_eventos` de
`aws-lab/job/job_etl.py` e verificadas em `tests/test_job_etl.py`.

## Schema esperado (tipagem)

Os eventos são lidos com schema explícito (sem inferência, que é não
determinística e cara em escala):

| Campo        | Tipo     | Observação                                  |
|--------------|----------|---------------------------------------------|
| `event_id`   | string   | identificador único do evento (chave)       |
| `user_id`    | long     | id do usuário                               |
| `product_id` | long     | id do produto (FK para `products`)          |
| `event_type` | string   | domínio fechado (ver abaixo)                |
| `price`      | double   | valor monetário do evento                   |
| `ts`         | long     | epoch em segundos                           |

## Regras de validação (ordem de prioridade)

A verificação é feita em cascata; o **primeiro** motivo que se aplica é o
registrado em `motivo_rejeicao`.

| # | Regra | `motivo_rejeicao` | Justificativa |
|---|-------|-------------------|---------------|
| 1 | Algum campo-chave nulo (`event_id`, `user_id`, `product_id`, `event_type`, `price`) | `campo_chave_nulo` | Sem esses campos o evento é inútil para qualquer agregação (receita, funil, join com produto). |
| 2 | `event_type` fora de `{view, add_to_cart, purchase}` | `event_type_fora_do_dominio` | O domínio é fechado pelo negócio; valores fora dele indicam corrupção de ingestão e distorceriam o funil. |
| 3 | `price` nulo, `NaN` ou `<= 0` | `preco_invalido` | Preço não positivo não existe no catálogo; entraria na soma de receita como ruído. |
| 4 | `event_id` duplicado | `event_id_duplicado` | `event_id` é a chave do evento. Mantém-se a **1ª ocorrência** (ordenada por `ts`) na silver; as demais vão para a quarentena, evitando dupla contagem de receita. |

## Tratamento dos rejeitados (quarentena)

* Os registros rejeitados são escritos em `s3://<bucket>/quarentena/events/`
  (ou `<saida>/quarentena/events/` no modo local), **com todos os campos
  originais mais `motivo_rejeicao`**.
* Nada é descartado sem rastro: é possível auditar quantos e por que foram
  rejeitados (`SELECT motivo_rejeicao, count(*) ... GROUP BY motivo_rejeicao`).
* A silver contém **apenas** registros com `motivo_rejeicao` nulo, já sem essa
  coluna.

## Por que validar na silver (e não na gold)

A silver é o contrato de qualidade do *data lake*: todas as tabelas gold
(receita por categoria, funil por categoria) e qualquer consumo futuro partem
dela confiando que tipos, domínio, unicidade e sinais básicos já foram
garantidos. Centralizar a validação aqui evita repetir regras em cada tabela de
negócio e mantém a gold focada em agregação.
