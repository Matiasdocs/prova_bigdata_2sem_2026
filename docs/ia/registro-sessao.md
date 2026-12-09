# Registro da sessão de uso de IA

Registro resumido e cronológico das interações com o assistente de IA (Claude)
durante a construção da solução. Cada item traz o pedido feito e o que a IA
produziu; a validação foi conduzida pelo aluno (ver `USO_DE_IA.md`).

## 1. Entendimento do enunciado

- **Pedido:** ler o enunciado, o gerador de dados e a amostra; mapear o contrato
  de cada um dos 11 estágios (schema, ordenação, casas decimais) e os critérios
  de avaliação.
- **Resultado:** levantamento dos formatos de entrada/saída e das cardinalidades
  da amostra (60 eventos, 10 produtos, 15 reviews; funil 40/14/6).

## 2. Estrutura do projeto

- **Pedido:** criar a estrutura do fork, o `run.sh` (dispatcher dos 11 estágios),
  o `Dockerfile` (Python 3.10 + JDK 17 + versões pinadas) e o pacote
  `src/mercadofacil` com utilidades de I/O (formato exato de CSV/JSON).
- **Resultado:** `run.sh`, `Dockerfile`, `.dockerignore`, `cli.py` e `comum.py`.

## 3. Estágios da Parte A

- **Pedido:** implementar cada estágio no paradigma exigido e justificar as
  escolhas.
- **Resultado:** `wordcount` (MapReduce explícito com splits/map/shuffle/reduce),
  `stream` (Spark Structured Streaming, `availableNow`), `nosql` (modelo de
  documento + round-trip provado), `rdd` (Spark RDD de baixo nível), `sql`
  (Spark SQL), `ml` (DecisionTree com a config fixada), `nlp` (léxico), `dw`
  (ranking top-5), `viz` (pct_share), `pipeline` (orquestração) e `api`
  (ThreadingHTTPServer).

## 4. Validação dos valores

- **Pedido:** construir um oráculo independente e comparar as saídas valor a
  valor; escrever testes (incluindo a propriedade de round-trip do NoSQL).
- **Resultado:** oráculo em Python puro; suíte `pytest` (25 testes) cobrindo
  estágios, API e regras de silver; todas as saídas conferidas contra o oráculo.

## 5. Parte B — nuvem

- **Pedido:** job PySpark raw→silver→gold (com quarentena), rodável local e no
  Glue; Terraform (provider 5.31.0, bucket contornando a SCP, Glue DB/Job/Crawler
  com LabRole, ≥3 outputs, sem IAM); `REGRAS_SILVER.md` e scripts.
- **Resultado:** `aws-lab/job/job_etl.py`, `aws-lab/infra/*.tf`, scripts de
  execução/consulta, `REGRAS_SILVER.md`; job validado localmente com dados
  limpos e sujos.

## 6. Parte C — documentação

- **Pedido:** escrever todos os documentos com números reais e gerar os gráficos
  e o desenho de arquitetura.
- **Resultado:** `fundamentos.md` (com a conta do HDFS sobre o tamanho real do
  `events.jsonl` em escala), `modelo-dimensional.md`+`.sql`, `visualizacao.md`
  (2 gráficos), `planejamento.md` (arquitetura), `analise.md` (baseline do ML,
  sentimento×rating), `api.md`, `DECISOES.md`, `nuvem.md` e esta relatoria.

## Observação

Os prompts foram iterativos e focados no contrato do enunciado. As decisões
finais, a revisão e a execução da parte AWS (Learner Lab) são de
responsabilidade do aluno.
