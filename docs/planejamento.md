# Planejamento do projeto — MercadoFacil

> Escrito antes da implementação e revisado ao final (ver a última seção).

## Problema de negócio

A MercadoFacil é um marketplace que registra milhões de interações
(visualizações, carrinhos e compras). Hoje esses eventos ficam dispersos e em
formatos diferentes, sem uma visão confiável de **quanto cada categoria fatura**,
**onde o cliente abandona o funil** e **o que os clientes dizem** nas reviews. O
projeto entrega um pipeline de dados ponta a ponta que transforma esses eventos
brutos em métricas de negócio consultáveis, de forma reprodutível e que escale
do laptop à nuvem.

## Objetivos (mensuráveis)

1. Processar os 11 estágios sobre a amostra via `./run.sh`, com saída byte-a-byte
   correta (schema, ordenação e 2 casas decimais) — meta: 11/11 estágios com
   código de saída 0 e valores esperados.
2. Calcular a **receita por categoria** e o **top-5** de categorias.
3. Medir a **taxa de conversão** do funil (purchase/view) — na amostra, 15%.
4. Entregar um modelo de conversão e compará-lo a uma baseline (meta: superar a
   classe majoritária, 0,8889).
5. Processar o dataset em **escala** (5 M de eventos) na AWS e consultar a gold
   no Athena, com `terraform apply`/`destroy` reprodutíveis.
6. Servir as métricas por uma **API HTTP** que responde `/health` em < 30 s.

## Dados e fontes

Gerados por `gerar_dados.py` (seed 42), em dois volumes (amostra e escala):

- `events` (jsonl/parquet): interações com `event_type`, `price`, `ts`;
- `products` (json/parquet): catálogo com `category`, `brand`, `price`, `title`;
- `reviews` (jsonl): `rating` 1–5 e `text`;
- `titles.txt`: títulos de produto (texto livre);
- `features.parquet`: features numéricas + rótulo `converteu` para ML.

Cardinalidades em escala: 5.000.000 eventos, 250.000 produtos, 1.250.000 reviews.

## Ferramentas de Big Data (e por que cada uma)

| Ferramenta | Onde | Por quê |
|------------|------|---------|
| MapReduce (Python explícito) | `wordcount` | tema Hadoop; etapas map/shuffle/reduce explícitas sobre texto |
| Spark Structured Streaming | `stream` | consumo em fluxo de eventos (não lote), escalável a Kafka |
| Modelo de documento (NoSQL) | `nosql` | catálogo aninhado heterogêneo; agregação idiomática por categoria |
| Spark RDD | `rdd` | API de baixo nível, agregação por chave distribuída |
| Spark SQL / DataFrame | `sql` | join + agregação sobre Parquet colunar, com Catalyst |
| scikit-learn | `ml` | classificação reprodutível (árvore de decisão) |
| Léxico de sentimento | `nlp` | regra transparente e determinística sobre reviews |
| HTTP (stdlib) | `api` | serviço de consulta sem dependências, offline |
| Terraform + AWS Glue/S3/Athena | nuvem | IaC reprodutível e processamento gerenciado em escala |
| Docker | ambiente | reprodutibilidade (Python 3.10 + JDK 17 + versões pinadas) |

## Arquitetura

![Arquitetura do pipeline](img/arquitetura.png)

*(Fonte editável ao lado: [`img/arquitetura.svg`](img/arquitetura.svg) e o
gerador [`scripts/gerar_arquitetura.py`](../scripts/gerar_arquitetura.py).)*

Decisões de desenho:

- **Três zonas, fluxo da esquerda para a direita:** *Origem* (gerador
  determinístico) → *Ambiente Local* (container Docker com os 11 estágios, o
  pipeline integrado, a API e o job de ETL em modo local) → *Nuvem* (AWS Learner
  Lab) → *Consumo* (API local, Athena, gráficos).
- **Camadas do lake explícitas na nuvem:** S3 `raw` → Glue Job → S3
  `silver`/`quarentena` e `gold` → Glue Crawler → Glue Data Catalog → Athena.
- **Mesma lógica em dois lugares:** o job de silver/gold roda **local** (sem AWS,
  para avaliação) e na **nuvem** (em escala) — o desenho marca os dois.
- **Onde cada componente roda** está rotulado: tudo dentro da caixa “Ambiente
  Local” roda no container; tudo dentro de “Nuvem” roda no Learner Lab
  (`us-east-1`). A API é local e também aparece no desenho.

## Riscos

| Risco | Mitigação |
|-------|-----------|
| Spark não subir no container | Dockerfile com JDK 17 + PySpark pinado; estágios testados |
| Divergência de valores na correção | formato centralizado em `comum.py`; testes de valor |
| Sessão do Learner Lab (~4 h) e credenciais expirarem | nota base de B não depende da AWS; `destroy` ao fim de cada sessão |
| SCP bloqueando recursos (bucket, IAM) | bucket via CLI; uso da LabRole por ARN, sem criar IAM |
| Custo em escala | estimativa de 1 TB/base e comparação de formato no Athena (`nuvem.md`) |
| Vazamento de alvo no ML | `event_type_idx` excluída das features |

## Cronograma

| Fase | Entregas |
|------|----------|
| 1. Planejamento | este documento, arquitetura, decisões iniciais |
| 2. Código local | 11 estágios + `run.sh` + Dockerfile + testes |
| 3. Documentação | fundamentos, modelo dimensional, visualização, análise, API |
| 4. Nuvem (base) | Terraform (`fmt`/`validate`/`plan`), job local, REGRAS_SILVER |
| 5. Nuvem (AWS) | `apply`, upload em escala, Glue job, crawler, Athena, evidências, `destroy` |
| 6. Fechamento | revisão da arquitetura, `USO_DE_IA`, entrega |

## Revisão final (o que mudou em relação ao planejado)

- **Stream:** planejei inicialmente um consumidor Python linha a linha; na
  implementação optei por **Spark Structured Streaming** com gatilho
  `availableNow`, por alinhar melhor ao tema e escalar para Kafka. O desenho foi
  ajustado para refletir a fonte como “diretório monitorado”.
- **Escrita das saídas Spark:** em vez de deixar o Spark gravar diretórios
  `part-*` e convertê-los, passei a **coletar o agregado pequeno no driver** e
  gravar o CSV único com Python — garante o formato exato exigido. Registrado
  aqui por afetar o desenho de saída dos estágios `rdd`/`sql`.
- **Gold:** mantive as 2 tabelas planejadas (receita e funil por categoria); sem
  mudança.
- O restante seguiu o planejado.
