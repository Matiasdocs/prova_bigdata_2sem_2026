# Decisões técnicas

Uma entrada por estágio e por decisão de nuvem, no formato do template
(Problema, Escolha, Alternativas, Por que, Limitações, O que mudaria). Os
argumentos usam fatos dos dados da MercadoFacil (tamanho, formato, cardinalidade,
tempo medido).

## Ambiente de execução (Dockerfile)

- **Problema:** rodar os 11 estágios de forma reprodutível, com Python 3.10,
  JDK 17 e as versões fixadas de `requirements.txt`, sem rede na correção.
- **Escolha:** imagem base `python:3.10-slim-bookworm` + `openjdk-17-jdk-headless`,
  `JAVA_HOME` apontando para a JDK 17, e `pip install -r requirements.txt` numa
  camada cacheável. `PYTHONHASHSEED=0` e `PYSPARK_PYTHON=python3` para
  determinismo.
- **Alternativas consideradas:** imagem oficial do Spark (`apache/spark-py`) ou
  `bitnami/spark`, que já trazem Spark; e `python:3.10` (não-slim).
- **Por que a escolha:** o PySpark é instalado via wheel (traz os JARs do Spark),
  então não preciso de uma imagem de Spark dedicada; `slim` reduz a imagem. A
  JDK 17 é exigida pelo PySpark 3.5.1 (roda sobre a JVM). Todas as versões
  pinadas têm wheels manylinux para cp310 — nada compila, o build é rápido e
  determinístico.
- **Limitações e riscos:** a imagem fica em ~1,5 GB por causa do PySpark/JDK; o
  start do Spark adiciona segundos por estágio.
- **O que mudaria em outro cenário:** em um cluster real, usaria a imagem do
  provedor (EMR/Glue) em vez de empacotar o Spark na imagem.

## wordcount

- **Problema:** contar palavras de `titles.txt` seguindo o paradigma de
  processamento distribuído de Hadoop/MapReduce, com as etapas explícitas.
- **Escolha:** MapReduce explícito em Python puro com as 4 fases separadas
  (split → map → shuffle → reduce) e *mappers* paralelos via `multiprocessing`,
  um por split (emula blocos do HDFS processados isoladamente).
- **Alternativas consideradas:** usar Spark (`flatMap`/`reduceByKey`) ou
  `collections.Counter` direto.
- **Por que a escolha:** o tema é Hadoop/MapReduce e o enunciado pede as etapas
  **explícitas** no código. `Counter` resolveria o resultado mas esconderia o
  paradigma; Spark seria o tema de outro estágio. O `multiprocessing` torna
  visível a execução distribuída (map por split, depois shuffle e reduce).
- **Limitações e riscos:** o `multiprocessing` numa máquina não dá a tolerância
  a falhas nem a escala real do Hadoop; o custo de serialização entre processos
  não compensa em entradas minúsculas.
- **O que mudaria em outro cenário:** com `titles.txt` em escala (GB), rodaria o
  mesmo map/reduce em Hadoop Streaming ou Spark sobre o HDFS/S3.

## stream

- **Problema:** contar eventos por tipo consumindo `events.jsonl` como **fluxo**,
  não como lote, entregando o acumulado após drenar a fonte.
- **Escolha:** **Spark Structured Streaming** lendo de um diretório monitorado
  (papel do tópico/landing dir), com `groupBy(event_type).count()` mantido como
  estado e gatilho `availableNow` (processa os microlotes disponíveis e encerra).
- **Alternativas consideradas:** consumidor Python linha a linha (gerador +
  estado incremental); Spark DStream (API antiga).
- **Por que a escolha:** o tema é Kafka/Spark Streaming; Structured Streaming é a
  ferramenta canônica e o `availableNow` modela exatamente “consumir o fluxo até
  o fim e reportar o acumulado”, com a mesma semântica que escalaria para Kafka
  trocando a fonte.
- **Limitações e riscos:** a fonte de arquivos do Spark lê diretório, não um
  arquivo — por isso copio o `events.jsonl` para um diretório temporário; e o
  start do streaming é mais pesado que uma contagem em lote.
- **O que mudaria em outro cenário:** com ingestão real, trocaria a fonte de
  arquivos por `readStream.format("kafka")` sem mudar a agregação.

## NoSQL

- **Problema:** modelar o catálogo (`products.json`) em um modelo NoSQL e contar
  produtos por categoria, com round-trip `parse/print` garantido.
- **Escolha:** modelo **orientado a documentos** (cada produto é um documento),
  com agregação por `category` equivalente a um `$group` do MongoDB, e
  `parse`/`imprimir` que normalizam tipos (`product_id`→int, `price`→float) e
  preservam a ordem de campos.
- **Alternativas consideradas:** modelo chave-valor (`product_id → documento`)
  ou tabular (pandas `groupby`).
- **Por que a escolha:** o catálogo é um conjunto de documentos aninhados
  heterogêneos — o modelo de documento é o encaixe natural e torna a agregação
  por categoria uma consulta idiomática. A propriedade de round-trip
  (`parse(print(parse(x))) == parse(x)`) é provada em `tests/test_nosql.py`
  (amostra + Hypothesis).
- **Limitações e riscos:** sem um banco real, não há índices nem sharding; a
  agregação em memória não escala sozinha para milhões de documentos.
- **O que mudaria em outro cenário:** com o catálogo em escala, usaria DynamoDB
  (chave `product_id`, GSI por `category`) ou MongoDB com índice em `category`.

## RDD

- **Problema:** somar a receita de compras por usuário em `events.jsonl` usando a
  API de **mais baixo nível** do Spark.
- **Escolha:** `SparkContext` + RDD com transformações/ações explícitas
  (`textFile` → `map` → `filter` → `reduceByKey` → `sortByKey` → `collect`).
- **Alternativas consideradas:** DataFrame/Spark SQL (API estruturada).
- **Por que a escolha:** o tema exige a abstração distribuída básica; o RDD deixa
  cada transformação explícita e é o contraponto didático ao estágio `sql`. O
  `reduceByKey` agrega por `user_id` de forma distribuída.
- **Limitações e riscos:** RDD não tem o otimizador Catalyst; em escala, seria
  mais lento que DataFrame e sem *pushdown* de filtros.
- **O que mudaria em outro cenário:** em produção, usaria DataFrame pela
  performance; o RDD aqui é escolha didática/competência.

## SQL

- **Problema:** somar a receita de compras por categoria juntando
  `events.parquet` × `products.parquet`, com a API estruturada e expressa em SQL.
- **Escolha:** `SparkSession`, leitura dos Parquet, `createOrReplaceTempView` e
  `spark.sql(...)` com `JOIN ... WHERE event_type='purchase' GROUP BY category`.
- **Alternativas consideradas:** API de DataFrame encadeada (`.join().groupBy()`)
  sem SQL.
- **Por que a escolha:** o enunciado pede a agregação **em SQL**; Parquet é
  colunar e o Catalyst faz *pushdown* de projeção/filtro, lendo só as colunas
  necessárias (`event_type`, `price`, `product_id`, `category`) — eficiente em
  escala.
- **Limitações e riscos:** o join é por `product_id`; produtos faltantes
  descartariam eventos (não ocorre na amostra, mas exigiria validação em escala).
- **O que mudaria em outro cenário:** em escala, particionaria os eventos por
  data e usaria *broadcast join* com a dimensão de produtos (pequena).

## ML

- **Problema:** prever `converteu` a partir de `features.parquet` com acurácia
  reprodutível.
- **Escolha:** `DecisionTreeClassifier(random_state=42)` com features `price`,
  `price_ratio`, `user_bucket`, split `train_test_split(test_size=0.3,
  random_state=42, shuffle=True)` e acurácia `round(x,4)` — exatamente como o
  contrato manda. `event_type_idx` é **excluída** por vazamento de alvo.
- **Alternativas consideradas:** regressão logística ou baseline de classe
  majoritária.
- **Por que a escolha:** a configuração é fixada pelo enunciado para ser
  reprodutível; a árvore de decisão é interpretável. A baseline de maioria é
  usada em `analise.md` como comparação crítica (0,8889 vs 0,9444).
- **Limitações e riscos:** classes desbalanceadas (~10% de conversão) e teste
  minúsculo (18 exemplos) tornam a acurácia pouco informativa; árvore sem
  `max_depth` superajusta.
- **O que mudaria em outro cenário:** validação cruzada, `max_depth`, métricas
  F1/AUC e features com sinal real (histórico do usuário).

## NLP

- **Problema:** classificar o sentimento de cada review por léxico e contar
  tokens.
- **Escolha:** classificação **por léxico** (listas fixas de positivos/negativos
  do enunciado), tokenização por espaço, regra mais-positivos/mais-negativos e
  empate → `neu`.
- **Alternativas consideradas:** modelo supervisionado (TF-IDF + regressão) ou
  biblioteca de sentimento.
- **Por que a escolha:** o enunciado define o léxico e as regras exatas; é
  determinístico e transparente. Na amostra, o sentimento bate 100% com as
  faixas de `rating` (ver `analise.md`).
- **Limitações e riscos:** sem negação, sem normalização de acento/flexão,
  vocabulário fechado (detalhado em `analise.md`).
- **O que mudaria em outro cenário:** com reviews reais, migraria para modelo
  supervisionado treinado com `rating` como rótulo.

## DW

- **Problema:** ranquear as 5 categorias de maior receita a partir de
  `revenue_by_category.csv`.
- **Escolha:** ordenação por receita desc com desempate por `category` asc,
  `rank` 1..5 e corte no top-5 — operação analítica `ORDER BY ... LIMIT`.
- **Alternativas consideradas:** função de janela `RANK()/ROW_NUMBER()` em SQL.
- **Por que a escolha:** a entrada já é o agregado pequeno (uma linha por
  categoria); ranquear em memória é direto e determinístico. O modelo
  dimensional que sustenta o DW está em `modelo-dimensional.md`.
- **Limitações e riscos:** o desempate por nome é arbitrário do ponto de vista de
  negócio (duas categorias com a mesma receita).
- **O que mudaria em outro cenário:** com muitas categorias, calcularia o
  ranking direto no Athena com `ROW_NUMBER() OVER (ORDER BY revenue DESC)`.

## visualização

- **Problema:** calcular a participação percentual (`pct_share`) de cada
  categoria e gerar gráficos de negócio.
- **Escolha:** `pct_share = revenue / soma das receitas do arquivo × 100` (2
  casas) para o CSV; gráficos em `matplotlib` (barras de receita e funil).
- **Alternativas consideradas:** Plotly/Seaborn; dashboard interativo.
- **Por que a escolha:** o cálculo é simples e exato; `matplotlib` gera PNG
  estático reprodutível, sem servidor, adequado à entrega em `docs/img/`. Os
  tipos de gráfico são justificados em `visualizacao.md`.
- **Limitações e riscos:** PNG estático não é interativo; a leitura depende dos
  rótulos.
- **O que mudaria em outro cenário:** para exploração, um dashboard (QuickSight
  sobre a gold no Athena).

## pipeline integrado

- **Problema:** orquestrar os estágios e consolidar `pipeline_summary.json` com
  as 7 chaves exigidas.
- **Escolha:** reaproveitar as funções `executar` de cada estágio, gravando as
  saídas intermediárias num diretório temporário e lendo-as para montar o resumo.
- **Alternativas consideradas:** reimplementar a lógica dentro do pipeline; usar
  um orquestrador (Airflow).
- **Por que a escolha:** reaproveitar os estágios garante que o resumo use
  exatamente a mesma lógica avaliada isoladamente — uma fonte única de verdade,
  sem divergência.
- **Limitações e riscos:** executa os estágios em sequência no mesmo processo (o
  Spark sobe mais de uma vez); não há paralelismo entre estágios.
- **O que mudaria em outro cenário:** em produção, um DAG (Airflow/Step
  Functions) com dependências explícitas e reexecução por etapa.

## api

- **Problema:** servir as saídas por HTTP, em processo próprio, atendendo
  clientes concorrentes, sem rede externa nem AWS.
- **Escolha:** `http.server.ThreadingHTTPServer` da biblioteca padrão, dados
  carregados uma vez na inicialização, respostas JSON com chaves ordenadas.
- **Alternativas consideradas:** FastAPI/Flask + Uvicorn/Gunicorn.
- **Por que a escolha:** a biblioteca padrão não adiciona dependências (nada fora
  de `requirements.txt`), sobe em segundos (requisito dos 30 s), funciona offline
  e o `ThreadingHTTPServer` já atende requisições concorrentes. Como só há
  leitura de estado imutável, é seguro sem locks.
- **Limitações e riscos:** sem validação de schema, docs automáticas ou limites
  de taxa que um framework traria; servidor de desenvolvimento, não de produção.
- **O que mudaria em outro cenário:** em produção, FastAPI + Uvicorn atrás de um
  proxy, com métricas e autenticação.

## Nuvem (AWS)

### Alternativa ao recurso bloqueado para criar o bucket

- **Problema:** o `aws_s3_bucket` é bloqueado por uma SCP do Learner Lab, mas o
  pipeline precisa de um bucket privado criado e removido pelo Terraform.
- **Escolha:** `null_resource` com `local-exec` chamando a **AWS CLI**
  (`aws s3api create-bucket` + `put-public-access-block`; no destroy,
  `aws s3 rb --force`).
- **Alternativas consideradas:** criar o bucket manualmente no console e só
  referenciá-lo; usar CloudFormation.
- **Por que a escolha:** mantém o bucket no ciclo `apply`/`destroy` do Terraform
  (criação e remoção automatizadas, como o enunciado exige) sem usar o recurso
  bloqueado; a CLI faz uma chamada mínima de `CreateBucket` que a SCP permite.
- **Limitações e riscos:** é imperativo — o estado do Terraform não rastreia o
  conteúdo do bucket, e a operação depende da CLI/credenciais locais; um `apply`
  repetido tentaria recriar (idempotência tratada pelos `triggers`).
- **O que mudaria em outro cenário:** fora do Lab, usaria `aws_s3_bucket` +
  `aws_s3_bucket_public_access_block` declarativos.

### Camadas raw / silver / gold

- **Problema:** organizar o lake em camadas com propósito claro.
- **Escolha:** **raw** (dados em escala sem alteração), **silver** (Parquet
  tipado e validado, com quarentena) e **gold** (tabelas de negócio agregadas).
- **Alternativas consideradas:** uma única camada processada; duas camadas
  (raw/curated).
- **Por que a escolha:** separar ingestão, qualidade e consumo permite reprocessar
  a partir da raw, auditar rejeições na silver e servir a gold barata ao Athena.
- **Limitações e riscos:** mais cópias dos dados (custo de armazenamento).
- **O que mudaria em outro cenário:** com volume muito alto, aplicaria
  retenção/expurgo por camada e formatos table (Iceberg/Delta).

### Regras da silver e rejeitados

- **Escolha:** validar tipos, campos-chave nulos, `event_type` fora do domínio,
  preço inválido e duplicata de `event_id`; rejeitados vão para `quarentena/`
  com `motivo_rejeicao` (ver `aws-lab/REGRAS_SILVER.md`).
- **Por que a escolha:** são os defeitos que distorceriam receita e funil;
  quarentenar (em vez de descartar) torna a perda auditável.
- **Limitações:** regras são por evento; não checa integridade referencial com
  produtos. **O que mudaria:** adicionaria verificação de FK e perfis de dados.

### Tabelas gold

- **Escolha:** `revenue_by_category` (receita por categoria, regra do `sql`) e
  `funil_by_category` (view/cart/purchase + taxa de conversão por categoria).
- **Por que a escolha:** são as duas perguntas de negócio centrais do marketplace
  (onde está a receita e onde se perde o cliente). **O que mudaria:** acrescentaria
  receita por período (a fato por data suporta).

### Tipo e número de workers do Glue

- **Escolha:** `G.1X`, 2 workers (padrão), parametrizável por variável.
- **Por que a escolha:** a dimensão e o custo estão justificados em
  `aws-lab/nuvem.md` (seção de custo), partindo de medições. **O que mudaria:**
  escalaria o nº de workers conforme o volume e o tempo-alvo do job.

### Organização física comparada no Athena

- **Escolha:** comparar a mesma tabela em JSON não particionado vs. Parquet
  particionado (ver `aws-lab/nuvem.md`), medindo volume escaneado e tempo.
- **Por que a escolha:** mostra o efeito de formato colunar + partição no custo
  por consulta (Athena cobra por TB escaneado).
