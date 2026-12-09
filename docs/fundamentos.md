# Fundamentos de Big Data — MercadoFacil

Todos os números abaixo foram extraídos dos dados gerados por `gerar_dados.py`
(seed 42): a **amostra** (`data/amostra`, volume 60) e o **dataset em escala**
(modo `escala`, 5.000.000 de eventos), reprodutíveis com os comandos do README.

## 1. Por que é um problema de Big Data

Escolhi caracterizar o problema pelos **3 V** clássicos, cada um sustentado por
uma métrica medida nos dados — e não por adjetivos.

### Volume

| Base | Linhas (escala) | Observação |
|------|-----------------|------------|
| `events` | **5.000.000** | 1 evento por interação (view/cart/purchase) |
| `products` | **250.000** | catálogo cresce com o volume (`volume // 20`) |
| `reviews` | **1.250.000** | ~1 review a cada 4 eventos |
| `features` | **5.000.000** | 1 linha por evento (para ML) |

O `events.jsonl` em escala ocupa **653.947.457 bytes (≈ 623,65 MiB)** — medido,
não estimado. Em produção, um marketplace real multiplica isso por dias de
histórico: a 5 M de eventos/dia, um ano passa de **1,8 bilhão de eventos** e a
casa das centenas de GB só na tabela de eventos. Uma única máquina não processa
isso em janela útil — daí a necessidade de processamento distribuído (Spark) e
de um *data lake* particionado (S3 + Glue).

### Velocidade (Velocity)

Os eventos chegam como **fluxo contínuo**: no gerador, há um evento a cada
`TS_STEP = 60 s` de relógio lógico, ou seja **1.440 eventos/dia por “trilha”**
no modelo determinístico; num marketplace real a taxa é de milhares por
segundo em picos (Black Friday). Isso justifica o estágio `stream` (consumo em
fluxo, não em lote) e um desenho que suporte ingestão contínua.

### Variedade (Variety)

Os dados chegam em **formatos heterogêneos**, confirmado pelos artefatos:

- semiestruturado por linha: `events.jsonl`, `reviews.jsonl` (JSON Lines);
- documento aninhado: `products.json` (array JSON);
- colunar: `events.parquet`, `products.parquet`, `features.parquet` (Parquet);
- texto livre: `titles.txt` (títulos) e o campo `text` das reviews (NLP).

Um único motor relacional não cobre bem todos esses formatos; o pipeline usa a
ferramenta certa para cada um (MapReduce para texto, Spark para colunar/estruturado,
modelo de documento para o catálogo, léxico para texto de review).

### Outras características relevantes

- **Veracidade (Veracity):** a ingestão real traz sujeira (duplicatas,
  `event_type` fora do domínio, preços inválidos). Por isso a camada silver
  valida e quarentena (ver `aws-lab/REGRAS_SILVER.md`).
- **Valor:** a receita por categoria e o funil de conversão (view → cart →
  purchase, medido na amostra em **40 → 14 → 6**, ou seja **15% de conversão**)
  são as métricas que orientam decisão de negócio.

## 2. Estratégia de escalabilidade

**Escolha: escalabilidade horizontal (*scale-out*) com processamento
distribuído em Spark sobre armazenamento desacoplado (S3), em vez de
escalabilidade vertical (*scale-up*) numa máquina maior.**

Justificativa ligada aos dados:

- O gargalo é o **volume de eventos** (centenas de GB a TB). *Scale-up* esbarra
  no teto de memória/CPU de uma máquina e fica caro de forma não linear;
  *scale-out* adiciona workers conforme o volume cresce.
- As operações centrais (contagem por tipo, soma de receita por usuário e por
  categoria, join eventos × produtos) são **naturalmente paralelizáveis por
  chave** (particionamento por `user_id`, `product_id`, `category`) — exatamente
  o modelo de Spark/MapReduce.
- Separar **armazenamento (S3) de processamento (Glue/Spark)** permite escalar
  cada um independentemente e pagar só pelo que roda: o dado fica barato parado
  no S3; o cluster sobe sob demanda para o job e é destruído depois.

Trade-offs assumidos:

- *Scale-out* adiciona custo de **shuffle de rede** e sobrecarga de coordenação;
  para volumes pequenos (a amostra), uma solução de uma máquina seria mais
  rápida — por isso o código local usa `local[*]` e `shuffle.partitions = 1`.
- O modelo distribuído exige cuidado com **particionamento e formato** (Parquet
  particionado) para não escanear dados à toa — tratado na seção de organização
  física em `aws-lab/nuvem.md`.

## 3. Riscos éticos e de privacidade

O domínio lida com **comportamento de compra identificável por usuário**
(`user_id` ligado a views, carrinhos e compras com preço e timestamp). Mesmo
sem nome, esse histórico é **dado pessoal** e permite reidentificação e perfilamento.

Dados que exigem cuidado:

- `user_id` + sequência de eventos (perfil de consumo, hábitos, poder aquisitivo);
- `price`/`ts` por usuário (inferência de renda e rotina);
- `text` das reviews (pode conter dados pessoais escritos pelo cliente).

Norma de referência: **LGPD (Lei 13.709/2018)** — princípios de finalidade,
necessidade/minimização, transparência e segurança (arts. 6º e 46).

Medidas que eu adotaria:

1. **Minimização e pseudonimização:** manter `user_id` como identificador
   técnico (nunca CPF/e-mail no lake); separar a tabela de identidade real, com
   acesso restrito, da tabela de comportamento.
2. **Controle de acesso de menor privilégio:** leitura de `raw/` e escrita em
   `silver/`/`gold/` por papéis distintos (detalhado na seção IAM de
   `aws-lab/nuvem.md`); bucket privado com *block public access*.
3. **Retenção e finalidade:** definir prazo de retenção do histórico bruto e
   agregações (gold) sem granularidade individual para análises de negócio.
4. **Governança do texto livre:** tratar o `text` das reviews como campo
   sensível (varredura de PII antes de expor em camadas analíticas).

## HDFS — blocos e espaço bruto do `events.jsonl` em escala

**Dado medido:** `events.jsonl` (5.000.000 de eventos, seed 42) =
**653.947.457 bytes** (≈ **623,65 MiB** / 653,95 MB decimais).

Parâmetros: bloco de **128 MiB** (`dfs.blocksize = 134.217.728 bytes`, convenção
do HDFS) e **fator de replicação 3**.

**Número de blocos (lógicos):**

```
blocos = ⌈ tamanho_do_arquivo / tamanho_do_bloco ⌉
       = ⌈ 653.947.457 / 134.217.728 ⌉
       = ⌈ 4,872 ⌉
       = 5 blocos
```

O HDFS divide o arquivo em 5 blocos; os 4 primeiros cheios (128 MiB) e o último
parcial (≈ 111,65 MiB). Blocos não são preenchidos com padding — o último ocupa
só o que resta.

**Réplicas físicas e espaço bruto:**

```
réplicas   = blocos × fator_replicação = 5 × 3 = 15 blocos físicos
espaço_bruto = tamanho_do_arquivo × fator_replicação
             = 653.947.457 × 3
             = 1.961.842.371 bytes
             ≈ 1,827 GiB  (1,962 GB decimais)
```

**O que cada parâmetro garante:**

- **Tamanho de bloco (128 MiB):** unidade de distribuição e de paralelismo.
  Blocos grandes reduzem a quantidade de metadados no NameNode e o overhead por
  tarefa (cada bloco ≈ uma tarefa de map), mas blocos grandes demais reduzem o
  paralelismo. 128 MiB é o equilíbrio padrão; para este arquivo rende 5 tarefas
  paralelas de leitura.
- **Fator de replicação (3):** tolerância a falhas e localidade de dados. Cada
  bloco fica em 3 DataNodes distintos (idealmente em racks diferentes), de modo
  que a perda de até 2 réplicas de um bloco não perde dado e o escalonador tem
  mais opções de ler o bloco “perto” do processamento. O custo é **3× de
  espaço bruto** — o trade-off clássico disponibilidade × armazenamento.
