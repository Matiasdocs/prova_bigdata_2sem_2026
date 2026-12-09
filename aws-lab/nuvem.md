# Nuvem — AWS Academy Learner Lab

Tudo roda no **Learner Lab**, região **us-east-1**, com as credenciais
temporárias e a **LabRole** (AWS Details → Show). Não criamos roles/policies IAM.

## 1. Reprodução (do zero ao destroy)

```bash
# 0) Exportar as credenciais do Learner Lab (AWS Details → Show) no shell.
#    Conferir a identidade (deve ser a sessão da LabRole/voclabs):
aws sts get-caller-identity

# 1) Gerar o dataset em escala (ajuste --volume para testes rápidos primeiro):
python gerar_dados.py --modo escala --seed 42 --volume 100000 --saida aws-lab/data/escala   # teste
# depois o volume completo:
python gerar_dados.py --modo escala --seed 42 --saida aws-lab/data/escala

# 2) Provisionar a infra (bucket, Glue DB/Job/Crawler):
cd aws-lab/infra
cp terraform.tfvars.example terraform.tfvars        # preencher lab_role_arn e bucket_name
terraform init
terraform fmt -check
terraform validate
terraform plan
terraform apply                                     # cria bucket (via CLI), job e crawler

# 3) Enviar o dataset em escala para a camada raw e rodar o pipeline:
cd ../..
aws-lab/scripts/aws_pipeline.sh upload       "$(cd aws-lab/infra && terraform output -raw bucket_name)"
aws-lab/scripts/aws_pipeline.sh run-job      "$(cd aws-lab/infra && terraform output -raw glue_job_name)" \
                                             "$(cd aws-lab/infra && terraform output -raw bucket_name)"
aws-lab/scripts/aws_pipeline.sh run-crawler  "$(cd aws-lab/infra && terraform output -raw glue_crawler_name)"

# 4) Consultar a gold no Athena:
aws-lab/scripts/aws_pipeline.sh athena \
  "$(cd aws-lab/infra && terraform output -raw glue_database_name)" \
  "$(cd aws-lab/infra && terraform output -raw bucket_name)"

# 5) Destruir TUDO (ao fim de CADA sessão de trabalho):
cd aws-lab/infra && terraform destroy
```

Validação **sem AWS** (lógica de silver/gold), usada na avaliação base:

```bash
aws-lab/scripts/run_job_local.sh 2000 /tmp/etl_local
```

## 2. Custo e dimensionamento

### Tipo e número de workers do Glue

Escolha: **G.1X, 2 workers** (padrão), parametrizável. G.1X = 4 vCPU / 16 GB /
1 DPU por worker. Para o volume de teste o job termina em poucos minutos; para o
volume completo (1 TB de eventos) o número de workers deve subir (ver abaixo). O
G.1X é suficiente porque o job é *I/O bound* (ler JSON, escrever Parquet,
agregações simples), sem necessidade da memória extra do G.2X.

### Premissas da estimativa (cenário 1 TB por base)

Cenário do enunciado: **cada base tem 1 TB** (eventos, produtos, reviews,
features) ⇒ **4 TB** na camada raw. Premissas declaradas:

- **Frequência:** o job de ETL roda **1×/dia** (ingestão diária incremental);
  o crawler, 1×/dia; consultas analíticas ao longo do mês.
- **Tempo de processamento:** extrapolado da medição local (job processa o
  dataset pequeno em segundos) para uma vazão conservadora de **~50 GB por
  DPU-hora** em Glue. Processar ~1 TB de eventos ⇒ **~20 DPU-horas/execução**.
- **Compressão silver:** JSON→Parquet+Snappy reduz ~3× ⇒ silver de eventos
  ≈ **0,35 TB**; gold é agregada (≈ 1 GB); quarentena ≈ 2% ≈ 0,02 TB.
- **Retenção:** 1 mês de dados nas camadas (raw 4 TB + silver 0,35 TB + resto).
- **Athena:** **500 consultas/mês**, escaneando em média **100 GB** cada
  (Parquet particionado por data, com *pushdown* de colunas).

### Preços unitários (AWS público, us-east-1, consultado em 2026-12-07)

| Item | Preço | Fonte |
|------|-------|-------|
| S3 Standard (armazenamento) | US$ 0,023 / GB-mês | aws.amazon.com/s3/pricing |
| AWS Glue (ETL Spark) | US$ 0,44 / DPU-hora | aws.amazon.com/glue/pricing |
| AWS Glue Crawler | US$ 0,44 / DPU-hora | aws.amazon.com/glue/pricing |
| Glue Data Catalog | 1º milhão de objetos e de requisições grátis | aws.amazon.com/glue/pricing |
| Amazon Athena | US$ 5,00 / TB escaneado | aws.amazon.com/athena/pricing |

> Preços de lista públicos; no Learner Lab o custo real é abstraído, por isso a
> estimativa é **teórica**. Valores podem mudar após a data de consulta.

### Conta (mensal)

**Armazenamento (S3)** — total ≈ 4 TB + 0,35 TB + 0,02 TB ≈ **4,37 TB ≈ 4.475 GB**

```
4.475 GB × US$ 0,023/GB-mês = US$ 102,93 / mês
```

**Processamento (Glue ETL)** — 20 DPU-horas/execução × 30 execuções/mês

```
20 DPU-h × 30 = 600 DPU-horas
600 × US$ 0,44 = US$ 264,00 / mês
```

**Crawler (Glue)** — ~0,2 DPU-hora/execução × 30

```
0,2 × 30 = 6 DPU-horas
6 × US$ 0,44 = US$ 2,64 / mês
```

**Catálogo (Glue Data Catalog)** — poucas tabelas/partições ⇒ dentro do nível
gratuito ⇒ **US$ 0,00 / mês**.

**Consultas (Athena)** — 500 consultas × 100 GB = 50.000 GB = **50 TB escaneados**

```
50 TB × US$ 5,00/TB = US$ 250,00 / mês
```

**Total estimado ≈ US$ 102,93 + 264,00 + 2,64 + 0,00 + 250,00 ≈ US$ 619,57 / mês**

### Componentes que dominam o custo e como reduzir

- **Dominam:** **Glue ETL (≈ 43%)** e **Athena (≈ 40%)** — ou seja, o
  **processamento**, não o armazenamento.
- **Reduções:**
  - *Athena:* manter a gold/silver em **Parquet particionado por data** e
    projetar só as colunas usadas corta o volume escaneado (ver seção 3);
    compactar arquivos pequenos (evita overhead); usar `CTAS`/views materiais.
  - *Glue:* processamento **incremental** (job bookmarks / só a partição nova em
    vez de reprocessar 1 TB), **Glue Flex** para jobs não urgentes (até ~34% mais
    barato) e ajustar o nº de workers ao SLA.
  - *S3:* *lifecycle* movendo a `raw` antiga para **S3 Glacier/IA** (a raw é
    reprocessável, não precisa de acesso quente).

## 3. Organização física dos dados (comparação no Athena)

Comparo a **mesma tabela de eventos** em duas organizações, para a consulta
“receita por categoria em um dia”:

- **A — JSON, não particionado:** `events.jsonl` inteiro em `raw/`.
- **B — Parquet, particionado por `date_id`:** `silver/events/date_id=YYYYMMDD/`.

| Métrica (Athena) | A: JSON não particionado | B: Parquet particionado |
|------------------|--------------------------|-------------------------|
| Dados escaneados | *[preencher com o console]* — escaneia o arquivo inteiro (~1 TB) | *[preencher]* — só a partição do dia e as colunas `event_type, price, product_id` (~ GB) |
| Tempo da consulta | *[preencher]* — maior | *[preencher]* — muito menor |

As evidências do Athena (`aws-lab/evidencias/`) trazem o valor real de “Data
scanned” e o tempo de cada execução.

**Por que a diferença ocorre:**

- **Formato colunar (Parquet):** o Athena lê **apenas as colunas** da consulta
  (projeção *pushdown*); em JSON (orientado a linha) ele lê e desserializa a
  linha inteira, inclusive campos que a consulta não usa.
- **Particionamento por data:** com `WHERE date_id = ...`, o Athena faz
  **partition pruning** e escaneia só os arquivos daquela partição; sem
  partição, varre a tabela toda.
- Como o Athena **cobra por TB escaneado**, menos bytes lidos = **menos custo e
  menos tempo** — por isso B é ordens de grandeza mais barata que A.

## 4. IAM de menor privilégio (descrição, sem criar nada no Lab)

No Lab usamos a **LabRole** (ampla) por imposição do ambiente. Em **produção**,
uma role equivalente teria permissões mínimas, separadas por função:

- **Ingestão / leitura da raw:**
  - `s3:GetObject`, `s3:ListBucket` **apenas** em `arn:aws:s3:::<bucket>/raw/*`
    (e `ListBucket` no bucket com `Condition` de prefixo `raw/`).
- **Job de ETL (escrita silver/gold/quarentena):**
  - leitura de `raw/` (acima);
  - `s3:PutObject`/`s3:DeleteObject` **apenas** em
    `silver/*`, `gold/*`, `quarentena/*` e `tmp/*`;
  - Glue: `glue:GetTable`, `glue:CreateTable`, `glue:UpdateTable`,
    `glue:GetDatabase` restritos ao banco `mercadofacil_db`;
  - Logs: `logs:CreateLogGroup`, `logs:CreateLogStream`, `logs:PutLogEvents`
    no *log group* do job (`/aws-glue/*`).
- **Crawler:** leitura de `gold/*` e escrita no catálogo (`glue:*Table`,
  `glue:*Partition`) restrita ao banco.
- **Consulta (Athena, analista):**
  - `athena:StartQueryExecution`, `athena:GetQueryResults`;
  - `s3:GetObject`/`ListBucket` em `gold/*` (leitura) e `s3:PutObject` em
    `athena-results/*` (gravar o resultado);
  - `glue:GetTable`/`GetPartitions` (somente leitura do catálogo).

Princípios aplicados: **privilégio mínimo** (cada função só acessa o prefixo de
que precisa), **separação de deveres** (quem ingere ≠ quem consulta) e **escopo
por recurso** (ARNs específicos do bucket/banco, não `*`).

## Contornos por causa das restrições do Learner Lab

- **`aws_s3_bucket` bloqueado por SCP:** bucket criado/removido via AWS CLI num
  `null_resource`/`local-exec` (justificado em `docs/DECISOES.md`).
- **Criação de IAM bloqueada:** Glue e crawler reutilizam a **LabRole** por ARN;
  nenhuma role/policy é criada.
- **Sessão de ~4 h e credenciais temporárias:** rodar primeiro com `--volume`
  pequeno, depois o completo; `terraform destroy` ao fim de cada sessão; nunca
  versionar credenciais/tfvars/estado.
