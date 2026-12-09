# Infraestrutura do pipeline MercadoFacil no AWS Academy Learner Lab.
#
# Restrição do Learner Lab: o recurso nativo `aws_s3_bucket` é bloqueado por uma
# SCP. A alternativa adotada é criar/remover o bucket de forma imperativa, via
# AWS CLI, dentro de um `null_resource` com provisioners `local-exec`. A
# justificativa e os trade-offs estão em `aws-lab/nuvem.md`.
#
# Não criamos roles nem policies IAM (bloqueado no Lab): o Glue e o crawler
# reutilizam a `LabRole` por ARN (variável `lab_role_arn`).

locals {
  bucket_uri = "s3://${var.bucket_name}"
  script_key = "scripts/job_etl.py"
}

# ---------------------------------------------------------------------------
# Bucket S3 — criado via CLI (contorna a SCP que bloqueia aws_s3_bucket).
# É esvaziado e removido no destroy (`aws s3 rb --force`).
# ---------------------------------------------------------------------------
resource "null_resource" "bucket" {
  triggers = {
    bucket_name = var.bucket_name
    regiao      = var.regiao
  }

  # Criação do bucket privado (us-east-1 não exige LocationConstraint).
  provisioner "local-exec" {
    command = "aws s3api create-bucket --bucket ${var.bucket_name} --region ${var.regiao}"
  }

  # Reforça o bloqueio de acesso público (bucket privado).
  provisioner "local-exec" {
    command = "aws s3api put-public-access-block --bucket ${var.bucket_name} --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true"
  }

  # Destroy: esvazia e remove o bucket (exigência do enunciado).
  provisioner "local-exec" {
    when    = destroy
    command = "aws s3 rb s3://${self.triggers.bucket_name} --force"
  }
}

# ---------------------------------------------------------------------------
# Script do Glue Job enviado ao S3 (PutObject não é bloqueado pela SCP).
# Fallback via CLI documentado em nuvem.md caso PutObject também seja restrito.
# ---------------------------------------------------------------------------
resource "aws_s3_object" "job_script" {
  bucket = var.bucket_name
  key    = local.script_key
  source = "${path.module}/../job/job_etl.py"
  etag   = filemd5("${path.module}/../job/job_etl.py")

  depends_on = [null_resource.bucket]
}

# ---------------------------------------------------------------------------
# Glue Data Catalog — banco de dados.
# ---------------------------------------------------------------------------
resource "aws_glue_catalog_database" "db" {
  name = var.glue_database_name
}

# ---------------------------------------------------------------------------
# Glue Job (glueetl, Glue 4.0) — reutiliza a LabRole por ARN.
# ---------------------------------------------------------------------------
resource "aws_glue_job" "etl" {
  name              = var.glue_job_name
  role_arn          = var.lab_role_arn
  glue_version      = "4.0"
  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_number_of_workers

  command {
    name            = "glueetl"
    script_location = "${local.bucket_uri}/${local.script_key}"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--bucket"                           = var.bucket_name
    "--regiao"                           = var.regiao
    "--TempDir"                          = "${local.bucket_uri}/tmp/"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--job-bookmark-option"              = "job-bookmark-disable"
  }

  execution_property {
    max_concurrent_runs = 1
  }

  depends_on = [aws_s3_object.job_script, null_resource.bucket]
}

# ---------------------------------------------------------------------------
# Crawler apontando para a camada gold (cataloga as tabelas de negócio).
# ---------------------------------------------------------------------------
resource "aws_glue_crawler" "gold" {
  name          = var.glue_crawler_name
  role          = var.lab_role_arn
  database_name = aws_glue_catalog_database.db.name

  s3_target {
    path = "${local.bucket_uri}/gold/"
  }

  # Mantém o catálogo em dia a cada execução.
  schema_change_policy {
    delete_behavior = "DEPRECATE_IN_DATABASE"
    update_behavior = "UPDATE_IN_DATABASE"
  }

  depends_on = [null_resource.bucket]
}
