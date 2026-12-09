# Saídas da infraestrutura (o enunciado exige ao menos 3).

output "bucket_name" {
  description = "Nome do bucket S3 do pipeline."
  value       = var.bucket_name
}

output "raw_s3_path" {
  description = "Prefixo da camada raw (destino do upload do dataset em escala)."
  value       = "${local.bucket_uri}/raw/"
}

output "gold_s3_path" {
  description = "Prefixo da camada gold (alvo do crawler e das consultas no Athena)."
  value       = "${local.bucket_uri}/gold/"
}

output "glue_job_name" {
  description = "Nome do Glue Job de ETL (para start-job-run)."
  value       = aws_glue_job.etl.name
}

output "glue_database_name" {
  description = "Banco no Glue Data Catalog (consultado no Athena)."
  value       = aws_glue_catalog_database.db.name
}

output "glue_crawler_name" {
  description = "Nome do crawler da camada gold."
  value       = aws_glue_crawler.gold.name
}
