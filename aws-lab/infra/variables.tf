# Variáveis do projeto. O que muda por aluno (ARN da LabRole e nome do bucket)
# não tem default e é informado via terraform.tfvars (NÃO versionado).

variable "regiao" {
  description = "Região AWS. O Learner Lab exige us-east-1."
  type        = string
  default     = "us-east-1"

  validation {
    condition     = var.regiao == "us-east-1"
    error_message = "O Learner Lab só aceita us-east-1."
  }
}

variable "lab_role_arn" {
  description = "ARN da LabRole do AWS Academy Learner Lab (usada pelo Glue e pelo crawler)."
  type        = string

  validation {
    condition     = can(regex("^arn:aws:iam::[0-9]{12}:role/", var.lab_role_arn))
    error_message = "lab_role_arn deve ser um ARN de role IAM válido (arn:aws:iam::<conta>:role/...)."
  }
}

variable "bucket_name" {
  description = "Nome global único do bucket S3 do pipeline (raw/silver/gold/quarentena)."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", var.bucket_name))
    error_message = "bucket_name deve seguir as regras de nomenclatura do S3 (minúsculas, 3-63 chars)."
  }
}

variable "glue_database_name" {
  description = "Nome do banco no Glue Data Catalog."
  type        = string
  default     = "mercadofacil_db"
}

variable "glue_job_name" {
  description = "Nome do Glue Job de ETL."
  type        = string
  default     = "mercadofacil-etl"
}

variable "glue_crawler_name" {
  description = "Nome do crawler que cataloga a camada gold."
  type        = string
  default     = "mercadofacil-gold-crawler"
}

variable "glue_worker_type" {
  description = "Tipo de worker do Glue Job (G.1X = 4 vCPU/16GB; G.2X = 8 vCPU/32GB)."
  type        = string
  default     = "G.1X"

  validation {
    condition     = contains(["G.1X", "G.2X"], var.glue_worker_type)
    error_message = "Use G.1X ou G.2X."
  }
}

variable "glue_number_of_workers" {
  description = "Número de workers (DPUs) do Glue Job."
  type        = number
  default     = 2

  validation {
    condition     = var.glue_number_of_workers >= 2
    error_message = "O Glue exige no mínimo 2 workers para glueetl."
  }
}
