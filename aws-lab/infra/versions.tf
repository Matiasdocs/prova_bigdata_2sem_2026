# Versões fixadas do Terraform e do provider AWS.
#
# O provider aws é fixado em 5.31.0 (exigência do enunciado). O Terraform é
# fixado por faixa compatível. A fixação garante que `plan`/`apply` se comportem
# igual na correção.

terraform {
  required_version = ">= 1.5.0, < 2.0.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "5.31.0"
    }
    null = {
      source  = "hashicorp/null"
      version = ">= 3.2.0"
    }
  }
}

# A região é parametrizada; o Learner Lab exige us-east-1 (padrão da variável).
# As credenciais vêm do ambiente (AWS Details → Show), nunca versionadas.
provider "aws" {
  region = var.regiao
}
