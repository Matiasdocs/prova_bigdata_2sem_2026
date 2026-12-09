#!/usr/bin/env bash
#
# Orquestra a execução do pipeline no AWS Academy Learner Lab, passo a passo.
# Pré-requisitos: credenciais do Learner Lab exportadas (AWS Details → Show),
# Terraform já aplicado (aws-lab/infra) e o dataset em escala gerado.
#
# Uso (cada etapa é um subcomando; rode na ordem):
#   aws-lab/scripts/aws_pipeline.sh gerar        [VOLUME]
#   aws-lab/scripts/aws_pipeline.sh upload        BUCKET
#   aws-lab/scripts/aws_pipeline.sh run-job       JOB_NAME BUCKET
#   aws-lab/scripts/aws_pipeline.sh run-crawler   CRAWLER_NAME
#   aws-lab/scripts/aws_pipeline.sh athena        DATABASE BUCKET
#
# A região é sempre us-east-1 (Learner Lab).
set -euo pipefail

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
REGIAO="us-east-1"
CMD="${1:-}"; shift || true

case "${CMD}" in
  gerar)
    VOLUME="${1:-5000000}"
    echo "Gerando dataset em escala (volume=${VOLUME}) ..."
    python3 "${RAIZ}/gerar_dados.py" --modo escala --seed 42 --volume "${VOLUME}" \
      --saida "${RAIZ}/aws-lab/data/escala"
    ;;

  upload)
    BUCKET="${1:?informe o BUCKET}"
    echo "Enviando dataset em escala para s3://${BUCKET}/raw/ ..."
    aws s3 cp "${RAIZ}/aws-lab/data/escala/events.parquet"   "s3://${BUCKET}/raw/events.parquet"   --region "${REGIAO}"
    aws s3 cp "${RAIZ}/aws-lab/data/escala/products.parquet" "s3://${BUCKET}/raw/products.parquet" --region "${REGIAO}"
    aws s3 cp "${RAIZ}/aws-lab/data/escala/reviews.jsonl"    "s3://${BUCKET}/raw/reviews.jsonl"    --region "${REGIAO}"
    aws s3 cp "${RAIZ}/aws-lab/data/escala/features.parquet" "s3://${BUCKET}/raw/features.parquet" --region "${REGIAO}"
    echo "Conteúdo de raw/ (com tamanho total):"
    aws s3 ls "s3://${BUCKET}/raw/" --recursive --summarize --human-readable --region "${REGIAO}"
    ;;

  run-job)
    JOB_NAME="${1:?informe o JOB_NAME}"
    BUCKET="${2:?informe o BUCKET}"
    echo "Disparando o Glue Job ${JOB_NAME} ..."
    RUN_ID=$(aws glue start-job-run --job-name "${JOB_NAME}" \
      --arguments "--bucket=${BUCKET},--regiao=${REGIAO}" \
      --region "${REGIAO}" --query 'JobRunId' --output text)
    echo "JobRunId=${RUN_ID}. Aguardando SUCCEEDED ..."
    while true; do
      ST=$(aws glue get-job-run --job-name "${JOB_NAME}" --run-id "${RUN_ID}" \
        --region "${REGIAO}" --query 'JobRun.JobRunState' --output text)
      echo "  estado: ${ST}"
      case "${ST}" in
        SUCCEEDED) echo "Job concluído."; break ;;
        FAILED|ERROR|TIMEOUT|STOPPED) echo "Job terminou em ${ST}."; exit 1 ;;
      esac
      sleep 20
    done
    ;;

  run-crawler)
    CRAWLER_NAME="${1:?informe o CRAWLER_NAME}"
    echo "Disparando o crawler ${CRAWLER_NAME} ..."
    aws glue start-crawler --name "${CRAWLER_NAME}" --region "${REGIAO}" || true
    while true; do
      ST=$(aws glue get-crawler --name "${CRAWLER_NAME}" --region "${REGIAO}" \
        --query 'Crawler.State' --output text)
      echo "  estado: ${ST}"
      [ "${ST}" = "READY" ] && { echo "Crawler concluído."; break; }
      sleep 20
    done
    ;;

  athena)
    DATABASE="${1:?informe o DATABASE}"
    BUCKET="${2:?informe o BUCKET}"
    OUT="s3://${BUCKET}/athena-results/"
    echo "Consultando a gold (revenue_by_category) no Athena ..."
    QID=$(aws athena start-query-execution \
      --query-string "SELECT category, revenue FROM ${DATABASE}.revenue_by_category ORDER BY revenue DESC;" \
      --result-configuration "OutputLocation=${OUT}" \
      --region "${REGIAO}" --query 'QueryExecutionId' --output text)
    echo "QueryExecutionId=${QID}. Aguardando ..."
    while true; do
      ST=$(aws athena get-query-execution --query-execution-id "${QID}" \
        --region "${REGIAO}" --query 'QueryExecution.Status.State' --output text)
      echo "  estado: ${ST}"
      case "${ST}" in
        SUCCEEDED) break ;;
        FAILED|CANCELLED) echo "Consulta terminou em ${ST}."; exit 1 ;;
      esac
      sleep 5
    done
    aws athena get-query-results --query-execution-id "${QID}" \
      --region "${REGIAO}" --output table
    ;;

  *)
    echo "Subcomando inválido. Veja o cabeçalho deste script." >&2
    exit 2
    ;;
esac
