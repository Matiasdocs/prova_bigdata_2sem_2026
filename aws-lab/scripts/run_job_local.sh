#!/usr/bin/env bash
#
# Executa o job de ETL LOCALMENTE (sem AWS), sobre um volume pequeno.
# Serve para avaliar a lógica de silver (com quarentena) e gold sem depender
# do Learner Lab — critério "Base: job executado localmente" da Parte B.
#
# Uso:
#   aws-lab/scripts/run_job_local.sh [VOLUME] [SAIDA]
#
# Exemplo:
#   aws-lab/scripts/run_job_local.sh 2000 /tmp/etl_local
#
set -euo pipefail

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
VOLUME="${1:-2000}"
SAIDA="${2:-/tmp/etl_local}"
DADOS="${RAIZ}/aws-lab/data/escala_local"

export PYTHONHASHSEED=0
PY="${PYTHON:-python3}"

echo "[1/2] Gerando dataset de volume ${VOLUME} em ${DADOS} ..."
"${PY}" "${RAIZ}/gerar_dados.py" --modo escala --seed 42 --volume "${VOLUME}" --saida "${DADOS}"

echo "[2/2] Rodando o job de ETL (modo local) ..."
rm -rf "${SAIDA}"
"${PY}" "${RAIZ}/aws-lab/job/job_etl.py" \
  --modo local \
  --eventos "${DADOS}/events.parquet" \
  --produtos "${DADOS}/products.parquet" \
  --saida "${SAIDA}"

echo
echo "Saída gravada em ${SAIDA}:"
find "${SAIDA}" -name '*.parquet' | sed "s#${SAIDA}/##" | sort
