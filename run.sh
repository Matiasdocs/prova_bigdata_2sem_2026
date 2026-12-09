#!/usr/bin/env bash
#
# Interface de Execução da Prova Final de Big Data (README seção 3).
#
#   ./run.sh <estagio> --input <caminho_entrada> --output <caminho_saida>
#   ./run.sh api --input <diretorio> [--port <porta>]
#
# - <estagio> é um dos 11 nomes fixos: wordcount, stream, nosql, rdd, sql,
#   ml, nlp, dw, viz, pipeline, api.
# - Código de saída 0 em sucesso; != 0 em qualquer erro.
# - Funciona a partir de qualquer diretório (resolve a raiz pelo caminho do
#   próprio script) e dentro do container, sem internet e sem credenciais AWS.
#
set -euo pipefail

# Raiz do repositório = diretório onde este script está, independentemente do
# diretório de trabalho de onde ele é chamado.
RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# O pacote Python vive em src/; garante que seja importável.
export PYTHONPATH="${RAIZ}/src:${PYTHONPATH:-}"

# Reduz ruído e não determinismo do Python/Spark.
export PYTHONHASHSEED=0
export PYTHONUNBUFFERED=1

# Usa o interpretador do ambiente (python3 do container).
PY="${PYTHON:-python3}"

exec "${PY}" -m mercadofacil.cli "$@"
