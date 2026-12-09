"""Estágio ``rdd`` — receita por usuário com a API RDD do Spark.

Tema da disciplina: **Spark RDD** (API de mais baixo nível).

Contrato (README seção 4):

* Entrada: ``events.jsonl``. Saída: ``revenue_by_user.csv`` com cabeçalho
  ``user_id,revenue``.
* ``revenue`` = soma de ``price`` dos eventos ``purchase`` de cada usuário,
  com 2 casas decimais.
* Somente usuários com ao menos uma compra.
* Ordenação por ``user_id`` crescente (numérica).

Requisito de competência: usa a **API de mais baixo nível** do Spark
(``RDD``), com transformações e ações **explícitas** (``map``, ``filter``,
``reduceByKey``, ``sortByKey``, ``collect``). A API estruturada (DataFrame/SQL)
**não** é usada aqui — ela é o tema do estágio ``sql``.
"""
from __future__ import annotations

import json
from pathlib import Path

from . import comum, spark_util


def _parse_evento(linha: str):
    """Converte uma linha JSONL em ``(user_id, price, event_type)``.

    Função de módulo (serializável) aplicada em cada partição do RDD.
    """
    obj = json.loads(linha)
    return (int(obj["user_id"]), float(obj["price"]), obj["event_type"])


def executar(input_path: str | Path, output_path: str | Path) -> Path:
    """Executa o estágio ``rdd`` e grava ``revenue_by_user.csv``."""
    entrada = comum.resolver_entrada(input_path, ["events.jsonl"])
    sc = spark_util.criar_context()
    try:
        # Ação/transformações explícitas sobre o RDD (baixo nível):
        linhas = sc.textFile(str(entrada))                       # RDD[str]
        eventos = linhas.map(_parse_evento)                      # map
        compras = eventos.filter(lambda t: t[2] == "purchase")   # filter
        por_usuario = (
            compras
            .map(lambda t: (t[0], t[1]))                         # (user_id, price)
            .reduceByKey(lambda a, b: a + b)                     # reduce por chave
            .sortByKey(ascending=True)                           # ordena por user_id
        )
        resultado = por_usuario.collect()                        # ação
    finally:
        sc.stop()

    linhas_csv = [(user_id, comum.duas_casas(revenue)) for user_id, revenue in resultado]
    return comum.escrever_csv(output_path, ["user_id", "revenue"], linhas_csv)
