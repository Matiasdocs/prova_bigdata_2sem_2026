"""Estágio ``pipeline`` — orquestração integrada dos estágios anteriores.

Tema da disciplina: **Análise e pipeline integrado**.

Contrato (README seção 4):

* Entrada: **diretório bruto** com todos os arquivos da amostra.
* Executa internamente os estágios anteriores e grava ``pipeline_summary.json``
  com exatamente estas chaves:

  | Chave                    | Valor                                               |
  |--------------------------|-----------------------------------------------------|
  | ``event_counts``         | ``{event_type: count}`` (estágio ``stream``)        |
  | ``products_por_categoria``| objeto do estágio ``nosql``                        |
  | ``usuarios_com_receita`` | inteiro: nº de linhas de ``revenue_by_user.csv``    |
  | ``categorias_ranqueadas``| lista de categorias em ordem de ``rank`` (``dw``)   |
  | ``top_category``         | categoria de ``rank`` 1                             |
  | ``ml_accuracy``          | float do estágio ``ml``                             |
  | ``sentiment_counts``     | ``{"neg": n, "neu": n, "pos": n}`` (sempre 3 chaves)|

Reaproveita as funções ``executar`` de cada estágio, gravando as saídas
intermediárias num diretório temporário — garantindo que o resumo use
exatamente a mesma lógica avaliada estágio a estágio.
"""
from __future__ import annotations

import json
import tempfile
from pathlib import Path

from . import comum, dw, ml, nlp, nosql, rdd, sql, stream


def _carregar_event_counts(caminho: Path) -> dict[str, int]:
    linhas = comum.ler_csv_dicts(caminho)
    return {l["event_type"]: int(l["count"]) for l in linhas}


def _carregar_sentiment_counts(caminho: Path) -> dict[str, int]:
    """Conta os sentimentos do ``sentiment.csv``, sempre com as 3 chaves."""
    contagem = {"neg": 0, "neu": 0, "pos": 0}
    for linha in comum.ler_csv_dicts(caminho):
        contagem[linha["sentiment"]] = contagem.get(linha["sentiment"], 0) + 1
    return contagem


def executar(input_path: str | Path, output_path: str | Path) -> Path:
    """Executa todos os estágios e grava ``pipeline_summary.json``."""
    bruto = Path(input_path)
    if not bruto.is_dir():
        raise NotADirectoryError(f"pipeline espera um diretório bruto: {bruto}")

    with tempfile.TemporaryDirectory(prefix="pipeline-") as tmp:
        t = Path(tmp)

        # stream -> event_counts.csv
        stream.executar(bruto / "events.jsonl", t / "event_counts.csv")
        # nosql -> catalog_query.json
        nosql.executar(bruto / "products.json", t / "catalog_query.json")
        # rdd -> revenue_by_user.csv
        rdd.executar(bruto / "events.jsonl", t / "revenue_by_user.csv")
        # sql -> revenue_by_category.csv (lê o diretório bruto com os parquets)
        sql.executar(bruto, t / "revenue_by_category.csv")
        # dw -> top_categories.csv
        dw.executar(t / "revenue_by_category.csv", t / "top_categories.csv")
        # ml -> ml_metrics.json
        ml.executar(bruto / "features.parquet", t / "ml_metrics.json")
        # nlp -> sentiment.csv
        nlp.executar(bruto / "reviews.jsonl", t / "sentiment.csv")

        event_counts = _carregar_event_counts(t / "event_counts.csv")
        products_por_categoria = comum.ler_json(t / "catalog_query.json")
        usuarios_com_receita = len(comum.ler_csv_dicts(t / "revenue_by_user.csv"))

        top_linhas = comum.ler_csv_dicts(t / "top_categories.csv")
        top_linhas.sort(key=lambda l: int(l["rank"]))
        categorias_ranqueadas = [l["category"] for l in top_linhas]
        top_category = categorias_ranqueadas[0] if categorias_ranqueadas else None

        ml_accuracy = comum.ler_json(t / "ml_metrics.json")["accuracy"]
        sentiment_counts = _carregar_sentiment_counts(t / "sentiment.csv")

    resumo = {
        "event_counts": event_counts,
        "products_por_categoria": products_por_categoria,
        "usuarios_com_receita": usuarios_com_receita,
        "categorias_ranqueadas": categorias_ranqueadas,
        "top_category": top_category,
        "ml_accuracy": ml_accuracy,
        "sentiment_counts": sentiment_counts,
    }
    return comum.escrever_json(output_path, resumo)
