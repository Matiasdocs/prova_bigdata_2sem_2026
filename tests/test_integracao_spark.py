"""Testes de integração dos estágios Spark e do pipeline, via ``run.sh``.

Invocam o ``run.sh`` em **subprocesso**, exatamente como a correção automática
faz: cada estágio roda isolado, em seu próprio processo (evita conflito de
múltiplas sessões Spark no mesmo interpretador). Conferem os valores exatos
esperados sobre a amostra determinística (seed 42).

Pulam automaticamente se o PySpark não estiver disponível.
"""
from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from mercadofacil import comum  # noqa: E402

RAIZ = Path(__file__).resolve().parents[1]
RUN = RAIZ / "run.sh"


def _run(estagio, entrada, saida):
    r = subprocess.run(
        [str(RUN), estagio, "--input", str(entrada), "--output", str(saida)],
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert r.returncode == 0, f"{estagio} falhou: {r.stderr[-2000:]}"


def test_rdd_revenue_by_user(amostra, tmp_path):
    saida = tmp_path / "revenue_by_user.csv"
    _run("rdd", amostra / "events.jsonl", saida)
    linhas = comum.ler_csv_dicts(saida)
    d = {l["user_id"]: l["revenue"] for l in linhas}
    assert d["1000"] == "365.40"
    assert d["1038"] == "520.12"
    assert len(linhas) == 6
    assert [int(l["user_id"]) for l in linhas] == sorted(int(l["user_id"]) for l in linhas)


def test_sql_revenue_by_category(amostra, tmp_path):
    saida = tmp_path / "revenue_by_category.csv"
    _run("sql", amostra, saida)
    linhas = comum.ler_csv_dicts(saida)
    d = {l["category"]: l["revenue"] for l in linhas}
    assert d == {"eletronicos": "679.58", "livros": "885.52", "moda": "251.16"}


def test_stream_event_counts(amostra, tmp_path):
    saida = tmp_path / "event_counts.csv"
    _run("stream", amostra / "events.jsonl", saida)
    linhas = comum.ler_csv_dicts(saida)
    d = {l["event_type"]: int(l["count"]) for l in linhas}
    assert d == {"add_to_cart": 14, "purchase": 6, "view": 40}
    assert [l["event_type"] for l in linhas] == sorted(d)


def test_pipeline_summary(amostra, tmp_path):
    saida = tmp_path / "pipeline_summary.json"
    _run("pipeline", amostra, saida)
    resumo = comum.ler_json(saida)
    assert set(resumo.keys()) == {
        "event_counts",
        "products_por_categoria",
        "usuarios_com_receita",
        "categorias_ranqueadas",
        "top_category",
        "ml_accuracy",
        "sentiment_counts",
    }
    assert resumo["top_category"] == "livros"
    assert resumo["usuarios_com_receita"] == 6
    assert resumo["sentiment_counts"] == {"neg": 10, "neu": 3, "pos": 2}
