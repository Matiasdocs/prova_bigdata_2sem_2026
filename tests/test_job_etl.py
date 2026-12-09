"""Testes das regras de silver e das tabelas gold do job de ETL.

Exercitam ``marcar_rejeicoes_eventos`` e ``construir_silver_eventos`` sobre um
conjunto com defeitos conhecidos, conferindo o motivo de cada rejeição, e
validam a receita por categoria da gold. Pulam se o PySpark não existir.
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

# Torna o pacote do job importável.
JOB_DIR = Path(__file__).resolve().parents[1] / "aws-lab" / "job"
if str(JOB_DIR) not in sys.path:
    sys.path.insert(0, str(JOB_DIR))


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    s = (
        SparkSession.builder.appName("test-etl")
        .master("local[1]")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield s
    s.stop()


def _df_eventos_sujos(spark):
    from pyspark.sql.types import (
        DoubleType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    schema = StructType(
        [
            StructField("event_id", StringType()),
            StructField("user_id", LongType()),
            StructField("product_id", LongType()),
            StructField("event_type", StringType()),
            StructField("price", DoubleType()),
            StructField("ts", LongType()),
        ]
    )
    dados = [
        ("evt-1", 1000, 2000, "purchase", 100.0, 1),   # válido
        ("evt-1", 1001, 2000, "purchase", 50.0, 2),    # duplicado
        ("evt-2", 1002, 2001, "clique", 10.0, 3),      # tipo fora do domínio
        ("evt-3", 1003, 2000, "purchase", -5.0, 4),    # preço inválido
        ("evt-4", None, 2001, "view", 20.0, 5),        # campo-chave nulo
        ("evt-5", 1004, 2001, "purchase", 200.0, 6),   # válido
    ]
    return spark.createDataFrame(dados, schema)


def test_marcar_rejeicoes(spark):
    import job_etl

    df = _df_eventos_sujos(spark)
    marcado = job_etl.marcar_rejeicoes_eventos(df)
    motivos = {r["event_id"]: r["motivo_rejeicao"] for r in marcado.collect() if r["motivo_rejeicao"]}
    # evt-1 aparece 2x: a 1ª é válida; a 2ª é rejeitada como duplicada.
    assert motivos["evt-1"] == "event_id_duplicado"
    assert motivos["evt-2"] == "event_type_fora_do_dominio"
    assert motivos["evt-3"] == "preco_invalido"
    assert motivos["evt-4"] == "campo_chave_nulo"
    assert set(motivos.keys()) == {"evt-1", "evt-2", "evt-3", "evt-4"}
    # A 1ª ocorrência de evt-1 permanece válida (motivo nulo).
    validos = [r for r in marcado.collect() if r["motivo_rejeicao"] is None]
    assert any(r["event_id"] == "evt-1" for r in validos)


def test_silver_e_quarentena(spark):
    import job_etl

    df = _df_eventos_sujos(spark)
    silver, quarentena = job_etl.construir_silver_eventos(df)
    assert silver.count() == 2          # evt-1 (1ª) e evt-5
    assert quarentena.count() == 4      # as 4 linhas com defeito
    ids_silver = {r["event_id"] for r in silver.collect()}
    assert ids_silver == {"evt-1", "evt-5"}


def test_gold_receita_por_categoria(spark):
    import job_etl
    from pyspark.sql.types import (
        DoubleType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    df = _df_eventos_sujos(spark)
    silver, _ = job_etl.construir_silver_eventos(df)
    prod_schema = StructType(
        [
            StructField("product_id", LongType()),
            StructField("category", StringType()),
            StructField("brand", StringType()),
            StructField("price", DoubleType()),
            StructField("title", StringType()),
        ]
    )
    produtos = spark.createDataFrame(
        [(2000, "eletronicos", "acme", 100.0, "x"), (2001, "livros", "globex", 30.0, "y")],
        prod_schema,
    )
    receita = {r["category"]: r["revenue"] for r in job_etl.gold_receita_por_categoria(silver, produtos).collect()}
    # evt-1 (eletronicos, 100) e evt-5 (livros, 200) são as compras válidas.
    assert receita == {"eletronicos": 100.0, "livros": 200.0}
