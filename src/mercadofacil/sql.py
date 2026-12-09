"""Estágio ``sql`` — receita por categoria com Spark SQL / DataFrames.

Tema da disciplina: **Spark SQL e DataFrames** (API estruturada).

Contrato (README seção 4):

* Entrada: **diretório** contendo ``events.parquet`` e ``products.parquet``.
* Saída: ``revenue_by_category.csv`` com cabeçalho ``category,revenue``.
* ``revenue`` = soma de ``events.price`` dos eventos ``purchase``, juntando
  eventos e produtos por ``product_id`` e agrupando por ``products.category``,
  com 2 casas decimais.
* Ordenação por ``category`` crescente.

Requisito de competência: usa a API **estruturada** do Spark (DataFrames +
*views* temporárias) e expressa a agregação em **SQL** (``spark.sql(...)``).
"""
from __future__ import annotations

from pathlib import Path

from . import comum, spark_util


def executar(input_path: str | Path, output_path: str | Path) -> Path:
    """Executa o estágio ``sql`` e grava ``revenue_by_category.csv``."""
    entrada = Path(input_path)
    if entrada.is_dir():
        events_path = entrada / "events.parquet"
        products_path = entrada / "products.parquet"
    else:
        # Permite apontar diretamente para a pasta pai de um dos parquets.
        events_path = entrada.parent / "events.parquet"
        products_path = entrada.parent / "products.parquet"
    if not events_path.exists() or not products_path.exists():
        raise FileNotFoundError(
            f"esperado events.parquet e products.parquet em {entrada}"
        )

    spark = spark_util.criar_session()
    try:
        eventos = spark.read.parquet(str(events_path))
        produtos = spark.read.parquet(str(products_path))
        eventos.createOrReplaceTempView("events")
        produtos.createOrReplaceTempView("products")

        # Agregação expressa em SQL sobre a API estruturada.
        consulta = """
            SELECT p.category AS category,
                   SUM(e.price) AS revenue
            FROM events e
            JOIN products p ON e.product_id = p.product_id
            WHERE e.event_type = 'purchase'
            GROUP BY p.category
            ORDER BY p.category ASC
        """
        resultado = spark.sql(consulta).collect()
    finally:
        spark.stop()

    linhas = [(row["category"], comum.duas_casas(row["revenue"])) for row in resultado]
    return comum.escrever_csv(output_path, ["category", "revenue"], linhas)
