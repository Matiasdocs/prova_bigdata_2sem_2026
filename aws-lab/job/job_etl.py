
"""Job de ETL da MercadoFacil — camadas raw → silver → gold.

Roda em dois modos:
- --modo glue: execução no AWS Glue.
- --modo local: execução local com Spark.
"""
from __future__ import annotations

import argparse
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

EVENT_TYPES_VALIDOS = ("view", "add_to_cart", "purchase")

SCHEMA_EVENTS = StructType([
    StructField("event_id", StringType(), True),
    StructField("user_id", LongType(), True),
    StructField("product_id", LongType(), True),
    StructField("event_type", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("ts", LongType(), True),
])

SCHEMA_PRODUCTS = StructType([
    StructField("product_id", LongType(), True),
    StructField("category", StringType(), True),
    StructField("brand", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("title", StringType(), True),
])


# ---------------------------------------------------------------------------
# SILVER — tipagem, validação e quarentena
# ---------------------------------------------------------------------------

def marcar_rejeicoes_eventos(df: DataFrame) -> DataFrame:
    """Adiciona motivo_rejeicao (NULL = registro válido)."""
    from pyspark.sql.window import Window

    janela = Window.partitionBy("event_id").orderBy("ts")
    df = df.withColumn("_rn", F.row_number().over(janela))

    motivo = (
        F.when(
            F.col("event_id").isNull()
            | F.col("user_id").isNull()
            | F.col("product_id").isNull()
            | F.col("event_type").isNull()
            | F.col("price").isNull(),
            F.lit("campo_chave_nulo"),
        )
        .when(
            ~F.col("event_type").isin(list(EVENT_TYPES_VALIDOS)),
            F.lit("event_type_fora_do_dominio"),
        )
        .when(
            F.col("price").isNull()
            | F.isnan(F.col("price"))
            | (F.col("price") <= 0),
            F.lit("preco_invalido"),
        )
        .when(
            F.col("_rn") > 1,
            F.lit("event_id_duplicado"),
        )
        .otherwise(F.lit(None))
    )

    return df.withColumn("motivo_rejeicao", motivo).drop("_rn")


def construir_silver_eventos(
    df_raw: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Separa eventos válidos dos rejeitados."""
    marcado = marcar_rejeicoes_eventos(df_raw)

    validos = (
        marcado
        .filter(F.col("motivo_rejeicao").isNull())
        .drop("motivo_rejeicao")
    )

    rejeitados = marcado.filter(
        F.col("motivo_rejeicao").isNotNull()
    )

    return validos, rejeitados


# ---------------------------------------------------------------------------
# GOLD — tabelas de negócio
# ---------------------------------------------------------------------------

def gold_receita_por_categoria(
    eventos_silver: DataFrame,
    produtos: DataFrame,
) -> DataFrame:
    """Calcula receita por categoria."""
    compras = eventos_silver.filter(
        F.col("event_type") == "purchase"
    )

    juncao = compras.join(
        produtos.select("product_id", "category"),
        on="product_id",
        how="inner",
    )

    return (
        juncao.groupBy("category")
        .agg(
            F.round(F.sum("price"), 2).alias("revenue")
        )
        .orderBy("category")
    )


def gold_funil_por_categoria(
    eventos_silver: DataFrame,
    produtos: DataFrame,
) -> DataFrame:
    """Calcula funil de conversão por categoria."""
    juncao = eventos_silver.join(
        produtos.select("product_id", "category"),
        on="product_id",
        how="inner",
    )

    agregado = juncao.groupBy("category").agg(
        F.sum(
            F.when(F.col("event_type") == "view", 1).otherwise(0)
        ).alias("views"),

        F.sum(
            F.when(
                F.col("event_type") == "add_to_cart", 1
            ).otherwise(0)
        ).alias("add_to_carts"),

        F.sum(
            F.when(
                F.col("event_type") == "purchase", 1
            ).otherwise(0)
        ).alias("purchases"),
    )

    return agregado.withColumn(
        "taxa_conversao",
        F.round(
            F.when(
                F.col("views") > 0,
                F.col("purchases") / F.col("views"),
            ).otherwise(F.lit(0.0)),
            4,
        ),
    ).orderBy("category")


# ---------------------------------------------------------------------------
# LEITURA E ESCRITA
# ---------------------------------------------------------------------------

def _ler_eventos(
    spark: SparkSession,
    caminho: str,
) -> DataFrame:
    """Lê eventos JSON ou Parquet."""
    if (
        caminho.endswith(".parquet")
        or caminho.rstrip("/").endswith("parquet")
    ):
        return spark.read.schema(SCHEMA_EVENTS).parquet(caminho)

    return spark.read.schema(SCHEMA_EVENTS).json(caminho)


def _ler_produtos(
    spark: SparkSession,
    caminho: str,
) -> DataFrame:
    """Lê produtos JSON ou Parquet."""
    if caminho.endswith(".json"):
        return (
            spark.read.schema(SCHEMA_PRODUCTS)
            .option("multiLine", True)
            .json(caminho)
        )

    return spark.read.schema(SCHEMA_PRODUCTS).parquet(caminho)


def executar_etl(
    spark: SparkSession,
    eventos_raw: str,
    produtos_raw: str,
    saida_silver: str,
    saida_gold: str,
    saida_quarentena: str,
) -> dict:
    """Executa o ETL completo."""
    eventos = _ler_eventos(spark, eventos_raw)
    produtos = _ler_produtos(spark, produtos_raw)

    silver, quarentena = construir_silver_eventos(eventos)

    silver.write.mode("overwrite").parquet(
        f"{saida_silver}/events"
    )

    quarentena.write.mode("overwrite").parquet(
        f"{saida_quarentena}/events"
    )

    receita = gold_receita_por_categoria(silver, produtos)
    funil = gold_funil_por_categoria(silver, produtos)

    receita.write.mode("overwrite").parquet(
        f"{saida_gold}/revenue_by_category"
    )

    funil.write.mode("overwrite").parquet(
        f"{saida_gold}/funil_by_category"
    )

    return {
        "eventos_lidos": eventos.count(),
        "eventos_silver": silver.count(),
        "eventos_quarentena": quarentena.count(),
        "linhas_receita": receita.count(),
        "linhas_funil": funil.count(),
    }


# ---------------------------------------------------------------------------
# EXECUÇÃO LOCAL
# ---------------------------------------------------------------------------

def _rodar_local(argv) -> int:
    parser = argparse.ArgumentParser(
        description="ETL MercadoFacil — modo local (sem AWS)."
    )

    parser.add_argument(
        "--eventos",
        required=True,
        help="events.jsonl ou .parquet (raw)",
    )

    parser.add_argument(
        "--produtos",
        required=True,
        help="products.json ou .parquet (raw)",
    )

    parser.add_argument(
        "--saida",
        required=True,
        help="diretório base de saída",
    )

    args, _ = parser.parse_known_args(argv)

    spark = (
        SparkSession.builder
        .appName("mercadofacil-etl-local")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    try:
        base = args.saida.rstrip("/")

        contagens = executar_etl(
            spark,
            eventos_raw=args.eventos,
            produtos_raw=args.produtos,
            saida_silver=f"{base}/silver",
            saida_gold=f"{base}/gold",
            saida_quarentena=f"{base}/quarentena",
        )

        print("[etl-local] contagens:", contagens)

    finally:
        spark.stop()

    return 0


# ---------------------------------------------------------------------------
# EXECUÇÃO AWS GLUE
# ---------------------------------------------------------------------------

def _rodar_glue(argv) -> int:
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    args = getResolvedOptions(
        sys.argv,
        ["JOB_NAME", "bucket", "regiao"],
    )

    sc = SparkContext()
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session

    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    bucket = args["bucket"]
    base = f"s3://{bucket}"

    contagens = executar_etl(
        spark,
        eventos_raw=f"{base}/raw/events.parquet",
        produtos_raw=f"{base}/raw/products.parquet",
        saida_silver=f"{base}/silver",
        saida_gold=f"{base}/gold",
        saida_quarentena=f"{base}/quarentena",
    )

    print("[etl-glue] contagens:", contagens)

    job.commit()

    return 0


# ---------------------------------------------------------------------------
# ENTRYPOINT
# ---------------------------------------------------------------------------

def _detectar_modo(argv: list[str]) -> str:
    """Detecta se a execução é local ou no Glue."""
    if "--modo" in argv:
        return argv[argv.index("--modo") + 1]

    if any("JOB_NAME" in a for a in argv):
        return "glue"

    return "local"


def main(argv=None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)

    modo = _detectar_modo(argv)

    if "--modo" in argv:
        i = argv.index("--modo")
        del argv[i:i + 2]

    return (
        _rodar_local(argv)
        if modo == "local"
        else _rodar_glue(argv)
    )


# ---------------------------------------------------------------------------
# FINALIZAÇÃO — CORREÇÃO DO SYSTEMEXIT
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    codigo_saida = main()

    if codigo_saida != 0:
        raise SystemExit(codigo_saida)
