"""Estágio ``stream`` — contagem de eventos por tipo, consumidos em **fluxo**.

Tema da disciplina: **Kafka e Spark Streaming**.

Contrato (README seção 4):

* Entrada: ``events.jsonl``. Saída: ``event_counts.csv`` com cabeçalho
  ``event_type,count``.
* Contagem total de eventos por ``event_type``, ordenada por ``event_type``
  crescente.
* A saída final é o resultado acumulado **depois de consumir todo o arquivo**.

Requisito de competência: os eventos são consumidos como **fluxo, não como
lote**, com **Spark Structured Streaming**. A fonte é um diretório monitorado
(como um tópico Kafka ou um *landing dir*); o gatilho ``availableNow`` processa
os microlotes disponíveis e encerra, deixando o estado acumulado — o padrão de
"stream até drenar a fonte". A agregação ``groupBy(event_type).count()`` é
mantida como estado de streaming entre os microlotes.
"""
from __future__ import annotations

import shutil
import tempfile
from pathlib import Path

from . import comum


def _schema_eventos():
    """Schema fixo dos eventos (evita inferência não determinística no stream)."""
    from pyspark.sql.types import (
        LongType,
        StringType,
        StructField,
        StructType,
    )

    return StructType(
        [
            StructField("event_id", StringType(), True),
            StructField("user_id", LongType(), True),
            StructField("product_id", LongType(), True),
            StructField("event_type", StringType(), True),
            StructField("price", StringType(), True),  # irrelevante para a contagem
            StructField("ts", LongType(), True),
        ]
    )


def executar(input_path: str | Path, output_path: str | Path) -> Path:
    """Executa o estágio ``stream`` e grava ``event_counts.csv``."""
    from . import spark_util

    entrada = comum.resolver_entrada(input_path, ["events.jsonl"])

    # A fonte de streaming de arquivos do Spark lê um DIRETÓRIO. Preparamos um
    # diretório temporário contendo apenas o arquivo de eventos — ele faz o
    # papel do tópico/landing dir de onde o fluxo é consumido.
    landing = Path(tempfile.mkdtemp(prefix="stream-source-"))
    try:
        shutil.copy(str(entrada), str(landing / "events.jsonl"))

        spark = spark_util.criar_session()
        try:
            fluxo = (
                spark.readStream
                .schema(_schema_eventos())
                .json(str(landing))
            )
            # Agregação com estado mantido entre microlotes.
            agregado = fluxo.groupBy("event_type").count()

            consulta = (
                agregado.writeStream
                .outputMode("complete")
                .format("memory")
                .queryName("event_counts")
                .trigger(availableNow=True)   # processa o disponível e encerra
                .start()
            )
            consulta.awaitTermination()

            # Resultado acumulado após drenar a fonte.
            linhas = spark.sql(
                "SELECT event_type, count FROM event_counts ORDER BY event_type ASC"
            ).collect()
            resultado = [(r["event_type"], int(r["count"])) for r in linhas]
        finally:
            spark.stop()
    finally:
        shutil.rmtree(landing, ignore_errors=True)

    return comum.escrever_csv(output_path, ["event_type", "count"], resultado)
