"""Criação centralizada de sessões Spark (local, determinística, offline).

Os estágios ``rdd``, ``sql`` e ``stream`` compartilham a mesma configuração:

* ``master = local[*]`` — roda em uma única máquina, sem cluster nem rede,
  como exige a correção (sem internet, sem credenciais);
* ``spark.sql.shuffle.partitions = 1`` — a amostra é minúscula; reduzir as
  partições de shuffle acelera o start e torna a execução determinística;
* UI desligada e diretório temporário local — evita portas e escrita fora do
  diretório de trabalho.

Reunir isso aqui mantém os estágios enxutos e a configuração testável num lugar.
"""
from __future__ import annotations

import os
import tempfile


def _config_base():
    """Configuração comum a todas as sessões/contextos Spark."""
    from pyspark import SparkConf

    conf = SparkConf()
    conf.setAppName("mercadofacil-prova")
    conf.setMaster("local[*]")
    conf.set("spark.sql.shuffle.partitions", "1")
    conf.set("spark.default.parallelism", "2")
    conf.set("spark.ui.enabled", "false")
    conf.set("spark.ui.showConsoleProgress", "false")
    conf.set("spark.sql.session.timeZone", "UTC")
    # Mantém arquivos temporários do Spark dentro de um diretório local.
    tmp = os.path.join(tempfile.gettempdir(), "spark-mercadofacil")
    os.makedirs(tmp, exist_ok=True)
    conf.set("spark.local.dir", tmp)
    return conf


def criar_session():
    """Cria (ou reaproveita) uma ``SparkSession`` configurada para a prova."""
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.config(conf=_config_base())
        .getOrCreate()
    )


def criar_context():
    """Cria um ``SparkContext`` para a API de baixo nível (RDD)."""
    from pyspark import SparkContext

    sc = SparkContext.getOrCreate(conf=_config_base())
    sc.setLogLevel("ERROR")
    return sc
