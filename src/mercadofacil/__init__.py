"""Pacote da solução da Prova Final de Big Data — MercadoFacil.

Cada estágio do pipeline vive em um módulo próprio (``wordcount``, ``stream``,
``nosql``, ``rdd``, ``sql``, ``ml``, ``nlp``, ``dw``, ``viz``, ``pipeline``,
``api``). O módulo :mod:`mercadofacil.comum` concentra as utilidades de
entrada/saída que garantem o formato exato exigido pela correção automática
(CSV UTF-8 com cabeçalho e ``\\n``, JSON com chaves ordenadas, 2 casas decimais).

O ponto de entrada de linha de comando é :mod:`mercadofacil.cli`, acionado pelo
``run.sh`` na raiz do repositório.
"""

__all__ = [
    "comum",
    "wordcount",
    "stream",
    "nosql",
    "rdd",
    "sql",
    "ml",
    "nlp",
    "dw",
    "viz",
    "pipeline",
    "api",
    "cli",
]

__version__ = "1.0.0"
