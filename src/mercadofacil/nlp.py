"""Estágio ``nlp`` — análise de sentimento por léxico.

Tema da disciplina: **NLP**.

Contrato (README seção 4):

* Entrada: ``reviews.jsonl``. Saída: ``sentiment.csv`` com cabeçalho
  ``review_id,tokens,sentiment``.
* ``tokens`` = quantidade de tokens de ``text``, separando por espaço em branco.
* ``sentiment`` por léxico: conte tokens positivos e negativos. Mais positivos
  → ``pos``; mais negativos → ``neg``; empate (inclusive 0 a 0) → ``neu``.
* Ordenação por ``review_id`` crescente.

Requisito de competência: classificação de sentimento baseada em **léxico**
(dicionário de polaridade), com tokenização por espaço em branco.
"""
from __future__ import annotations

from pathlib import Path

from . import comum

# Léxicos de polaridade, exatamente como definidos no enunciado.
POSITIVOS = frozenset(
    "excelente adorei recomendo otima rapida satisfeito perfeito funcionou "
    "bem gostei muito bastante super qualidade".split()
)
NEGATIVOS = frozenset(
    "pessimo quebrou nao ruim defeito horrivel decepcionado fraco perda".split()
)


def classificar(texto: str) -> tuple[int, str]:
    """Devolve ``(qtd_tokens, sentimento)`` para um texto de review.

    Tokeniza por espaço em branco (``str.split()``) e conta os tokens de cada
    polaridade. Mais positivos → ``pos``; mais negativos → ``neg``; empate
    (inclusive 0 a 0) → ``neu``.
    """
    tokens = texto.split()
    pos = sum(1 for t in tokens if t in POSITIVOS)
    neg = sum(1 for t in tokens if t in NEGATIVOS)
    if pos > neg:
        sentimento = "pos"
    elif neg > pos:
        sentimento = "neg"
    else:
        sentimento = "neu"
    return (len(tokens), sentimento)


def executar(input_path: str | Path, output_path: str | Path) -> Path:
    """Executa o estágio ``nlp`` e grava ``sentiment.csv``."""
    entrada = comum.resolver_entrada(input_path, ["reviews.jsonl"])
    reviews = comum.ler_jsonl(entrada)

    linhas = []
    for review in reviews:
        qtd_tokens, sentimento = classificar(review["text"])
        linhas.append((review["review_id"], qtd_tokens, sentimento))

    # Ordenação por review_id crescente.
    linhas.sort(key=lambda t: t[0])
    return comum.escrever_csv(output_path, ["review_id", "tokens", "sentiment"], linhas)
