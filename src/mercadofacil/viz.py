"""Estágio ``viz`` — dataset do dashboard (participação percentual).

Tema da disciplina: **Visualização**.

Contrato (README seção 4):

* Entrada: ``top_categories.csv`` (saída do estágio ``dw``).
* Saída: ``dashboard_dataset.csv`` com cabeçalho
  ``category,revenue,rank,pct_share``.
* ``pct_share`` = ``revenue / soma das revenue do arquivo de entrada × 100``,
  com 2 casas decimais.
* Ordenação por ``rank`` crescente.

Os gráficos exigidos (PNG em ``docs/img/``) são gerados por
``scripts/gerar_graficos.py`` e documentados em ``docs/visualizacao.md``.
"""
from __future__ import annotations

from pathlib import Path

from . import comum


def calcular(linhas: list[dict[str, str]]) -> list[tuple[str, float, int, float]]:
    """Calcula ``pct_share`` de cada linha sobre a soma das receitas do arquivo.

    Devolve ``(category, revenue, rank, pct_share)`` ordenado por ``rank``.
    """
    registros = [
        (l["category"], float(l["revenue"]), int(l["rank"])) for l in linhas
    ]
    total = sum(rev for _, rev, _ in registros)
    resultado = []
    for cat, rev, rank in registros:
        pct = (rev / total * 100) if total else 0.0
        resultado.append((cat, rev, rank, pct))
    resultado.sort(key=lambda t: t[2])  # ordena por rank
    return resultado


def executar(input_path: str | Path, output_path: str | Path) -> Path:
    """Executa o estágio ``viz`` e grava ``dashboard_dataset.csv``."""
    entrada = comum.resolver_entrada(input_path, ["top_categories.csv"])
    linhas = comum.ler_csv_dicts(entrada)
    calculado = calcular(linhas)

    saida = [
        (cat, comum.duas_casas(rev), rank, comum.duas_casas(pct))
        for cat, rev, rank, pct in calculado
    ]
    return comum.escrever_csv(
        output_path, ["category", "revenue", "rank", "pct_share"], saida
    )
