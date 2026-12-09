"""Estágio ``dw`` — top categorias por receita (ranking).

Tema da disciplina: **Data Warehouse** (consulta analítica tipo *top-N*).

Contrato (README seção 4):

* Entrada: ``revenue_by_category.csv`` (saída do estágio ``sql``).
* Saída: ``top_categories.csv`` com cabeçalho ``category,revenue,rank``.
* As **5** categorias de maior receita (ou todas, se houver menos de 5).
  ``rank`` começa em 1 para a maior receita. Empate de receita: ``category``
  crescente.
* Ordenação por ``rank`` crescente; ``revenue`` com 2 casas decimais.

Requisito de competência: operação analítica de *ranking* (``ORDER BY ...
LIMIT`` com desempate determinístico), típica de consultas sobre um DW. O
modelo dimensional está em ``docs/modelo-dimensional.md`` + ``.sql``.
"""
from __future__ import annotations

from pathlib import Path

from . import comum

TOP_N = 5


def ranquear(linhas: list[dict[str, str]]) -> list[tuple[str, float, int]]:
    """Ordena por receita desc (desempate por categoria asc) e atribui ``rank``.

    Devolve ``(category, revenue_float, rank)`` já limitado ao top-N.
    """
    registros = [(l["category"], float(l["revenue"])) for l in linhas]
    # Receita decrescente; empate por categoria crescente.
    registros.sort(key=lambda t: (-t[1], t[0]))
    top = registros[:TOP_N]
    return [(cat, rev, i + 1) for i, (cat, rev) in enumerate(top)]


def executar(input_path: str | Path, output_path: str | Path) -> Path:
    """Executa o estágio ``dw`` e grava ``top_categories.csv``."""
    entrada = comum.resolver_entrada(input_path, ["revenue_by_category.csv"])
    linhas = comum.ler_csv_dicts(entrada)
    ranqueado = ranquear(linhas)

    saida = [(cat, comum.duas_casas(rev), rank) for cat, rev, rank in ranqueado]
    return comum.escrever_csv(output_path, ["category", "revenue", "rank"], saida)
