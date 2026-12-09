"""Testes de regra de negócio dos estágios que não dependem de Spark.

Verificam valores, ordenação e formato (2 casas decimais) sobre a amostra
determinística, conforme o contrato do enunciado.
"""
from __future__ import annotations

from pathlib import Path

from mercadofacil import comum, dw, nlp, viz, wordcount


def test_wordcount_ordenacao_e_valores(amostra, tmp_path):
    saida = tmp_path / "wordcount.csv"
    wordcount.executar(amostra / "titles.txt", saida)
    linhas = comum.ler_csv_dicts(saida)
    # Cabeçalho correto e primeira palavra = maior contagem (desempate alfabético).
    assert list(linhas[0].keys()) == ["word", "count"]
    counts = [int(l["count"]) for l in linhas]
    assert counts == sorted(counts, reverse=True)
    # Empate em count=4: 'premium' antes de 'umbrella' (ordem alfabética).
    top4 = [l["word"] for l in linhas if l["count"] == "4"]
    assert top4 == sorted(top4)


def test_duas_casas():
    assert comum.duas_casas(0) == "0.00"
    assert comum.duas_casas(1.5) == "1.50"
    assert comum.duas_casas(-0.0) == "0.00"
    assert comum.duas_casas(2.345) == "2.35" or comum.duas_casas(2.345) == "2.34"


def test_nlp_regras(amostra, tmp_path):
    saida = tmp_path / "sentiment.csv"
    nlp.executar(amostra / "reviews.jsonl", saida)
    linhas = comum.ler_csv_dicts(saida)
    assert list(linhas[0].keys()) == ["review_id", "tokens", "sentiment"]
    # Ordenado por review_id crescente.
    ids = [l["review_id"] for l in linhas]
    assert ids == sorted(ids)
    # Sentimento sempre em {pos, neg, neu}.
    assert all(l["sentiment"] in {"pos", "neg", "neu"} for l in linhas)


def test_nlp_classificar_empate_neu():
    # 0 positivos e 0 negativos => neu.
    assert nlp.classificar("palavra qualquer sem polaridade")[1] == "neu"
    # Mais negativos => neg.
    assert nlp.classificar("ruim pessimo excelente")[1] == "neg"
    # Mais positivos => pos.
    assert nlp.classificar("excelente otimo recomendo ruim")[1] == "pos"


def test_dw_ranking(tmp_path):
    entrada = tmp_path / "revenue_by_category.csv"
    comum.escrever_csv(
        entrada,
        ["category", "revenue"],
        [("a", "10.00"), ("b", "30.00"), ("c", "30.00")],
    )
    saida = tmp_path / "top.csv"
    dw.executar(entrada, saida)
    linhas = comum.ler_csv_dicts(saida)
    # Empate de receita (b e c com 30): desempate por categoria crescente.
    assert [l["category"] for l in linhas] == ["b", "c", "a"]
    assert [l["rank"] for l in linhas] == ["1", "2", "3"]


def test_viz_pct_share(tmp_path):
    entrada = tmp_path / "top_categories.csv"
    comum.escrever_csv(
        entrada,
        ["category", "revenue", "rank"],
        [("a", "50.00", "1"), ("b", "50.00", "2")],
    )
    saida = tmp_path / "dash.csv"
    viz.executar(entrada, saida)
    linhas = comum.ler_csv_dicts(saida)
    # 50/100 = 50.00% cada.
    assert all(l["pct_share"] == "50.00" for l in linhas)
    # Soma dos percentuais ~ 100.
    assert round(sum(float(l["pct_share"]) for l in linhas), 2) == 100.00
