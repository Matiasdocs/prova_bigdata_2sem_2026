"""Testes do estágio ``nosql``, incluindo a **propriedade de round-trip**.

Exigido pelo enunciado: provar ``parse(imprimir(parse(x))) == parse(x)`` e que
o *parser* normaliza ``product_id`` para ``int`` e ``price`` para ``float``.
A propriedade é verificada tanto na amostra real quanto com dados gerados
aleatoriamente por Hypothesis.
"""
from __future__ import annotations

import json

from hypothesis import given
from hypothesis import strategies as st

from mercadofacil import nosql


def test_round_trip_amostra(amostra):
    """Round-trip sobre o catálogo real da amostra."""
    bruto = (amostra / "products.json").read_text(encoding="utf-8")
    parsed = nosql.parse(bruto)
    # parse(imprimir(parse(x))) == parse(x)
    assert nosql.parse(nosql.imprimir(parsed)) == parsed


def test_parser_normaliza_tipos(amostra):
    """``product_id`` vira ``int`` e ``price`` vira ``float``."""
    parsed = nosql.parse((amostra / "products.json").read_text(encoding="utf-8"))
    for doc in parsed:
        assert isinstance(doc["product_id"], int)
        assert isinstance(doc["price"], float)
        # Ordem canônica dos campos preservada.
        assert list(doc.keys()) == list(nosql.CAMPOS)


def test_contagem_amostra(amostra):
    """A agregação por categoria confere com a contagem direta."""
    parsed = nosql.parse((amostra / "products.json").read_text(encoding="utf-8"))
    contagem = nosql.contar_por_categoria(parsed)
    assert sum(contagem.values()) == len(parsed)


# Estratégia: catálogos arbitrários, mas com o schema de produto.
_produto = st.fixed_dictionaries(
    {
        "product_id": st.integers(min_value=0, max_value=10**6),
        "category": st.sampled_from(["eletronicos", "livros", "casa", "esporte", "moda"]),
        "brand": st.sampled_from(["acme", "globex", "initech", "umbrella", "soylent"]),
        "price": st.floats(min_value=0, max_value=1000, allow_nan=False, allow_infinity=False),
        "title": st.text(min_size=0, max_size=30),
    }
)


@given(st.lists(_produto, max_size=30))
def test_round_trip_propriedade(produtos):
    """Propriedade geral: ``parse(imprimir(parse(x))) == parse(x)`` para qualquer catálogo."""
    bruto = json.dumps(produtos)
    parsed = nosql.parse(bruto)
    assert nosql.parse(nosql.imprimir(parsed)) == parsed
