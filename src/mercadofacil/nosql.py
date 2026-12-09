"""Estágio ``nosql`` — catálogo como modelo de documentos e agregação.

Tema da disciplina: **NoSQL**.

Contrato (README seção 4):

* Entrada: ``products.json`` (array de produtos).
* Saída: ``catalog_query.json``, um objeto ``{categoria: quantidade}`` com
  chaves ordenadas.

Requisito de competência: o catálogo é modelado segundo o modelo de dados
**orientado a documentos** (cada produto é um documento autossuficiente, como
em um MongoDB), e a contagem por categoria é expressa como uma **agregação**
nesse modelo (equivalente a um ``$group`` por ``category`` com ``$sum: 1``).

Round-trip obrigatório: :func:`parse` e :func:`imprimir` satisfazem
``parse(imprimir(parse(x))) == parse(x)``. O *parser* normaliza ``product_id``
para ``int`` e ``price`` para ``float`` e mantém a ordem de campos
``product_id, category, brand, price, title``. A propriedade é provada em
``tests/test_nosql.py``.
"""
from __future__ import annotations

import json
from collections import OrderedDict
from pathlib import Path
from typing import Any

from . import comum

# Ordem canônica dos campos de um documento de produto (fixada pelo contrato).
CAMPOS = ("product_id", "category", "brand", "price", "title")


def parse(bruto: Any) -> list[OrderedDict]:
    """Converte o catálogo bruto em uma lista de **documentos** normalizados.

    Aceita uma string JSON, um caminho de arquivo (``Path``) ou um objeto já
    desserializado (lista de dicts). Normaliza os tipos e a ordem dos campos.
    """
    if isinstance(bruto, Path):
        dados = json.loads(bruto.read_text(encoding="utf-8"))
    elif isinstance(bruto, str):
        # String é sempre conteúdo JSON (nunca interpretada como caminho).
        dados = json.loads(bruto)
    else:
        dados = bruto

    documentos: list[OrderedDict] = []
    for item in dados:
        doc = OrderedDict()
        doc["product_id"] = int(item["product_id"])   # normaliza para int
        doc["category"] = str(item["category"])
        doc["brand"] = str(item["brand"])
        doc["price"] = float(item["price"])            # normaliza para float
        doc["title"] = str(item["title"])
        documentos.append(doc)
    return documentos


def imprimir(documentos: list[OrderedDict]) -> str:
    """Serializa os documentos de volta em JSON, preservando a ordem de campos.

    É o *printer* do round-trip: reconstrói cada documento na ordem canônica
    ``CAMPOS`` para que ``parse`` o leia de forma idêntica.
    """
    ordenados = [OrderedDict((campo, doc[campo]) for campo in CAMPOS) for doc in documentos]
    return json.dumps(ordenados, ensure_ascii=False)


def contar_por_categoria(documentos: list[OrderedDict]) -> dict[str, int]:
    """Agrega os documentos por ``category`` (equivalente a ``$group``/``$sum``).

    Devolve ``{categoria: quantidade}``; a ordenação das chaves é aplicada na
    escrita (``sort_keys``).
    """
    contagem: dict[str, int] = {}
    for doc in documentos:
        categoria = doc["category"]
        contagem[categoria] = contagem.get(categoria, 0) + 1
    return contagem


def executar(input_path: str | Path, output_path: str | Path) -> Path:
    """Executa o estágio ``nosql`` e grava ``catalog_query.json``."""
    entrada = comum.resolver_entrada(input_path, ["products.json"])
    documentos = parse(Path(entrada))
    agregacao = contar_por_categoria(documentos)
    # Objeto com chaves ordenadas (sort_keys cuida da ordem).
    return comum.escrever_json(output_path, agregacao)
