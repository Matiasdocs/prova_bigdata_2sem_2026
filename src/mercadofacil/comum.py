"""Utilidades comuns de entrada/saída para os estágios da prova.

A correção automática compara a saída **valor a valor** e o enunciado fixa o
formato de cada artefato (seção 3 do README):

* CSV em UTF-8, separador ``,``, com cabeçalho, quebra de linha ``\\n``, sem
  coluna de índice;
* valores monetários e percentuais com **exatamente 2 casas decimais**
  (``f"{x:.2f}"``);
* JSON em UTF-8, com **chaves ordenadas**.

Centralizar essas regras aqui evita divergências entre estágios e torna o
formato testável em um único lugar.
"""
from __future__ import annotations

import csv
import io
import json
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence


def duas_casas(valor: float) -> str:
    """Formata um número com **exatamente** 2 casas decimais.

    Usa ``f"{x:.2f}"`` conforme o enunciado. Soma-se um ``+ 0.0`` para
    normalizar o ``-0.00`` eventual (ex.: ``-0.0`` vira ``0.00``).
    """
    return f"{float(valor) + 0.0:.2f}"


def escrever_csv(
    caminho: str | Path,
    cabecalho: Sequence[str],
    linhas: Iterable[Sequence[Any]],
) -> Path:
    """Grava um CSV no formato exigido pela correção.

    * UTF-8, separador ``,``, cabeçalho na primeira linha;
    * quebra de linha ``\\n`` (``lineterminator="\\n"``);
    * sem coluna de índice (escrevemos linha a linha, nunca via ``pandas``).

    Os valores já devem vir formatados (ex.: dinheiro via :func:`duas_casas`).
    """
    caminho = Path(caminho)
    caminho.parent.mkdir(parents=True, exist_ok=True)
    buffer = io.StringIO()
    escritor = csv.writer(buffer, lineterminator="\n")
    escritor.writerow(list(cabecalho))
    for linha in linhas:
        escritor.writerow(list(linha))
    caminho.write_text(buffer.getvalue(), encoding="utf-8")
    return caminho


def ler_csv_dicts(caminho: str | Path) -> list[dict[str, str]]:
    """Lê um CSV com cabeçalho e devolve a lista de dicionários (valores ``str``).

    Mantém os valores como texto — a conversão de tipos é responsabilidade de
    cada estágio, para preservar o formato exato (ex.: ``"0.00"``).
    """
    caminho = Path(caminho)
    with caminho.open("r", encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def escrever_json(caminho: str | Path, obj: Any) -> Path:
    """Grava JSON em UTF-8 com **chaves ordenadas**, no formato canônico compacto.

    Usa exatamente ``json.dumps(obj, ensure_ascii=False, sort_keys=True)`` — a
    serialização de referência mais comum, o que maximiza a chance de coincidir
    tanto em comparação por valor (parse) quanto por bytes. ``ensure_ascii=False``
    preserva acentuação.
    """
    caminho = Path(caminho)
    caminho.parent.mkdir(parents=True, exist_ok=True)
    texto = json.dumps(obj, ensure_ascii=False, sort_keys=True)
    caminho.write_text(texto, encoding="utf-8")
    return caminho


def serializar_json(obj: Any) -> str:
    """Serializa um objeto como JSON com chaves ordenadas (sem arquivo).

    Usado pela API, que responde JSON com chaves ordenadas e UTF-8.
    """
    return json.dumps(obj, ensure_ascii=False, sort_keys=True)


def ler_jsonl(caminho: str | Path) -> list[dict[str, Any]]:
    """Lê um arquivo JSON Lines (um objeto por linha), ignorando linhas vazias."""
    caminho = Path(caminho)
    registros: list[dict[str, Any]] = []
    with caminho.open("r", encoding="utf-8") as fh:
        for linha in fh:
            linha = linha.strip()
            if linha:
                registros.append(json.loads(linha))
    return registros


def iter_jsonl(caminho: str | Path):
    """Itera, **linha a linha**, sobre um JSON Lines sem carregar tudo na memória.

    Base para o consumo em fluxo (estágio ``stream``): devolve um objeto por
    vez, modelando a chegada incremental de eventos.
    """
    caminho = Path(caminho)
    with caminho.open("r", encoding="utf-8") as fh:
        for linha in fh:
            linha = linha.strip()
            if linha:
                yield json.loads(linha)


def ler_json(caminho: str | Path) -> Any:
    """Lê um arquivo JSON inteiro (array ou objeto)."""
    caminho = Path(caminho)
    with caminho.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def resolver_entrada(caminho: str | Path, nomes: Sequence[str]) -> Path:
    """Resolve o arquivo de entrada aceitando arquivo direto **ou** diretório.

    Se ``caminho`` for um diretório, procura o primeiro nome de ``nomes`` que
    exista dentro dele. Facilita os estágios encadeados, em que ``--input`` pode
    ser a saída do estágio anterior gravada num diretório temporário.
    """
    caminho = Path(caminho)
    if caminho.is_dir():
        for nome in nomes:
            candidato = caminho / nome
            if candidato.exists():
                return candidato
        raise FileNotFoundError(
            f"nenhum de {list(nomes)} encontrado no diretório {caminho}"
        )
    if not caminho.exists():
        raise FileNotFoundError(f"entrada inexistente: {caminho}")
    return caminho
