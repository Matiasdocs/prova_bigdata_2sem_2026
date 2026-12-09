"""Estágio ``wordcount`` — contagem de palavras no paradigma MapReduce.

Tema da disciplina: **Hadoop, HDFS e MapReduce**.

Contrato (README seção 4):

* Entrada: ``titles.txt``. Saída: ``wordcount.csv`` com cabeçalho ``word,count``.
* Palavra = token separado por espaço em branco (``str.split()``), **sem**
  alterar maiúsculas/minúsculas.
* Ordenação: ``count`` decrescente e, em empate, ``word`` crescente.

Requisito de competência: o processamento segue o paradigma de processamento
distribuído de Hadoop/MapReduce, com as **etapas explícitas** no código:

1. **split**  — o arquivo é quebrado em *input splits* (como blocos do HDFS),
   processados de forma independente;
2. **map**    — cada split emite pares intermediários ``(palavra, 1)``;
3. **shuffle**— os pares são agrupados por chave (``palavra``);
4. **reduce** — cada chave soma seus valores, produzindo ``(palavra, total)``.

A implementação usa ``multiprocessing`` para rodar os *mappers* em paralelo, um
por split, deixando explícito que cada split é processado isoladamente — o
mesmo modelo de execução de um cluster Hadoop, porém em uma máquina só.
"""
from __future__ import annotations

from collections import defaultdict
from multiprocessing import Pool
from pathlib import Path
from typing import Iterable

from . import comum

# Nº de splits em que o arquivo de entrada é dividido (emula blocos do HDFS).
# Mantido pequeno porque a amostra é pequena; em escala, cresceria com o volume.
NUM_SPLITS = 4


def _dividir_em_splits(linhas: list[str], num_splits: int) -> list[list[str]]:
    """Fase **split**: divide as linhas em ``num_splits`` blocos contíguos.

    Emula a divisão de um arquivo em blocos do HDFS: cada bloco é uma unidade
    independente de processamento, entregue a um *mapper* distinto.
    """
    num_splits = max(1, min(num_splits, len(linhas) or 1))
    tamanho = (len(linhas) + num_splits - 1) // num_splits
    return [linhas[i : i + tamanho] for i in range(0, len(linhas), tamanho)] or [[]]


def map_fn(split: list[str]) -> list[tuple[str, int]]:
    """Fase **map**: emite ``(palavra, 1)`` para cada token do split.

    Tokeniza por espaço em branco com ``str.split()`` e **não** altera
    maiúsculas/minúsculas, conforme o contrato. Função de nível de módulo para
    ser serializável pelo ``multiprocessing``.
    """
    pares: list[tuple[str, int]] = []
    for linha in split:
        for palavra in linha.split():
            pares.append((palavra, 1))
    return pares


def shuffle(pares_por_mapper: Iterable[list[tuple[str, int]]]) -> dict[str, list[int]]:
    """Fase **shuffle**: agrupa os valores intermediários por chave (palavra).

    É o estágio em que o framework (aqui, nós) reúne, para cada chave, todos os
    valores emitidos por todos os *mappers*.
    """
    agrupado: dict[str, list[int]] = defaultdict(list)
    for pares in pares_por_mapper:
        for palavra, um in pares:
            agrupado[palavra].append(um)
    return agrupado


def reduce_fn(palavra: str, valores: list[int]) -> tuple[str, int]:
    """Fase **reduce**: soma os valores de uma chave, produzindo o total."""
    return (palavra, sum(valores))


def contar_palavras(linhas: list[str], num_splits: int = NUM_SPLITS) -> list[tuple[str, int]]:
    """Executa o MapReduce completo e devolve ``(palavra, total)`` ordenado.

    Ordenação final: ``count`` decrescente, empate por ``word`` crescente.
    """
    # 1. split — blocos independentes (como no HDFS).
    splits = _dividir_em_splits(linhas, num_splits)

    # 2. map — mappers paralelos, um por split (execução distribuída emulada).
    if len(splits) > 1:
        with Pool(processes=len(splits)) as pool:
            saidas_map = pool.map(map_fn, splits)
    else:
        saidas_map = [map_fn(splits[0])]

    # 3. shuffle — agrupamento por chave.
    agrupado = shuffle(saidas_map)

    # 4. reduce — soma por chave.
    reduzido = [reduce_fn(palavra, valores) for palavra, valores in agrupado.items()]

    # Ordenação do contrato: count desc, word asc.
    reduzido.sort(key=lambda par: (-par[1], par[0]))
    return reduzido


def executar(input_path: str | Path, output_path: str | Path) -> Path:
    """Ponto de entrada do estágio: lê ``titles.txt`` e grava ``wordcount.csv``."""
    entrada = comum.resolver_entrada(input_path, ["titles.txt"])
    linhas = Path(entrada).read_text(encoding="utf-8").splitlines()
    resultado = contar_palavras(linhas)
    return comum.escrever_csv(output_path, ["word", "count"], resultado)
