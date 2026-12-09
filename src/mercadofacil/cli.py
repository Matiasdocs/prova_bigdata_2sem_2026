"""Interface de linha de comando dos 11 estágios (acionada pelo ``run.sh``).

Uso::

    python -m mercadofacil.cli <estagio> --input <caminho> [--output <arquivo>] [--port <porta>]

* ``<estagio>`` é um dos 11 nomes fixos do enunciado.
* Todos os estágios usam ``--input`` e ``--output``, **exceto** ``api``, que
  usa ``--input`` e ``--port`` (sem ``--output``).
* Código de saída ``0`` em sucesso e diferente de ``0`` em qualquer erro
  (estágio desconhecido, entrada inexistente, falha de execução).
"""
from __future__ import annotations

import argparse
import sys
import traceback
from typing import Sequence

# Nomes fixos dos estágios (ordem do enunciado).
ESTAGIOS = (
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
)


def _parse_args(argv: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="run.sh",
        description="Executa um estágio do pipeline da MercadoFacil.",
    )
    parser.add_argument("estagio", help=f"um de: {', '.join(ESTAGIOS)}")
    parser.add_argument("--input", required=True, help="arquivo ou diretório de entrada")
    parser.add_argument("--output", default=None, help="arquivo de saída (exceto api)")
    parser.add_argument("--port", type=int, default=8000, help="porta da api (padrão 8000)")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    args = _parse_args(argv)

    if args.estagio not in ESTAGIOS:
        print(f"[erro] estágio desconhecido: {args.estagio}", file=sys.stderr)
        print(f"[erro] estágios válidos: {', '.join(ESTAGIOS)}", file=sys.stderr)
        return 2

    try:
        if args.estagio == "api":
            from . import api

            api.executar(args.input, port=args.port)
            return 0

        if args.output is None:
            print(f"[erro] estágio '{args.estagio}' exige --output", file=sys.stderr)
            return 2

        # Importa e executa o estágio solicitado.
        modulo = __import__(f"mercadofacil.{args.estagio}", fromlist=["executar"])
        caminho = modulo.executar(args.input, args.output)
        print(f"[{args.estagio}] saída gravada em: {caminho}")
        return 0

    except Exception as exc:  # noqa: BLE001 — qualquer falha deve retornar != 0
        print(f"[erro] falha no estágio '{args.estagio}': {exc}", file=sys.stderr)
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
