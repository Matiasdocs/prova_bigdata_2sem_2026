"""Estágio ``api`` — serviço HTTP local de consulta.

Tema da disciplina: **API de consulta**.

Contrato (README seção 4):

* Comando: ``./run.sh api --input <diretório> [--port <porta>]`` (padrão 8000).
  Não grava ``--output``: sobe um serviço HTTP em primeiro plano, em
  ``0.0.0.0``, até ser encerrado.
* Entrada: diretório com ``revenue_by_category.csv``, ``top_categories.csv``,
  ``dashboard_dataset.csv`` e ``pipeline_summary.json``. Lê na inicialização e
  **só consulta** (não escreve nada).
* Pronta (responde ``/health``) em até 30 s.

Endpoints (JSON UTF-8, **chaves ordenadas**):

* ``GET /health`` → ``{"status": "ok"}``
* ``GET /receita-por-categoria`` → lista de ``{"category", "revenue"}`` por categoria
* ``GET /receita-por-categoria/{categoria}`` → objeto; ``404`` se não existir
* ``GET /top-categorias`` → conteúdo de ``dashboard_dataset.csv``
* ``GET /resumo`` → conteúdo de ``pipeline_summary.json``
* caminho inexistente → ``404``; método não permitido → ``405`` (``{"erro": ...}``)

Requisito de competência: é um serviço HTTP **real**, em processo próprio, que
atende requisições **concorrentes**. Implementado com ``http.server`` da
biblioteca padrão (sem dependências externas, funciona offline) e
``ThreadingHTTPServer`` para concorrência. Justificativa em ``docs/DECISOES.md``.
"""
from __future__ import annotations

import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from . import comum


def _carregar_estado(input_dir: str | Path) -> dict:
    """Lê os arquivos de entrada na inicialização e monta as estruturas de consulta."""
    base = Path(input_dir)

    # receita por categoria (revenue como texto com 2 casas)
    receita = []
    for linha in comum.ler_csv_dicts(base / "revenue_by_category.csv"):
        receita.append(
            {"category": linha["category"], "revenue": comum.duas_casas(linha["revenue"])}
        )
    receita.sort(key=lambda r: r["category"])
    receita_por_cat = {r["category"]: r for r in receita}

    # dashboard (top-categorias): rank int; revenue e pct_share como texto
    top = []
    for linha in comum.ler_csv_dicts(base / "dashboard_dataset.csv"):
        top.append(
            {
                "category": linha["category"],
                "revenue": comum.duas_casas(linha["revenue"]),
                "rank": int(linha["rank"]),
                "pct_share": comum.duas_casas(linha["pct_share"]),
            }
        )
    top.sort(key=lambda r: r["rank"])

    resumo = comum.ler_json(base / "pipeline_summary.json")

    return {
        "receita_lista": receita,
        "receita_por_cat": receita_por_cat,
        "top": top,
        "resumo": resumo,
    }


def criar_handler(estado: dict):
    """Cria a classe de handler HTTP com o estado pré-carregado em memória."""

    class Handler(BaseHTTPRequestHandler):
        # Silencia o log padrão para não poluir a saída da correção.
        def log_message(self, *args, **kwargs):  # noqa: D401
            pass

        def _responder(self, status: int, obj) -> None:
            corpo = comum.serializar_json(obj).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(corpo)))
            self.end_headers()
            self.wfile.write(corpo)

        def _rotear(self) -> None:
            caminho = urllib.parse.urlparse(self.path).path.rstrip("/")
            if caminho == "":
                caminho = "/"

            if caminho == "/health":
                return self._responder(200, {"status": "ok"})

            if caminho == "/receita-por-categoria":
                return self._responder(200, estado["receita_lista"])

            if caminho.startswith("/receita-por-categoria/"):
                bruto = caminho[len("/receita-por-categoria/"):]
                categoria = urllib.parse.unquote(bruto)
                item = estado["receita_por_cat"].get(categoria)
                if item is None:
                    return self._responder(
                        404, {"erro": f"categoria não encontrada: {categoria}"}
                    )
                return self._responder(200, item)

            if caminho == "/top-categorias":
                return self._responder(200, estado["top"])

            if caminho == "/resumo":
                return self._responder(200, estado["resumo"])

            return self._responder(404, {"erro": f"caminho inexistente: {caminho}"})

        def do_GET(self) -> None:  # noqa: N802
            self._rotear()

        def _metodo_nao_permitido(self) -> None:
            self._responder(405, {"erro": f"método não permitido: {self.command}"})

        # Qualquer método diferente de GET responde 405.
        do_POST = _metodo_nao_permitido        # noqa: N815
        do_PUT = _metodo_nao_permitido          # noqa: N815
        do_DELETE = _metodo_nao_permitido       # noqa: N815
        do_PATCH = _metodo_nao_permitido        # noqa: N815
        do_OPTIONS = _metodo_nao_permitido      # noqa: N815
        do_HEAD = _metodo_nao_permitido         # noqa: N815

    return Handler


def executar(input_path: str | Path, port: int = 8000) -> None:
    """Sobe o serviço HTTP em primeiro plano, em ``0.0.0.0:port``, até ser encerrado."""
    estado = _carregar_estado(input_path)
    handler = criar_handler(estado)
    servidor = ThreadingHTTPServer(("0.0.0.0", port), handler)
    print(f"[api] servindo em http://0.0.0.0:{port} (Ctrl+C para encerrar)")
    try:
        servidor.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        servidor.server_close()
