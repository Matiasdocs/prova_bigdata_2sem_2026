"""Testes da API de consulta (estágio ``api``).

Sobe o servidor numa porta efêmera, exercita todos os endpoints e os casos de
erro (404 de caminho/categoria, 405 de método), conferindo status e corpo.
"""
from __future__ import annotations

import json
import threading
import time
import urllib.request
import urllib.error
from http.server import ThreadingHTTPServer

import pytest

from mercadofacil import api, comum


@pytest.fixture()
def servidor(tmp_path):
    """Monta os arquivos de entrada e sobe a API numa porta efêmera."""
    comum.escrever_csv(
        tmp_path / "revenue_by_category.csv",
        ["category", "revenue"],
        [("livros", "885.52"), ("eletronicos", "679.58")],
    )
    comum.escrever_csv(
        tmp_path / "top_categories.csv",
        ["category", "revenue", "rank"],
        [("livros", "885.52", "1"), ("eletronicos", "679.58", "2")],
    )
    comum.escrever_csv(
        tmp_path / "dashboard_dataset.csv",
        ["category", "revenue", "rank", "pct_share"],
        [("livros", "885.52", "1", "56.58"), ("eletronicos", "679.58", "2", "43.42")],
    )
    comum.escrever_json(tmp_path / "pipeline_summary.json", {"top_category": "livros"})

    estado = api._carregar_estado(tmp_path)
    handler = api.criar_handler(estado)
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    porta = httpd.server_address[1]
    t = threading.Thread(target=httpd.serve_forever, daemon=True)
    t.start()
    time.sleep(0.2)
    yield f"http://127.0.0.1:{porta}"
    httpd.shutdown()
    httpd.server_close()


def _get(url):
    with urllib.request.urlopen(url) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def test_health(servidor):
    status, corpo = _get(f"{servidor}/health")
    assert status == 200 and corpo == {"status": "ok"}


def test_receita_por_categoria_lista(servidor):
    status, corpo = _get(f"{servidor}/receita-por-categoria")
    assert status == 200
    # Ordenada por category crescente.
    assert [c["category"] for c in corpo] == ["eletronicos", "livros"]
    assert corpo[0]["revenue"] == "679.58"


def test_receita_por_categoria_item(servidor):
    status, corpo = _get(f"{servidor}/receita-por-categoria/livros")
    assert status == 200 and corpo == {"category": "livros", "revenue": "885.52"}


def test_receita_por_categoria_404(servidor):
    with pytest.raises(urllib.error.HTTPError) as exc:
        _get(f"{servidor}/receita-por-categoria/naoexiste")
    assert exc.value.code == 404
    corpo = json.loads(exc.value.read().decode("utf-8"))
    assert "erro" in corpo


def test_top_categorias(servidor):
    status, corpo = _get(f"{servidor}/top-categorias")
    assert status == 200
    assert [c["rank"] for c in corpo] == [1, 2]  # rank inteiro, ordenado
    assert corpo[0]["pct_share"] == "56.58"


def test_resumo(servidor):
    status, corpo = _get(f"{servidor}/resumo")
    assert status == 200 and corpo["top_category"] == "livros"


def test_path_inexistente_404(servidor):
    with pytest.raises(urllib.error.HTTPError) as exc:
        _get(f"{servidor}/xyz")
    assert exc.value.code == 404


def test_metodo_nao_permitido_405(servidor):
    req = urllib.request.Request(f"{servidor}/health", method="POST", data=b"{}")
    with pytest.raises(urllib.error.HTTPError) as exc:
        urllib.request.urlopen(req)
    assert exc.value.code == 405
    corpo = json.loads(exc.value.read().decode("utf-8"))
    assert "erro" in corpo
