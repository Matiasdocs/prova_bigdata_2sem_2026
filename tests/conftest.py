"""Configuração compartilhada dos testes.

Garante que o pacote ``mercadofacil`` (em ``src/``) seja importável e expõe o
caminho da amostra como *fixture*.
"""
import sys
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[1]
SRC = RAIZ / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))


@pytest.fixture(scope="session")
def amostra() -> Path:
    """Diretório da amostra determinística (seed 42)."""
    return RAIZ / "data" / "amostra"
