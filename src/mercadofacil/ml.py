"""Estágio ``ml`` — classificador de conversão (árvore de decisão).

Tema da disciplina: **Machine Learning**.

Contrato (README seção 4), com a configuração exigida para reprodutibilidade:

* Entrada: ``features.parquet``. Saída: ``ml_metrics.json`` no formato
  ``{"accuracy": <float>}``.
* features, **nesta ordem**: ``price``, ``price_ratio``, ``user_bucket``;
* rótulo: ``converteu``;
* divisão: ``train_test_split(X, y, test_size=0.3, random_state=42,
  shuffle=True)``;
* modelo: ``DecisionTreeClassifier(random_state=42)``;
* métrica: acurácia no conjunto de teste, arredondada com ``round(x, 4)``.

A feature ``event_type_idx`` é deliberadamente **excluída** (justificativa em
``docs/analise.md``): ela codifica o próprio tipo do evento e ``converteu`` é
``1`` exatamente quando o tipo é ``purchase``; usá-la seria vazamento de rótulo.
"""
from __future__ import annotations

from pathlib import Path

from . import comum

# Ordem fixa das features exigida pelo contrato.
FEATURES = ["price", "price_ratio", "user_bucket"]
ROTULO = "converteu"


def executar(input_path: str | Path, output_path: str | Path) -> Path:
    """Executa o estágio ``ml`` e grava ``ml_metrics.json``."""
    import pandas as pd
    from sklearn.model_selection import train_test_split
    from sklearn.tree import DecisionTreeClassifier
    from sklearn.metrics import accuracy_score

    entrada = comum.resolver_entrada(input_path, ["features.parquet"])
    df = pd.read_parquet(entrada)

    X = df[FEATURES]
    y = df[ROTULO]

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.3, random_state=42, shuffle=True
    )

    modelo = DecisionTreeClassifier(random_state=42)
    modelo.fit(X_train, y_train)
    y_pred = modelo.predict(X_test)

    acuracia = round(accuracy_score(y_test, y_pred), 4)
    return comum.escrever_json(output_path, {"accuracy": float(acuracia)})
