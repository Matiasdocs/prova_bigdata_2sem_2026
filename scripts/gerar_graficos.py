"""Gera os gráficos de `docs/visualizacao.md` a partir das saídas do pipeline.

Lê ``dashboard_dataset.csv`` (receita e participação por categoria) e
``pipeline_summary.json`` (contagem de eventos por tipo) de um diretório de
resultados e escreve dois PNGs em ``docs/img/``:

* ``receita_por_categoria.png`` — barras de receita por categoria (ranqueada);
* ``funil_eventos.png`` — funil de eventos (view → add_to_cart → purchase).

Uso:
    python scripts/gerar_graficos.py --resultados <dir> --saida docs/img
"""
from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

# Paleta sóbria e consistente entre os gráficos.
AZUL = "#2f6db0"
AZUL_CLARO = "#8fb8de"
CINZA = "#4a4a4a"


def _ler_dashboard(caminho: Path):
    with caminho.open(encoding="utf-8", newline="") as fh:
        linhas = list(csv.DictReader(fh))
    linhas.sort(key=lambda l: int(l["rank"]))
    return linhas


def grafico_receita(dashboard, saida: Path) -> Path:
    cats = [l["category"] for l in dashboard]
    receitas = [float(l["revenue"]) for l in dashboard]
    pct = [l["pct_share"] for l in dashboard]

    fig, ax = plt.subplots(figsize=(8, 4.5))
    barras = ax.bar(cats, receitas, color=AZUL, width=0.6)
    ax.set_title("Receita por categoria (MercadoFacil)", fontsize=13, fontweight="bold", color=CINZA)
    ax.set_ylabel("Receita (R$)", color=CINZA)
    ax.set_xlabel("Categoria", color=CINZA)
    ax.spines[["top", "right"]].set_visible(False)
    ax.margins(y=0.15)
    for b, r, p in zip(barras, receitas, pct):
        ax.text(b.get_x() + b.get_width() / 2, b.get_height(),
                f"R$ {r:,.2f}\n({p}%)", ha="center", va="bottom", fontsize=9, color=CINZA)
    fig.tight_layout()
    caminho = saida / "receita_por_categoria.png"
    fig.savefig(caminho, dpi=120)
    plt.close(fig)
    return caminho


def grafico_funil(event_counts: dict, saida: Path) -> Path:
    ordem = ["view", "add_to_cart", "purchase"]
    rotulos = ["Visualização", "Carrinho", "Compra"]
    valores = [event_counts.get(k, 0) for k in ordem]

    fig, ax = plt.subplots(figsize=(8, 4.5))
    barras = ax.barh(rotulos[::-1], valores[::-1], color=[AZUL, AZUL_CLARO, "#c9ddf0"][::-1])
    ax.set_title("Funil de eventos (view → add_to_cart → purchase)",
                 fontsize=13, fontweight="bold", color=CINZA)
    ax.set_xlabel("Quantidade de eventos", color=CINZA)
    ax.spines[["top", "right"]].set_visible(False)
    base = valores[0] or 1
    for b, v in zip(barras, valores[::-1]):
        ax.text(b.get_width(), b.get_y() + b.get_height() / 2,
                f"  {v}  ({v/base*100:.1f}% das views)", va="center", fontsize=9, color=CINZA)
    ax.margins(x=0.18)
    fig.tight_layout()
    caminho = saida / "funil_eventos.png"
    fig.savefig(caminho, dpi=120)
    plt.close(fig)
    return caminho


def main() -> int:
    parser = argparse.ArgumentParser(description="Gera os gráficos da documentação.")
    parser.add_argument("--resultados", required=True, help="diretório com as saídas do pipeline")
    parser.add_argument("--saida", default="docs/img", help="diretório dos PNGs")
    args = parser.parse_args()

    resultados = Path(args.resultados)
    saida = Path(args.saida)
    saida.mkdir(parents=True, exist_ok=True)

    dashboard = _ler_dashboard(resultados / "dashboard_dataset.csv")
    resumo = json.loads((resultados / "pipeline_summary.json").read_text(encoding="utf-8"))

    c1 = grafico_receita(dashboard, saida)
    c2 = grafico_funil(resumo["event_counts"], saida)
    print("gráficos gerados:", c1, c2)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
