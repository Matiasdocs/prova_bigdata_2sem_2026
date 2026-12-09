"""Gera o desenho de arquitetura (`docs/img/arquitetura.png` e `.svg`).

Mostra as camadas, o fluxo dos dados da origem ao consumo e onde cada
componente roda (local ou nuvem). O próprio script é a fonte editável
(junto do SVG vetorial).
"""
from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

LOCAL = "#2f6db0"
LOCAL_BG = "#eaf1f9"
NUVEM = "#b4690e"
NUVEM_BG = "#fbf0e2"
ORIG = "#2e7d4f"
ORIG_BG = "#e8f4ec"
CINZA = "#333333"


def caixa(ax, x, y, w, h, texto, cor, bg, fs=9, bold=False):
    ax.add_patch(
        FancyBboxPatch(
            (x, y), w, h,
            boxstyle="round,pad=0.02,rounding_size=0.08",
            linewidth=1.4, edgecolor=cor, facecolor=bg,
        )
    )
    ax.text(x + w / 2, y + h / 2, texto, ha="center", va="center",
            fontsize=fs, color=CINZA, fontweight="bold" if bold else "normal")


def regiao(ax, x, y, w, h, titulo, cor):
    ax.add_patch(
        FancyBboxPatch(
            (x, y), w, h,
            boxstyle="round,pad=0.02,rounding_size=0.06",
            linewidth=1.8, edgecolor=cor, facecolor="none", linestyle="--",
        )
    )
    ax.text(x + 0.12, y + h - 0.22, titulo, ha="left", va="top",
            fontsize=10.5, color=cor, fontweight="bold")


def seta(ax, p1, p2, cor=CINZA):
    ax.add_patch(
        FancyArrowPatch(p1, p2, arrowstyle="-|>", mutation_scale=14,
                        linewidth=1.3, color=cor, shrinkA=2, shrinkB=2)
    )


def main() -> int:
    fig, ax = plt.subplots(figsize=(14, 8))
    ax.set_xlim(0, 14)
    ax.set_ylim(0, 8)
    ax.axis("off")

    ax.text(7, 7.7, "Arquitetura do pipeline de dados — MercadoFacil",
            ha="center", fontsize=15, fontweight="bold", color=CINZA)

    # ---- Origem ----
    regiao(ax, 0.2, 2.3, 2.3, 3.2, "ORIGEM", ORIG)
    caixa(ax, 0.45, 4.3, 1.8, 0.8, "gerar_dados.py\n(determinístico, seed 42)", ORIG, ORIG_BG, 8, True)
    caixa(ax, 0.45, 3.4, 1.8, 0.6, "Amostra local\n(data/amostra)", ORIG, ORIG_BG, 8)
    caixa(ax, 0.45, 2.55, 1.8, 0.6, "Dataset em escala\n(5M eventos)", ORIG, ORIG_BG, 8)

    # ---- Ambiente Local (container Docker) ----
    regiao(ax, 2.9, 0.5, 5.2, 6.7, "AMBIENTE LOCAL — container Docker (Python 3.10 + JDK 17)", LOCAL)
    caixa(ax, 3.1, 6.1, 4.8, 0.55, "run.sh  —  Interface de Execução (11 estágios)", LOCAL, "#dce9f6", 9, True)

    estagios = [
        ("wordcount\n(MapReduce)", 3.15), ("stream\n(Spark Streaming)", 4.35),
        ("nosql\n(documento)", 5.55), ("rdd\n(Spark RDD)", 6.75),
    ]
    for t, x in estagios:
        caixa(ax, x, 5.25, 1.1, 0.7, t, LOCAL, LOCAL_BG, 7.5)
    estagios2 = [
        ("sql\n(Spark SQL)", 3.15), ("ml\n(sklearn)", 4.35),
        ("nlp\n(léxico)", 5.55), ("dw / viz\n(ranking)", 6.75),
    ]
    for t, x in estagios2:
        caixa(ax, x, 4.45, 1.1, 0.7, t, LOCAL, LOCAL_BG, 7.5)

    caixa(ax, 3.3, 3.5, 2.1, 0.7, "pipeline\n(orquestra os estágios)", LOCAL, "#dce9f6", 8.5, True)
    caixa(ax, 5.7, 3.5, 2.1, 0.7, "pipeline_summary.json\nrevenue_by_category.csv …", LOCAL, LOCAL_BG, 7.5)

    caixa(ax, 3.3, 2.4, 4.5, 0.7, "API HTTP local (ThreadingHTTPServer, porta 8000)\n/health  /receita-por-categoria  /top-categorias  /resumo", LOCAL, "#dce9f6", 8, True)

    caixa(ax, 3.3, 1.35, 2.1, 0.7, "Job de ETL (modo local)\nsilver + gold em disco", LOCAL, LOCAL_BG, 7.5)
    caixa(ax, 5.7, 1.35, 2.1, 0.7, "docs/img/*.png\n(gráficos)", LOCAL, LOCAL_BG, 7.5)

    # ---- Nuvem AWS ----
    regiao(ax, 8.5, 0.5, 5.3, 6.7, "NUVEM — AWS Academy Learner Lab (us-east-1)", NUVEM)
    caixa(ax, 8.7, 5.9, 4.9, 0.75, "Terraform (provider 5.31.0) — provisiona tudo\nbucket via CLI (SCP), Glue DB/Job/Crawler com LabRole", NUVEM, "#f6e6d2", 8, True)

    caixa(ax, 8.75, 4.9, 1.45, 0.7, "S3 raw/\n(dataset escala)", NUVEM, NUVEM_BG, 7.5)
    caixa(ax, 10.35, 4.9, 1.5, 0.7, "Glue Job\n(glueetl 4.0)", NUVEM, "#f6e6d2", 8, True)
    caixa(ax, 12.0, 4.9, 1.55, 0.7, "S3 silver/\n+ quarentena/", NUVEM, NUVEM_BG, 7.5)

    caixa(ax, 8.75, 3.9, 1.45, 0.7, "S3 gold/\n(2+ tabelas)", NUVEM, NUVEM_BG, 7.5)
    caixa(ax, 10.35, 3.9, 1.5, 0.7, "Glue Crawler", NUVEM, "#f6e6d2", 8, True)
    caixa(ax, 12.0, 3.9, 1.55, 0.7, "Glue Data\nCatalog", NUVEM, NUVEM_BG, 7.5)

    caixa(ax, 10.0, 2.7, 2.3, 0.8, "Amazon Athena\n(consulta SQL sobre a gold)", NUVEM, "#f6e6d2", 8.5, True)
    caixa(ax, 9.3, 1.5, 3.7, 0.7, "Evidências (prints): sts, apply, S3, job, Athena, destroy", NUVEM, NUVEM_BG, 7.5)

    # ---- Consumo (rótulo) ----
    ax.text(7, 0.2, "Fluxo: Origem → processamento (local e nuvem) → consumo (API local, Athena, gráficos)",
            ha="center", fontsize=9, style="italic", color=CINZA)

    # ---- Setas de fluxo ----
    seta(ax, (2.35, 3.7), (3.1, 3.85))           # amostra -> local
    seta(ax, (2.35, 2.85), (8.75, 5.25))          # escala -> S3 raw
    seta(ax, (5.4, 3.5), (5.7, 3.5))              # pipeline -> saidas (mesma faixa)
    seta(ax, (6.75, 3.85), (5.9, 3.5), LOCAL)     # saidas <- estagios
    seta(ax, (6.75, 3.5), (6.75, 3.1), LOCAL)     # saidas -> API
    seta(ax, (10.2, 5.25), (10.35, 5.25), NUVEM)  # raw -> job
    seta(ax, (11.85, 5.25), (12.0, 5.25), NUVEM)  # job -> silver
    seta(ax, (10.3, 4.9), (9.6, 4.6), NUVEM)      # job -> gold
    seta(ax, (10.2, 4.25), (10.35, 4.25), NUVEM)  # gold -> crawler
    seta(ax, (11.85, 4.25), (12.0, 4.25), NUVEM)  # crawler -> catalog
    seta(ax, (12.1, 3.9), (11.6, 3.5), NUVEM)     # catalog -> athena
    seta(ax, (9.5, 3.9), (10.6, 3.5), NUVEM)      # gold -> athena

    saida = Path("docs/img")
    saida.mkdir(parents=True, exist_ok=True)
    fig.savefig(saida / "arquitetura.png", dpi=120, bbox_inches="tight")
    fig.savefig(saida / "arquitetura.svg", bbox_inches="tight")
    plt.close(fig)
    print("arquitetura gerada em docs/img/arquitetura.png e .svg")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
