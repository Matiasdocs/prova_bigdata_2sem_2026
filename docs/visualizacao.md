# Visualização

Os gráficos abaixo foram gerados por `scripts/gerar_graficos.py` a partir das
saídas reais do pipeline sobre a amostra (`dashboard_dataset.csv` e
`pipeline_summary.json`). Para reproduzir:

```bash
# com as saídas dos estágios dw/viz/pipeline em <dir>
python scripts/gerar_graficos.py --resultados <dir> --saida docs/img
```

## Gráfico 1 — Receita por categoria

![Receita por categoria](img/receita_por_categoria.png)

- **Pergunta de negócio:** quais categorias concentram a receita da MercadoFacil?
- **Leitura:** na amostra, `livros` lidera com **R$ 885,52 (48,76%)**, seguida
  de `eletronicos` com **R$ 679,58 (37,42%)**; juntas somam **86%** da receita,
  enquanto `moda` responde por **R$ 251,16 (13,83%)**.
- **Por que barras:** a pergunta compara uma **medida (receita)** entre poucas
  **categorias nominais**. O gráfico de barras é o mais eficaz para comparação
  de magnitude entre categorias discretas — o comprimento da barra é lido com
  precisão, melhor que ângulos (pizza) quando o objetivo é ranquear e comparar.

## Gráfico 2 — Funil de eventos

![Funil de eventos](img/funil_eventos.png)

- **Pergunta de negócio:** onde a MercadoFacil perde o cliente no caminho até a
  compra?
- **Leitura:** dos **40** eventos de visualização, **14 (35%)** viram carrinho
  e apenas **6 (15%)** viram compra. A maior queda está entre *view* e
  *carrinho* (perda de 65%), indicando que o esforço inicial deve focar em levar
  o cliente da vitrine ao carrinho.
- **Por que barras horizontais em funil:** as etapas têm **ordem natural**
  (view → cart → purchase) e magnitudes decrescentes; barras horizontais
  ordenadas tornam a queda entre etapas imediatamente visível e comportam os
  rótulos de etapa sem cortar texto, comunicando o funil melhor que um gráfico
  de linha (não há continuidade temporal) ou de pizza (não há parte-do-todo).

> Observação: os percentuais e valores mudam no dataset em escala; o script é o
> mesmo e regenera os gráficos a partir das novas saídas.
