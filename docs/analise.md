# Análise

## Resultados na amostra

Saídas do pipeline integrado (`pipeline_summary.json`) sobre `data/amostra`:

| Métrica | Valor |
|---------|-------|
| Eventos por tipo | `view`: 40, `add_to_cart`: 14, `purchase`: 6 |
| Produtos por categoria | `eletronicos`: 4, `livros`: 3, `moda`: 3 |
| Usuários com receita | 6 |
| Categorias ranqueadas | `livros` > `eletronicos` > `moda` |
| Top categoria | `livros` (R$ 885,52) |
| Acurácia do modelo (ML) | 0,9444 |
| Sentimentos | `neg`: 10, `neu`: 3, `pos`: 2 |

Receita por categoria: `livros` R$ 885,52 · `eletronicos` R$ 679,58 · `moda`
R$ 251,16.

## Resultados em escala

No dataset em escala (5.000.000 de eventos, 250.000 produtos, 1.250.000
reviews), a lógica é a mesma; muda o volume. A receita por categoria em escala é
calculada pela camada **gold** do Glue Job (mesma regra do estágio `sql`),
consultada no Athena — ver `aws-lab/nuvem.md` e as evidências. Com 5 categorias
no catálogo em escala, a gold passa a ter as 5 (contra 3 ativas na amostra, já
que nem toda categoria recebeu compra na amostra pequena). O funil mantém a
proporção de pesos do gerador (6:3:1 ≈ 60%/30%/10% de view/cart/purchase).

## Avaliação crítica do modelo

**Linha de base escolhida: classificador da classe majoritária** (prever sempre
“não converteu”). Justifica-se porque o problema é desbalanceado — na amostra,
`converteu` tem **54 zeros e 6 uns** (só ~10% de conversão, coerente com o peso
1:10 de `purchase`). Num cenário assim, acurácia alta pode ser enganosa, e a
baseline de maioria é o piso honesto de comparação.

| Modelo | Acurácia (teste, 18 exemplos) |
|--------|-------------------------------|
| Baseline (classe majoritária = 0) | 0,8889 (16/18) |
| `DecisionTreeClassifier(random_state=42)` | 0,9444 (17/18) |

Leitura crítica:

- O ganho sobre a baseline é de **1 acerto em 18** — estatisticamente frágil. O
  conjunto de teste da amostra é minúsculo; a diferença não sustenta conclusão
  forte sobre qualidade.
- As features `price`, `price_ratio` e `user_bucket` têm **vínculo causal fraco**
  com a conversão no gerador (o tipo do evento é sorteado por pesos, quase
  independente do preço). Ou seja, boa parte da acurácia vem do **desbalanceamento
  de classes**, não de sinal aprendido.
- Uma árvore sem `max_depth` tende a **superajustar** em dados pequenos; em
  escala, eu avaliaria profundidade máxima, validação cruzada e métricas
  sensíveis a desbalanceamento (precisão/recall/F1 e AUC), não só acurácia.

### Por que `event_type_idx` não pode ser feature

`event_type_idx` vale 0, 1 ou 2 para `view`, `add_to_cart` e `purchase`. O
rótulo `converteu` é **1 se e somente se** `event_type == 'purchase'`, ou seja,
`converteu = 1 ⇔ event_type_idx == 2`. A feature **determina o rótulo**: é
**vazamento de alvo (target leakage)**. Usá-la daria acurácia ~100% trivial, mas
o modelo não aprenderia nada generalizável — em produção, no momento da
predição (antes da compra), esse valor não existiria para a classe que se quer
prever. Por isso as features são apenas `price`, `price_ratio` e `user_bucket`.

## Sentimento calculado vs. `rating`

Cruzando o sentimento do léxico com o `rating` das reviews na amostra:

| Sentimento (léxico) | Ratings observados |
|---------------------|--------------------|
| `pos` | 4 (2 reviews) |
| `neu` | 3 (3 reviews) |
| `neg` | 1 e 2 (10 reviews) |

O alinhamento é **perfeito na amostra**: positivo ↔ nota alta (4–5), neutro ↔
nota 3, negativo ↔ nota baixa (1–2). Isso ocorre porque o gerador **acopla**
rating e sentimento do texto por construção. Em dados reais a relação seria
ruidosa (sarcasmo, nota alta com texto crítico, etc.), mas o resultado confirma
que o léxico captura corretamente a polaridade do vocabulário usado.

## Limitações da abordagem de sentimento

- **Sem tratamento de negação:** é bag-of-words por léxico. “não recomendo”
  funciona só porque `nao` está na lista negativa; mas “não é ruim” contaria
  como negativo erroneamente. Não há janela de negação.
- **Vocabulário fixo e fechado:** palavras fora das listas não pontuam; novas
  gírias ou sinônimos passam batido.
- **Sem normalização:** sensível a acentuação e flexão (“ótima” vs “otima”,
  “recomendei” vs “recomendo”); depende de o texto já vir normalizado.
- **Sem intensidade nem contexto:** “bom” e “excelente” pesam igual; ironia e
  contexto são ignorados.
- **Empates viram `neu`:** inclusive 0×0, o que agrupa “sem polaridade” com
  “ambíguo”.

## O que eu melhoraria

- **NLP:** normalizar (minúsculas, remoção de acento, lematização), tratar
  negação por janela, e migrar para um modelo supervisionado (TF-IDF +
  regressão logística, ou um modelo de linguagem) treinado com o `rating` como
  rótulo fraco.
- **ML de conversão:** incluir features com sinal real (histórico do usuário,
  recência, categoria, horário), controlar profundidade da árvore, usar
  validação cruzada e avaliar com F1/AUC dado o desbalanceamento.
- **Escala:** medir desempenho e custo do pipeline em escala (ver estimativa de
  1 TB por base em `aws-lab/nuvem.md`) e particionar a fato por data para
  baratear as consultas.
