# API de consulta (local)

Serviço HTTP de **leitura** sobre as saídas do pipeline. Sobe em primeiro plano,
em `0.0.0.0`, lê os arquivos na inicialização e só responde consultas (não
escreve nada). Implementado com a biblioteca padrão (`http.server` +
`ThreadingHTTPServer`), sem dependências externas — funciona no container, sem
rede e sem AWS. Justificativa da escolha em [`DECISOES.md`](DECISOES.md).

## Como subir

```bash
./run.sh api --input <diretório> [--port <porta>]   # porta padrão: 8000
```

O `<diretório>` deve conter as saídas dos estágios anteriores:
`revenue_by_category.csv`, `top_categories.csv`, `dashboard_dataset.csv` e
`pipeline_summary.json`. A API fica pronta (responde `/health`) em poucos
segundos (requisito: até 30 s).

Exemplo de preparação do diretório e subida:

```bash
mkdir -p /tmp/saidas
./run.sh sql      --input data/amostra                       --output /tmp/saidas/revenue_by_category.csv
./run.sh dw       --input /tmp/saidas/revenue_by_category.csv --output /tmp/saidas/top_categories.csv
./run.sh viz      --input /tmp/saidas/top_categories.csv      --output /tmp/saidas/dashboard_dataset.csv
./run.sh pipeline --input data/amostra                       --output /tmp/saidas/pipeline_summary.json
./run.sh api      --input /tmp/saidas --port 8000
```

## Contrato dos endpoints

Todas as respostas são **JSON em UTF-8 com chaves ordenadas**.

| Método e caminho | Status | Resposta |
|------------------|:------:|----------|
| `GET /health` | 200 | `{"status": "ok"}` |
| `GET /receita-por-categoria` | 200 | lista de `{"category", "revenue"}` ordenada por `category` |
| `GET /receita-por-categoria/{categoria}` | 200 / 404 | objeto `{"category", "revenue"}`; se não existir, `404` com `{"erro": ...}` |
| `GET /top-categorias` | 200 | lista de `{"category", "revenue", "rank", "pct_share"}` ordenada por `rank` |
| `GET /resumo` | 200 | conteúdo de `pipeline_summary.json` |
| qualquer caminho desconhecido | 404 | `{"erro": ...}` |
| método diferente de GET | 405 | `{"erro": ...}` |

Formatos: `revenue` e `pct_share` são **texto com 2 casas** (ex.: `"885.52"`);
`rank` é **inteiro**.

## Exemplos de requisição e resposta

```bash
$ curl -s localhost:8000/health
{"status": "ok"}

$ curl -s localhost:8000/receita-por-categoria
[{"category": "eletronicos", "revenue": "679.58"},
 {"category": "livros", "revenue": "885.52"},
 {"category": "moda", "revenue": "251.16"}]

$ curl -s localhost:8000/receita-por-categoria/livros
{"category": "livros", "revenue": "885.52"}

$ curl -s -w '\n%{http_code}\n' localhost:8000/receita-por-categoria/inexistente
{"erro": "categoria não encontrada: inexistente"}
404

$ curl -s localhost:8000/top-categorias
[{"category": "livros", "pct_share": "48.76", "rank": 1, "revenue": "885.52"},
 {"category": "eletronicos", "pct_share": "37.42", "rank": 2, "revenue": "679.58"},
 {"category": "moda", "pct_share": "13.83", "rank": 3, "revenue": "251.16"}]

$ curl -s localhost:8000/resumo
{"categorias_ranqueadas": ["livros", "eletronicos", "moda"], ... }

$ curl -s -w '\n%{http_code}\n' -X POST localhost:8000/health
{"erro": "método não permitido: POST"}
405
```

## Concorrência

`ThreadingHTTPServer` atende cada requisição em uma *thread* própria, de modo
que vários clientes são servidos em paralelo. Como os dados são carregados uma
vez na inicialização e as requisições são apenas leitura, não há estado
compartilhado mutável — o acesso concorrente é seguro.

## Testes

`tests/test_api.py` sobe o servidor numa porta efêmera e exercita todos os
endpoints e os erros (404 de caminho e de categoria, 405 de método).
