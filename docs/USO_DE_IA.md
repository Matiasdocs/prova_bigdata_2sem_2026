# Relatório de uso de IA

Este documento relata, de forma completa e coerente com o histórico (ver
`docs/ia/`), como ferramentas de IA foram usadas na construção da solução.

## Ferramenta e forma de uso

- **Ferramenta:** assistente de IA (Claude), usado de forma agêntica (com acesso
  a um ambiente para gerar arquivos, rodar código e testar).
- **Papel da IA:** apoiar a implementação dos 11 estágios, do job de ETL, da
  infraestrutura Terraform e da documentação, sempre a partir do contrato do
  enunciado.
- **Papel do aluno:** definir o escopo, revisar as decisões, validar as saídas
  contra os valores esperados e conduzir a parte de nuvem (credenciais do
  Learner Lab, `terraform apply`, execução do Glue, Athena e coleta de
  evidências) — itens que a IA não executa.

## Onde a IA ajudou

1. **Estrutura e Interface de Execução:** esqueleto do pacote `src/mercadofacil`,
   `run.sh`, `Dockerfile` (Python 3.10 + JDK 17 + versões pinadas) e `cli.py`.
2. **Estágios (Parte A):** implementação de cada estágio seguindo o paradigma
   exigido (MapReduce explícito, Spark Structured Streaming, modelo de documento
   com round-trip, Spark RDD, Spark SQL, scikit-learn, léxico de NLP, ranking,
   participação percentual, pipeline integrado, API HTTP).
3. **Nuvem (Parte B):** job PySpark (silver com quarentena + gold), Terraform
   (contorno da SCP do bucket, Glue DB/Job/Crawler com LabRole), scripts de
   execução e `REGRAS_SILVER.md`.
4. **Documentação (Parte C):** fundamentos, modelo dimensional, visualização,
   planejamento, análise, API, decisões e esta relatoria.
5. **Testes e validação:** suíte `pytest` (incluindo a propriedade de round-trip
   do NoSQL com Hypothesis) e um “oráculo” em Python puro para conferir, valor a
   valor, as saídas dos estágios.

## Como as saídas foram verificadas

- Um **oráculo independente** (Python puro + leitura de Parquet) recomputou os
  valores esperados de cada estágio; as saídas do `run.sh` foram comparadas a
  ele (receita por categoria, por usuário, contagens, sentimento, acurácia etc.).
- O **job de ETL** foi rodado localmente, inclusive com um conjunto **sujo** de
  propósito, para confirmar as regras de silver e os motivos de quarentena.
- A **API** foi exercitada em todos os endpoints e casos de erro (404/405).
- O **Terraform** teve o HCL validado (parse e alinhamento de formatação); o
  `fmt`/`validate`/`plan` finais são rodados no ambiente da correção/Lab.

## Limitações e cuidados

- A IA **não** executou a parte AWS (credenciais, `apply`, Glue, Athena,
  evidências) — isso é feito pelo aluno no Learner Lab.
- O ambiente de desenvolvimento usou versões mais novas de algumas bibliotecas
  que as pinadas; a reprodução oficial se dá no container do `Dockerfile`. A
  acurácia do ML pode variar marginalmente entre versões de scikit-learn, mas a
  configuração fixada (seed e split) mantém o resultado estável.
- Todas as decisões técnicas foram revisadas e justificadas em `DECISOES.md`.

## Registros

Os registros das interações estão em [`docs/ia/`](ia/).
