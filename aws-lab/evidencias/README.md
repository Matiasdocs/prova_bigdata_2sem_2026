# Evidências da execução na AWS (Learner Lab)

Coloque aqui **um print para cada item**, com número da conta, chaves e tokens
**mascarados** e com **data e hora visíveis** (timestamp do comando ou do
console). Os prints devem mostrar que a execução foi no Learner Lab (identidade
da `LabRole`/`voclabs`) e o console em `us-east-1`.

| # | Arquivo sugerido | O que deve mostrar |
|---|------------------|--------------------|
| 1 | `01_sts_get_caller_identity.png` | `aws sts get-caller-identity` (sessão da LabRole/voclabs) |
| 2 | `02_terraform_apply.png` | `terraform apply` concluído (Apply complete!) |
| 3 | `03_s3_ls_raw.png` | `aws s3 ls s3://<bucket>/raw/ --recursive --summarize` com o volume |
| 4 | `04_glue_job_succeeded.png` | Glue Job em `SUCCEEDED` (console ou `get-job-run`) |
| 5 | `05_athena_gold.png` | consulta no Athena sobre a gold, com o resultado |
| 6 | `06_terraform_destroy.png` | `terraform destroy` concluído (Destroy complete!) |

Opcional (bônus): se usar um serviço ativo extra do Lab, adicione a evidência
correspondente e justifique o ganho em `../nuvem.md`.

> Dica: para mascarar o número da conta use, por exemplo,
> `aws sts get-caller-identity | sed 's/[0-9]\{12\}/XXXXXXXXXXXX/g'` antes do print,
> ou borre no editor de imagem.
