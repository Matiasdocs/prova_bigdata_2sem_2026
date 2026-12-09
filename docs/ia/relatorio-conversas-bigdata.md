# Relatório técnico — Conversas sobre Big Data, Docker, Spark, AWS Glue e Athena

## 1. Objetivo e escopo

Este documento organiza o material fornecido sobre os testes e a execução do projeto de Big Data. O conteúdo reúne:

- o registro de execução dos testes automatizados em Docker;
- o erro de inicialização do Spark com `--network none`;
- as perguntas feitas durante a resolução dos problemas;
- as respostas atribuídas ao Claude Opus 4.8 no material fornecido;
- as decisões técnicas, alternativas consideradas e validações registradas;
- a questão do encerramento do AWS Glue com `SystemExit: 0`;
- o problema de formatação do argumento `--arguments` no comando `aws glue start-job-run`;
- a apresentação dos resultados do Athena;
- o tratamento de uma evidência que continha o número da conta AWS.

**Critério de fidelidade:** as perguntas, respostas, contextos, decisões e validações abaixo foram mantidos conforme aparecem no arquivo recebido. O material de origem não contém uma transcrição integral em formato de diálogo para todos os assuntos: em alguns pontos, apresenta um resumo da pergunta e da resposta. Portanto, este relatório não inventa falas adicionais nem atribui ao Claude frases que não estejam registradas no arquivo.

## 2. Visão geral dos assuntos registrados

### 2.1. Docker, Spark e resolução de hostname

O primeiro registro apresenta uma execução de `pytest` dentro do Docker com a opção `--network none`. O resultado foi de 18 testes aprovados, quatro falhas e três erros. As ocorrências relacionadas ao Spark exibiram `JAVA_GATEWAY_EXITED` e `UnknownHostException`, apontando para a impossibilidade de resolver o hostname do container.

A solução registrada foi definir `SPARK_LOCAL_IP=127.0.0.1` no Dockerfile. A escolha foi feita porque a variável passa a valer para os diferentes estágios, testes e API, ao contrário de uma alteração limitada ao `run.sh`. O material registra que, após o rebuild, os testes passaram: `25 passed`.

### 2.2. AWS Glue e `SystemExit: 0`

O segundo assunto trata de um Glue Job marcado como `FAILED`, apesar de o ETL ter retornado código zero. A causa registrada foi o uso de `raise SystemExit(main())` no entrypoint. A correção foi deixar o script terminar normalmente em caso de sucesso e reservar a elevação de `SystemExit` para situações de erro.

O arquivo também registra que o script era publicado no S3 por meio de `aws_s3_object`, com `etag = filemd5(...)`, e que um `terraform apply` republicou a alteração. Após a nova execução, o Glue Job ficou como `SUCCEEDED`, sem quebrar os 25 testes locais.

### 2.3. Argumento `--arguments` no AWS CLI

O terceiro assunto documenta o erro `ParamValidation: expected one argument` ao iniciar um Glue Job. A resposta registrada explica que o valor começava com `--`, fazendo o CLI interpretá-lo como uma nova opção. A correção foi usar a forma com sinal de igual: `--arguments="--bucket=...,--regiao=..."`.

Também foi identificado no material o mesmo padrão de problema no arquivo `aws-lab/scripts/aws_pipeline.sh`, que deveria ser ajustado antes do PR.

### 2.4. Resultado do Athena

O quarto assunto trata da saída pouco legível de `get-query-results --output table`. O registro informa que a consulta havia funcionado e que o valor `5131745.77` já aparecia como moda. O problema era a apresentação da estrutura `ResultSet/ColumnInfo` e a paginação do AWS CLI.

A forma indicada para obter uma saída enxuta foi usar `--query "ResultSet.Rows[*].Data[*].VarCharValue" --output text --no-cli-pager`, além de imprimir data e hora com `echo %date% %time%` antes da consulta. O resultado foi registrado como a Evidência 5.

### 2.5. Mascaramento da evidência de identidade AWS

O último assunto registrado é o pedido para borrar o número da conta na imagem `01-get-caller-identity.png`. O material informa que a tarja preta foi aplicada nas duas ocorrências do número — na linha `Account` e dentro de `Arn` — preservando `voclabs` e o timestamp. Também registra a conferência visual e a confirmação de que a versão commitada no fork estava mascarada.

## 3. Registro das perguntas e respostas

As seções abaixo reproduzem as perguntas, respostas, contextos, decisões e validações que aparecem no arquivo de origem, sem acrescentar falas não registradas.

### 3.1. Testes quebrando com `JAVA_GATEWAY_EXITED` (Spark + `--network none`)

**Pergunta**

> Rodei docker run --rm --network none prova pytest -q e 7 testes falharam com JAVA_GATEWAY_EXITED / UnknownHostException. Qual a origem e em qual arquivo corrijo?

**Contexto/erro**

18 testes passaram (os não-Spark); as 7 falhas eram todas em Spark, com `java.net.UnknownHostException: <hostname do container>`.

**Resposta registrada**

Na inicialização, o Spark chama `InetAddress.getLocalHost()` e tenta resolver o hostname do container; com `--network none` esse nome não resolve, a JVM morre e o PySpark reporta `JAVA_GATEWAY_EXITED`. É problema de ambiente/resolução de hostname, não da lógica. Corrigir forçando o loopback com a variável de ambiente `SPARK_LOCAL_IP=127.0.0.1`. Primeiro validei que, sem o `--network none`, tudo passava (25/25), provando que a lógica estava certa.

**Alternativas discutidas**

- Colocar a variável no `run.sh` (cobre só o que passa pelo `run.sh`).
- Usar `spark.driver.bindAddress`/`spark.driver.host` no `spark_util.py`.

**Decisão registrada**

Escolhi o Dockerfile porque a variável entra na imagem e vale pra todos os estágios, testes e API.

**O que foi aproveitado ou descartado**

- Aproveitado: `SPARK_LOCAL_IP` no Dockerfile.
- Descartados: `run.sh` e `spark_util.py`, por cobertura.

**Validação**

Rebuild + `docker run --network none pytest -q` → `25 passed`.

### 3.2. Job do Glue falhando com `SystemExit: 0`

**Pergunta**

> O Glue Job deu FAILED. A ErrorMessage é só SystemExit: 0. O que é isso?

**Contexto/erro**

O ETL rodou e retornou 0, mas o job ficou FAILED.

**Resposta registrada**

O Glue trata qualquer `SystemExit` levantado como término anormal — mesmo código 0. O culpado era o entrypoint:

```python
if __name__ == "__main__":
    raise SystemExit(main())
```

Essa linha é boa localmente (repassa o código de saída pro `run.sh`), mas no Glue se vira contra. Princípio do fix: só levantar `SystemExit` em erro (código ≠ 0); no sucesso, deixar o script terminar normalmente.

**Como re-publicar**

Como o script é versionado via `aws_s3_object` com `etag = filemd5(...)`, um `terraform apply` re-sobe o script sozinho; os dados do `raw/` já estavam no S3.

**Validação**

Reeditei o entrypoint, `terraform apply` (1 changed), re-disparei o job → `SUCCEEDED`; o fix não quebrou os 25 testes locais.

### 3.3. `--arguments: expected one argument` no `start-job-run`

**Pergunta**

> Colei o comando aws glue start-job-run ... --arguments "--bucket=...,--regiao=..." e deu ParamValidation: expected one argument.

**Resposta registrada**

Como o valor começa com `--`, o CLI acha que é uma nova opção e diz que faltou argumento. Corrigir juntando com `=`:

```bash
--arguments="--bucket=...,--regiao=..."
```

Também apontei que o mesmo bug está no meu `aws-lab/scripts/aws_pipeline.sh` (forma com espaço) e precisa ser ajustado antes do PR.

**Validação**

O comando com `=` retornou o `JobRunId` normalmente, e o job depois chegou a `SUCCEEDED`.

### 3.4. Saída do Athena ilegível

**Pergunta**

> A saída do get-query-results --output table veio cheia de ResultSet/ColumnInfo e com -- Mais --. Essa é a evidência?

**Resposta registrada**

A consulta funcionou (já apareceu moda `5131745.77`); a bagunça era o `--output table` mostrando a estrutura inteira mais o paginador do AWS CLI. Pra um print limpo:

```bash
--query "ResultSet.Rows[*].Data[*].VarCharValue" --output text --no-cli-pager
```

E:

```bat
echo %date% %time%
```

antes, para ter timestamp.

**Validação**

Saiu a lista enxuta (5 categorias + receita, ordenada) → virou a Evidência 5.

### 3.5. Mascaramento da evidência `01-get-caller-identity.png`

**Pergunta**

> borra pra mim e me manda a foto correta

**Resposta registrada**

Era sobre a evidência `01-get-caller-identity.png`, que ainda mostrava o número da conta. Eu fiz o mascaramento — apliquei a tarja preta sobre o número da conta nas duas ocorrências (na linha "Account" e dentro do "Arn"), preservando o voclabs e o timestamp, e devolvi o arquivo `01-get-caller-identity.png` já tarjado. Foi a única vez em que produzi o artefato (edição de imagem); no resto só expliquei/revisei.

**Validação**

Abri a imagem tarjada e conferi visualmente que o número da conta estava coberto nos dois lugares e que voclabs e a data/hora continuavam legíveis; depois confirmei no fork que a versão commitada estava mascarada.

## 4. Linha do tempo técnica consolidada

| Etapa | Problema observado | Causa registrada | Solução/decisão | Resultado registrado |
|---|---|---|---|---|
| Testes Docker/Spark | `JAVA_GATEWAY_EXITED` e `UnknownHostException` com `--network none` | O hostname do container não era resolvido durante a inicialização do Spark | Definir `SPARK_LOCAL_IP=127.0.0.1` no Dockerfile | `25 passed` |
| AWS Glue | Job `FAILED` com `SystemExit: 0` | O entrypoint levantava `SystemExit` mesmo em sucesso | Só levantar `SystemExit` em erro; terminar normalmente em sucesso | Job `SUCCEEDED`; 25 testes locais preservados |
| AWS CLI / Glue | `ParamValidation: expected one argument` | Valor de `--arguments` começava com `--` e era interpretado como nova opção | Usar `--arguments="..."` | `JobRunId` retornado e job `SUCCEEDED` |
| Athena | Saída `table` extensa e paginada | Formato de saída e paginador do CLI | Usar `--query`, `--output text` e `--no-cli-pager`; registrar timestamp | Lista de cinco categorias + receita; Evidência 5 |
| Evidência AWS | Número da conta visível na imagem | Informação da conta aparecia em `Account` e `Arn` | Aplicar tarja preta nas duas ocorrências | Imagem conferida e versão commitada mascarada |

## 5. Arquivos, comandos e elementos técnicos citados

| Elemento | Finalidade/contexto descrito no material |
|---|---|
| `Dockerfile` | Local escolhido para definir `SPARK_LOCAL_IP=127.0.0.1` |
| `run.sh` | Alternativa considerada, mas descartada por cobrir apenas execuções que passam por ele |
| `spark_util.py` | Alternativa considerada: configurar `spark.driver.bindAddress`/`spark.driver.host` |
| `tests/test_job_etl.py` | Arquivo em que o fixture `spark` chama `SparkSession.builder...getOrCreate()` |
| `tests/test_integracao_spark.py` | Testes de integração dos estágios RDD, SQL, stream e pipeline |
| `aws_s3_object` | Recurso citado na publicação do script do Glue |
| `terraform apply` | Comando usado para republicar o script alterado |
| `aws-lab/scripts/aws_pipeline.sh` | Script em que foi identificado o mesmo problema de formatação de `--arguments` |
| `01-get-caller-identity.png` | Evidência que recebeu o mascaramento do número da conta |
| `SPARK_LOCAL_IP=127.0.0.1` | Variável escolhida para forçar o endereço local do Spark |
| `--no-cli-pager` | Opção usada para evitar a paginação da saída do AWS CLI |

## 6. Resultados e validações registrados

- Execução inicial com `--network none`: 18 testes passaram, quatro falharam e três apresentaram erro.
- Execução sem `--network none`: 25/25 testes passaram.
- Após a alteração no Dockerfile e rebuild: 25 testes passaram com `--network none`.
- Após a correção do entrypoint e republicação via Terraform: Glue Job `SUCCEEDED`.
- Após a correção de `--arguments`: o comando retornou `JobRunId` e o job chegou a `SUCCEEDED`.
- Após ajustar a saída do Athena: foi obtida uma lista enxuta com cinco categorias e receita, usada como Evidência 5.
- Após o mascaramento da imagem: o número da conta estava coberto nas duas ocorrências, enquanto `voclabs` e o timestamp continuaram legíveis; a versão commitada no fork foi conferida.

## 7. Observação sobre a fidelidade do registro

O arquivo de origem contém o log técnico extenso da execução do pytest e, ao final, registros resumidos de perguntas, respostas e validações. Não há no arquivo uma transcrição literal de todas as mensagens de uma conversa contínua, nem o conteúdo integral de cada resposta em formato de chat. Este relatório preserva o texto e os dados disponíveis e organiza os registros em formato de documentação técnica, sem preencher lacunas com falas inventadas.

---

# APÊNDICE A — Conteúdo original fornecido

A seguir está o conteúdo original completo, preservado como recebido, incluindo o log do pytest e os registros finais de perguntas e respostas.

```text
Testes quebrando com JAVA_GATEWAY_EXITED (Spark + --network none)
erro:
C:\Users\Usuário\Desktop\prova_bigdata_2sem_2026>docker run --rm --network none prova pytest -q
..............FFFFEEE....                                                [100%]
==================================== ERRORS ====================================
___________________ ERROR at setup of test_marcar_rejeicoes ____________________

    @pytest.fixture(scope="module")
    def spark():
        from pyspark.sql import SparkSession

        s = (
            SparkSession.builder.appName("test-etl")
            .master("local[1]")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.ui.enabled", "false")
>           .getOrCreate()
        )

tests/test_job_etl.py:31:
_ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _
/usr/local/lib/python3.10/site-packages/pyspark/sql/session.py:497: in getOrCreate
    sc = SparkContext.getOrCreate(sparkConf)
/usr/local/lib/python3.10/site-packages/pyspark/context.py:515: in getOrCreate
    SparkContext(conf=conf or SparkConf())
/usr/local/lib/python3.10/site-packages/pyspark/context.py:201: in __init__
    SparkContext._ensure_initialized(self, gateway=gateway, conf=conf)
/usr/local/lib/python3.10/site-packages/pyspark/context.py:436: in _ensure_initialized
    SparkContext._gateway = gateway or launch_gateway(conf)
_ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _

conf = <pyspark.conf.SparkConf object at 0x7430a433c5b0>
popen_kwargs = {'env': {'GPG_KEY': 'A035C8C19219BA821ECEA86B64E628F8D684696D', 'HOME': '/root', 'HOSTNAME': '7d1f5e810714', 'JAVA_HOME': '/opt/java', ...}, 'preexec_fn': <function launch_gateway.<locals>.preexec_func at 0x7430cb135120>, 'stdin': -1}

    def launch_gateway(conf=None, popen_kwargs=None):
        """
        launch jvm gateway

        Parameters
        ----------
        conf : :py:class:`pyspark.SparkConf`
            spark configuration passed to spark-submit
        popen_kwargs : dict
            Dictionary of kwargs to pass to Popen when spawning
            the py4j JVM. This is a developer feature intended for use in
            customizing how pyspark interacts with the py4j JVM (e.g., capturing
            stdout/stderr).

        Returns
        -------
        ClientServer or JavaGateway
        """
        if "PYSPARK_GATEWAY_PORT" in os.environ:
            gateway_port = int(os.environ["PYSPARK_GATEWAY_PORT"])
            gateway_secret = os.environ["PYSPARK_GATEWAY_SECRET"]
            # Process already exists
            proc = None
        else:
            SPARK_HOME = _find_spark_home()
            # Launch the Py4j gateway using Spark's run command so that we pick up the
            # proper classpath and settings from spark-env.sh
            on_windows = platform.system() == "Windows"
            script = "./bin/spark-submit.cmd" if on_windows else "./bin/spark-submit"
            command = [os.path.join(SPARK_HOME, script)]
            if conf:
                for k, v in conf.getAll():
                    command += ["--conf", "%s=%s" % (k, v)]
            submit_args = os.environ.get("PYSPARK_SUBMIT_ARGS", "pyspark-shell")
            if os.environ.get("SPARK_TESTING"):
                submit_args = " ".join(["--conf spark.ui.enabled=false", submit_args])
            command = command + shlex.split(submit_args)

            # Create a temporary directory where the gateway server should write the connection
            # information.
            conn_info_dir = tempfile.mkdtemp()
            try:
                fd, conn_info_file = tempfile.mkstemp(dir=conn_info_dir)
                os.close(fd)
                os.unlink(conn_info_file)

                env = dict(os.environ)
                env["_PYSPARK_DRIVER_CONN_INFO_PATH"] = conn_info_file

                # Launch the Java gateway.
                popen_kwargs = {} if popen_kwargs is None else popen_kwargs
                # We open a pipe to stdin so that the Java gateway can die when the pipe is broken
                popen_kwargs["stdin"] = PIPE
                # We always set the necessary environment variables.
                popen_kwargs["env"] = env
                if not on_windows:
                    # Don't send ctrl-c / SIGINT to the Java gateway:
                    def preexec_func():
                        signal.signal(signal.SIGINT, signal.SIG_IGN)

                    popen_kwargs["preexec_fn"] = preexec_func
                    proc = Popen(command, **popen_kwargs)
                else:
                    # preexec_fn not supported on Windows
                    proc = Popen(command, **popen_kwargs)

                # Wait for the file to appear, or for the process to exit, whichever happens first.
                while not proc.poll() and not os.path.isfile(conn_info_file):
                    time.sleep(0.1)

                if not os.path.isfile(conn_info_file):
>                   raise PySparkRuntimeError(
                        error_class="JAVA_GATEWAY_EXITED",
                        message_parameters={},
                    )
E                   pyspark.errors.exceptions.base.PySparkRuntimeError: [JAVA_GATEWAY_EXITED] Java gateway process exited before sending its port number.

/usr/local/lib/python3.10/site-packages/pyspark/java_gateway.py:107: PySparkRuntimeError
---------------------------- Captured stdout setup -----------------------------
ERROR StatusConsoleListener Could not determine local host name
 java.net.UnknownHostException: 7d1f5e810714: 7d1f5e810714: Temporary failure in name resolution
        at java.base/java.net.InetAddress.getLocalHost(InetAddress.java:1671)
        at org.apache.logging.log4j.core.util.NetUtils.getLocalHostname(NetUtils.java:56)
        at org.apache.logging.log4j.core.LoggerContext.lambda$setConfiguration$0(LoggerContext.java:615)
        at java.base/java.util.concurrent.ConcurrentHashMap.computeIfAbsent(ConcurrentHashMap.java:1708)
        at org.apache.logging.log4j.core.LoggerContext.setConfiguration(LoggerContext.java:615)
        at org.apache.logging.log4j.core.LoggerContext.reconfigure(LoggerContext.java:694)
        at org.apache.logging.log4j.core.LoggerContext.setConfigLocation(LoggerContext.java:679)
        at org.apache.spark.internal.Logging.initializeLogging(Logging.scala:139)
        at org.apache.spark.internal.Logging.initializeLogIfNecessary(Logging.scala:114)
        at org.apache.spark.internal.Logging.initializeLogIfNecessary$(Logging.scala:108)
        at org.apache.spark.deploy.SparkSubmit.initializeLogIfNecessary(SparkSubmit.scala:76)
        at org.apache.spark.deploy.SparkSubmit.doSubmit(SparkSubmit.scala:84)
        at org.apache.spark.deploy.SparkSubmit$$anon$2.doSubmit(SparkSubmit.scala:1120)
        at org.apache.spark.deploy.SparkSubmit$.main(SparkSubmit.scala:1129)
        at org.apache.spark.deploy.SparkSubmit.main(SparkSubmit.scala)
Caused by: java.net.UnknownHostException: 7d1f5e810714: Temporary failure in name resolution
        at java.base/java.net.Inet6AddressImpl.lookupAllHostAddr(Native Method)
        at java.base/java.net.InetAddress$PlatformNameService.lookupAllHostAddr(InetAddress.java:934)
        at java.base/java.net.InetAddress.getAddressesFromNameService(InetAddress.java:1543)
        at java.base/java.net.InetAddress$NameServiceAddresses.get(InetAddress.java:852)
        at java.base/java.net.InetAddress.getAllByName0(InetAddress.java:1533)
        at java.base/java.net.InetAddress.getLocalHost(InetAddress.java:1666)
        ... 14 more
---------------------------- Captured stderr setup -----------------------------
ERROR StatusLogger Could not determine local host name
 java.net.UnknownHostException: 7d1f5e810714: 7d1f5e810714: Temporary failure in name resolution
        at java.base/java.net.InetAddress.getLocalHost(InetAddress.java:1671)
        at org.apache.logging.log4j.core.util.NetUtils.getLocalHostname(NetUtils.java:56)
        at org.apache.logging.log4j.core.LoggerContext.lambda$setConfiguration$0(LoggerContext.java:615)
        at java.base/java.util.concurrent.ConcurrentHashMap.computeIfAbsent(ConcurrentHashMap.java:1708)
        at org.apache.logging.log4j.core.LoggerContext.setConfiguration(LoggerContext.java:615)
        at org.apache.logging.log4j.core.LoggerContext.reconfigure(LoggerContext.java:694)
        at org.apache.logging.log4j.core.LoggerContext.reconfigure(LoggerContext.java:711)
        at org.apache.logging.log4j.core.LoggerContext.start(LoggerContext.java:253)
        at org.apache.logging.log4j.core.impl.Log4jContextFactory.getContext(Log4jContextFactory.java:245)
        at org.apache.logging.log4j.core.impl.Log4jContextFactory.getContext(Log4jContextFactory.java:47)
        at org.apache.logging.log4j.LogManager.getContext(LogManager.java:176)
        at org.apache.logging.log4j.LogManager.getLogger(LogManager.java:666)
        at org.apache.logging.log4j.LogManager.getRootLogger(LogManager.java:700)
        at org.apache.spark.internal.Logging.initializeLogging(Logging.scala:129)
        at org.apache.spark.internal.Logging.initializeLogIfNecessary(Logging.scala:114)
        at org.apache.spark.internal.Logging.initializeLogIfNecessary$(Logging.scala:108)
        at org.apache.spark.deploy.SparkSubmit.initializeLogIfNecessary(SparkSubmit.scala:76)
        at org.apache.spark.deploy.SparkSubmit.doSubmit(SparkSubmit.scala:84)
        at org.apache.spark.deploy.SparkSubmit$$anon$2.doSubmit(SparkSubmit.scala:1120)
        at org.apache.spark.deploy.SparkSubmit$.main(SparkSubmit.scala:1129)
        at org.apache.spark.deploy.SparkSubmit.main(SparkSubmit.scala)
Caused by: java.net.UnknownHostException: 7d1f5e810714: Temporary failure in name resolution
        at java.base/java.net.Inet6AddressImpl.lookupAllHostAddr(Native Method)
        at java.base/java.net.InetAddress$PlatformNameService.lookupAllHostAddr(InetAddress.java:934)
        at java.base/java.net.InetAddress.getAddressesFromNameService(InetAddress.java:1543)
        at java.base/java.net.InetAddress$NameServiceAddresses.get(InetAddress.java:852)
        at java.base/java.net.InetAddress.getAllByName0(InetAddress.java:1533)
        at java.base/java.net.InetAddress.getLocalHost(InetAddress.java:1666)
        ... 20 more
Exception in thread "main" java.lang.ExceptionInInitializerError
        at org.apache.spark.deploy.SparkSubmitArguments.$anonfun$loadEnvironmentArguments$5(SparkSubmitArguments.scala:163)
        at scala.Option.orElse(Option.scala:447)
        at org.apache.spark.deploy.SparkSubmitArguments.loadEnvironmentArguments(SparkSubmitArguments.scala:163)
        at org.apache.spark.deploy.SparkSubmitArguments.<init>(SparkSubmitArguments.scala:118)
        at org.apache.spark.deploy.SparkSubmit$$anon$2$$anon$3.<init>(SparkSubmit.scala:1103)
        at org.apache.spark.deploy.SparkSubmit$$anon$2.parseArguments(SparkSubmit.scala:1103)
        at org.apache.spark.deploy.SparkSubmit.doSubmit(SparkSubmit.scala:86)
        at org.apache.spark.deploy.SparkSubmit$$anon$2.doSubmit(SparkSubmit.scala:1120)
        at org.apache.spark.deploy.SparkSubmit$.main(SparkSubmit.scala:1129)
        at org.apache.spark.deploy.SparkSubmit.main(SparkSubmit.scala)
Caused by: java.net.UnknownHostException: 7d1f5e810714: 7d1f5e810714: Temporary failure in name resolution
        at java.base/java.net.InetAddress.getLocalHost(InetAddress.java:1671)
        at org.apache.spark.util.Utils$.findLocalInetAddress(Utils.scala:957)
        at org.apache.spark.util.Utils$.localIpAddress$lzycompute(Utils.scala:950)
        at org.apache.spark.util.Utils$.localIpAddress(Utils.scala:950)
        at org.apache.spark.util.Utils$.$anonfun$localCanonicalHostName$1(Utils.scala:1007)
        at scala.Option.getOrElse(Option.scala:189)
        at org.apache.spark.util.Utils$.localCanonicalHostName(Utils.scala:1007)
        at org.apache.spark.internal.config.package$.<init>(package.scala:1063)
        at org.apache.spark.internal.config.package$.<clinit>(package.scala)
        ... 10 more
Caused by: java.net.UnknownHostException: 7d1f5e810714: Temporary failure in name resolution
        at java.base/java.net.Inet6AddressImpl.lookupAllHostAddr(Native Method)
        at java.base/java.net.InetAddress$PlatformNameService.lookupAllHostAddr(InetAddress.java:934)
        at java.base/java.net.InetAddress.getAddressesFromNameService(InetAddress.java:1543)
        at java.base/java.net.InetAddress$NameServiceAddresses.get(InetAddress.java:852)
        at java.base/java.net.InetAddress.getAllByName0(InetAddress.java:1533)
        at java.base/java.net.InetAddress.getLocalHost(InetAddress.java:1666)
        ... 18 more
__________________ ERROR at setup of test_silver_e_quarentena __________________

    @pytest.fixture(scope="module")
    def spark():
        from pyspark.sql import SparkSession

        s = (
            SparkSession.builder.appName("test-etl")
            .master("local[1]")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.ui.enabled", "false")
>           .getOrCreate()
        )

tests/test_job_etl.py:31:
_ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _
/usr/local/lib/python3.10/site-packages/pyspark/sql/session.py:497: in getOrCreate
    sc = SparkContext.getOrCreate(sparkConf)
/usr/local/lib/python3.10/site-packages/pyspark/context.py:515: in getOrCreate
    SparkContext(conf=conf or SparkConf())
/usr/local/lib/python3.10/site-packages/pyspark/context.py:201: in __init__
    SparkContext._ensure_initialized(self, gateway=gateway, conf=conf)
/usr/local/lib/python3.10/site-packages/pyspark/context.py:436: in _ensure_initialized
    SparkContext._gateway = gateway or launch_gateway(conf)
_ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _

conf = <pyspark.conf.SparkConf object at 0x7430a433c5b0>
popen_kwargs = {'env': {'GPG_KEY': 'A035C8C19219BA821ECEA86B64E628F8D684696D', 'HOME': '/root', 'HOSTNAME': '7d1f5e810714', 'JAVA_HOME': '/opt/java', ...}, 'preexec_fn': <function launch_gateway.<locals>.preexec_func at 0x7430cb135120>, 'stdin': -1}

    def launch_gateway(conf=None, popen_kwargs=None):
        """
        launch jvm gateway

        Parameters
        ----------
        conf : :py:class:`pyspark.SparkConf`
            spark configuration passed to spark-submit
        popen_kwargs : dict
            Dictionary of kwargs to pass to Popen when spawning
            the py4j JVM. This is a developer feature intended for use in
            customizing how pyspark interacts with the py4j JVM (e.g., capturing
            stdout/stderr).

        Returns
        -------
        ClientServer or JavaGateway
        """
        if "PYSPARK_GATEWAY_PORT" in os.environ:
            gateway_port = int(os.environ["PYSPARK_GATEWAY_PORT"])
            gateway_secret = os.environ["PYSPARK_GATEWAY_SECRET"]
            # Process already exists
            proc = None
        else:
            SPARK_HOME = _find_spark_home()
            # Launch the Py4j gateway using Spark's run command so that we pick up the
            # proper classpath and settings from spark-env.sh
            on_windows = platform.system() == "Windows"
            script = "./bin/spark-submit.cmd" if on_windows else "./bin/spark-submit"
            command = [os.path.join(SPARK_HOME, script)]
            if conf:
                for k, v in conf.getAll():
                    command += ["--conf", "%s=%s" % (k, v)]
            submit_args = os.environ.get("PYSPARK_SUBMIT_ARGS", "pyspark-shell")
            if os.environ.get("SPARK_TESTING"):
                submit_args = " ".join(["--conf spark.ui.enabled=false", submit_args])
            command = command + shlex.split(submit_args)

            # Create a temporary directory where the gateway server should write the connection
            # information.
            conn_info_dir = tempfile.mkdtemp()
            try:
                fd, conn_info_file = tempfile.mkstemp(dir=conn_info_dir)
                os.close(fd)
                os.unlink(conn_info_file)

                env = dict(os.environ)
                env["_PYSPARK_DRIVER_CONN_INFO_PATH"] = conn_info_file

                # Launch the Java gateway.
                popen_kwargs = {} if popen_kwargs is None else popen_kwargs
                # We open a pipe to stdin so that the Java gateway can die when the pipe is broken
                popen_kwargs["stdin"] = PIPE
                # We always set the necessary environment variables.
                popen_kwargs["env"] = env
                if not on_windows:
                    # Don't send ctrl-c / SIGINT to the Java gateway:
                    def preexec_func():
                        signal.signal(signal.SIGINT, signal.SIG_IGN)

                    popen_kwargs["preexec_fn"] = preexec_func
                    proc = Popen(command, **popen_kwargs)
                else:
                    # preexec_fn not supported on Windows
                    proc = Popen(command, **popen_kwargs)

                # Wait for the file to appear, or for the process to exit, whichever happens first.
                while not proc.poll() and not os.path.isfile(conn_info_file):
                    time.sleep(0.1)

                if not os.path.isfile(conn_info_file):
>                   raise PySparkRuntimeError(
                        error_class="JAVA_GATEWAY_EXITED",
                        message_parameters={},
                    )
E                   pyspark.errors.exceptions.base.PySparkRuntimeError: [JAVA_GATEWAY_EXITED] Java gateway process exited before sending its port number.

/usr/local/lib/python3.10/site-packages/pyspark/java_gateway.py:107: PySparkRuntimeError
______________ ERROR at setup of test_gold_receita_por_categoria _______________

    @pytest.fixture(scope="module")
    def spark():
        from pyspark.sql import SparkSession

        s = (
            SparkSession.builder.appName("test-etl")
            .master("local[1]")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.ui.enabled", "false")
>           .getOrCreate()
        )

tests/test_job_etl.py:31:
_ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _
/usr/local/lib/python3.10/site-packages/pyspark/sql/session.py:497: in getOrCreate
    sc = SparkContext.getOrCreate(sparkConf)
/usr/local/lib/python3.10/site-packages/pyspark/context.py:515: in getOrCreate
    SparkContext(conf=conf or SparkConf())
/usr/local/lib/python3.10/site-packages/pyspark/context.py:201: in __init__
    SparkContext._ensure_initialized(self, gateway=gateway, conf=conf)
/usr/local/lib/python3.10/site-packages/pyspark/context.py:436: in _ensure_initialized
    SparkContext._gateway = gateway or launch_gateway(conf)
_ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _

conf = <pyspark.conf.SparkConf object at 0x7430a433c5b0>
popen_kwargs = {'env': {'GPG_KEY': 'A035C8C19219BA821ECEA86B64E628F8D684696D', 'HOME': '/root', 'HOSTNAME': '7d1f5e810714', 'JAVA_HOME': '/opt/java', ...}, 'preexec_fn': <function launch_gateway.<locals>.preexec_func at 0x7430cb135120>, 'stdin': -1}

    def launch_gateway(conf=None, popen_kwargs=None):
        """
        launch jvm gateway

        Parameters
        ----------
        conf : :py:class:`pyspark.SparkConf`
            spark configuration passed to spark-submit
        popen_kwargs : dict
            Dictionary of kwargs to pass to Popen when spawning
            the py4j JVM. This is a developer feature intended for use in
            customizing how pyspark interacts with the py4j JVM (e.g., capturing
            stdout/stderr).

        Returns
        -------
        ClientServer or JavaGateway
        """
        if "PYSPARK_GATEWAY_PORT" in os.environ:
            gateway_port = int(os.environ["PYSPARK_GATEWAY_PORT"])
            gateway_secret = os.environ["PYSPARK_GATEWAY_SECRET"]
            # Process already exists
            proc = None
        else:
            SPARK_HOME = _find_spark_home()
            # Launch the Py4j gateway using Spark's run command so that we pick up the
            # proper classpath and settings from spark-env.sh
            on_windows = platform.system() == "Windows"
            script = "./bin/spark-submit.cmd" if on_windows else "./bin/spark-submit"
            command = [os.path.join(SPARK_HOME, script)]
            if conf:
                for k, v in conf.getAll():
                    command += ["--conf", "%s=%s" % (k, v)]
            submit_args = os.environ.get("PYSPARK_SUBMIT_ARGS", "pyspark-shell")
            if os.environ.get("SPARK_TESTING"):
                submit_args = " ".join(["--conf spark.ui.enabled=false", submit_args])
            command = command + shlex.split(submit_args)

            # Create a temporary directory where the gateway server should write the connection
            # information.
            conn_info_dir = tempfile.mkdtemp()
            try:
                fd, conn_info_file = tempfile.mkstemp(dir=conn_info_dir)
                os.close(fd)
                os.unlink(conn_info_file)

                env = dict(os.environ)
                env["_PYSPARK_DRIVER_CONN_INFO_PATH"] = conn_info_file

                # Launch the Java gateway.
                popen_kwargs = {} if popen_kwargs is None else popen_kwargs
                # We open a pipe to stdin so that the Java gateway can die when the pipe is broken
                popen_kwargs["stdin"] = PIPE
                # We always set the necessary environment variables.
                popen_kwargs["env"] = env
                if not on_windows:
                    # Don't send ctrl-c / SIGINT to the Java gateway:
                    def preexec_func():
                        signal.signal(signal.SIGINT, signal.SIG_IGN)

                    popen_kwargs["preexec_fn"] = preexec_func
                    proc = Popen(command, **popen_kwargs)
                else:
                    # preexec_fn not supported on Windows
                    proc = Popen(command, **popen_kwargs)

                # Wait for the file to appear, or for the process to exit, whichever happens first.
                while not proc.poll() and not os.path.isfile(conn_info_file):
                    time.sleep(0.1)

                if not os.path.isfile(conn_info_file):
>                   raise PySparkRuntimeError(
                        error_class="JAVA_GATEWAY_EXITED",
                        message_parameters={},
                    )
E                   pyspark.errors.exceptions.base.PySparkRuntimeError: [JAVA_GATEWAY_EXITED] Java gateway process exited before sending its port number.

/usr/local/lib/python3.10/site-packages/pyspark/java_gateway.py:107: PySparkRuntimeError
=================================== FAILURES ===================================
___________________________ test_rdd_revenue_by_user ___________________________

amostra = PosixPath('/app/data/amostra')
tmp_path = PosixPath('/tmp/pytest-of-root/pytest-0/test_rdd_revenue_by_user0')

    def test_rdd_revenue_by_user(amostra, tmp_path):
        saida = tmp_path / "revenue_by_user.csv"
>       _run("rdd", amostra / "events.jsonl", saida)

tests/test_integracao_spark.py:37:
_ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _

estagio = 'rdd', entrada = PosixPath('/app/data/amostra/events.jsonl')
saida = PosixPath('/tmp/pytest-of-root/pytest-0/test_rdd_revenue_by_user0/revenue_by_user.csv')

    def _run(estagio, entrada, saida):
        r = subprocess.run(
            [str(RUN), estagio, "--input", str(entrada), "--output", str(saida)],
            capture_output=True,
            text=True,
            timeout=300,
        )
>       assert r.returncode == 0, f"{estagio} falhou: {r.stderr[-2000:]}"
E       AssertionError: rdd falhou: .Utils$.localCanonicalHostName(Utils.scala:1007)
E               at org.apache.spark.internal.config.package$.<init>(package.scala:1063)
E               at org.apache.spark.internal.config.package$.<clinit>(package.scala)
E               ... 10 more
E         Caused by: java.net.UnknownHostException: 7d1f5e810714: Temporary failure in name resolution
E               at java.base/java.net.Inet6AddressImpl.lookupAllHostAddr(Native Method)
E               at java.base/java.net.InetAddress$PlatformNameService.lookupAllHostAddr(InetAddress.java:934)
E               at java.base/java.net.InetAddress.getAddressesFromNameService(InetAddress.java:1543)
E               at java.base/java.net.InetAddress$NameServiceAddresses.get(InetAddress.java:852)
E               at java.base/java.net.InetAddress.getAllByName0(InetAddress.java:1533)
E               at java.base/java.net.InetAddress.getLocalHost(InetAddress.java:1666)
E               ... 18 more
E         [erro] falha no estágio 'rdd': [JAVA_GATEWAY_EXITED] Java gateway process exited before sending its port number.
E         Traceback (most recent call last):
E           File "/app/src/mercadofacil/cli.py", line 70, in main
E             caminho = modulo.executar(args.input, args.output)
E           File "/app/src/mercadofacil/rdd.py", line 39, in executar
E             sc = spark_util.criar_context()
E           File "/app/src/mercadofacil/spark_util.py", line 53, in criar_context
E             sc = SparkContext.getOrCreate(conf=_config_base())
E           File "/usr/local/lib/python3.10/site-packages/pyspark/context.py", line 515, in getOrCreate
E             SparkContext(conf=conf or SparkConf())
E           File "/usr/local/lib/python3.10/site-packages/pyspark/context.py", line 201, in __init__
E             SparkContext._ensure_initialized(self, gateway=gateway, conf=conf)
E           File "/usr/local/lib/python3.10/site-packages/pyspark/context.py", line 436, in _ensure_initialized
E             SparkContext._gateway = gateway or launch_gateway(conf)
E           File "/usr/local/lib/python3.10/site-packages/pyspark/java_gateway.py", line 107, in launch_gateway
E             raise PySparkRuntimeError(
E         pyspark.errors.exceptions.base.PySparkRuntimeError: [JAVA_GATEWAY_EXITED] Java gateway process exited before sending its port number.
E
E       assert 1 == 0
E        +  where 1 = CompletedProcess(args=['/app/run.sh', 'rdd', '--input', '/app/data/amostra/events.jsonl', '--output', '/tmp/pytest-of-...eptions.base.PySparkRuntimeError: [JAVA_GATEWAY_EXITED] Java gateway process exited before sending its port number.\n').returncode

tests/test_integracao_spark.py:32: AssertionError
_________________________ test_sql_revenue_by_category _________________________

amostra = PosixPath('/app/data/amostra')
tmp_path = PosixPath('/tmp/pytest-of-root/pytest-0/test_sql_revenue_by_category0')

    def test_sql_revenue_by_category(amostra, tmp_path):
        saida = tmp_path / "revenue_by_category.csv"
>       _run("sql", amostra, saida)

tests/test_integracao_spark.py:48:
_ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _

estagio = 'sql', entrada = PosixPath('/app/data/amostra')
saida = PosixPath('/tmp/pytest-of-root/pytest-0/test_sql_revenue_by_category0/revenue_by_category.csv')

    def _run(estagio, entrada, saida):
        r = subprocess.run(
            [str(RUN), estagio, "--input", str(entrada), "--output", str(saida)],
            capture_output=True,
            text=True,
            timeout=300,
        )
>       assert r.returncode == 0, f"{estagio} falhou: {r.stderr[-2000:]}"
E       AssertionError: sql falhou: scala:1063)
E               at org.apache.spark.internal.config.package$.<clinit>(package.scala)
E               ... 10 more
E         Caused by: java.net.UnknownHostException: 7d1f5e810714: Temporary failure in name resolution
E               at java.base/java.net.Inet6AddressImpl.lookupAllHostAddr(Native Method)
E               at java.base/java.net.InetAddress$PlatformNameService.lookupAllHostAddr(InetAddress.java:934)
E               at java.base/java.net.InetAddress.getAddressesFromNameService(InetAddress.java:1543)
E               at java.base/java.net.InetAddress$NameServiceAddresses.get(InetAddress.java:852)
E               at java.base/java.net.InetAddress.getAllByName0(InetAddress.java:1533)
E               at java.base/java.net.InetAddress.getLocalHost(InetAddress.java:1666)
E               ... 18 more
E         [erro] falha no estágio 'sql': [JAVA_GATEWAY_EXITED] Java gateway process exited before sending its port number.
E         Traceback (most recent call last):
E           File "/app/src/mercadofacil/cli.py", line 70, in main
E             caminho = modulo.executar(args.input, args.output)
E           File "/app/src/mercadofacil/sql.py", line 39, in executar
E             spark = spark_util.criar_session()
E           File "/app/src/mercadofacil/spark_util.py", line 45, in criar_session
E             .getOrCreate()
E           File "/usr/local/lib/python3.10/site-packages/pyspark/sql/session.py", line 497, in getOrCreate
E             sc = SparkContext.getOrCreate(sparkConf)
E           File "/usr/local/lib/python3.10/site-packages/pyspark/context.py", line 515, in getOrCreate
E             SparkContext(conf=conf or SparkConf())
E           File "/usr/local/lib/python3.10/site-packages/pyspark/context.py", line 201, in __init__
E             SparkContext._ensure_initialized(self, gateway=gateway, conf=conf)
E           File "/usr/local/lib/python3.10/site-packages/pyspark/context.py", line 436, in _ensure_initialized
E             SparkContext._gateway = gateway or launch_gateway(conf)
E           File "/usr/local/lib/python3.10/site-packages/pyspark/java_gateway.py", line 107, in launch_gateway
E             raise PySparkRuntimeError(
E         pyspark.errors.exceptions.base.PySparkRuntimeError: [JAVA_GATEWAY_EXITED] Java gateway process exited before sending its port number.
E
E       assert 1 == 0
E        +  where 1 = CompletedProcess(args=['/app/run.sh', 'sql', '--input', '/app/data/amostra', '--output', '/tmp/pytest-of-root/pytest-0...eptions.base.PySparkRuntimeError: [JAVA_GATEWAY_EXITED] Java gateway process exited before sending its port number.\n').returncode

tests/test_integracao_spark.py:32: AssertionError
___________________________ test_stream_event_counts ___________________________

amostra = PosixPath('/app/data/amostra')
tmp_path = PosixPath('/tmp/pytest-of-root/pytest-0/test_stream_event_counts0')

    def test_stream_event_counts(amostra, tmp_path):
        saida = tmp_path / "event_counts.csv"
>       _run("stream", amostra / "events.jsonl", saida)

tests/test_integracao_spark.py:56:
_ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _

estagio = 'stream', entrada = PosixPath('/app/data/amostra/events.jsonl')
saida = PosixPath('/tmp/pytest-of-root/pytest-0/test_stream_event_counts0/event_counts.csv')

    def _run(estagio, entrada, saida):
        r = subprocess.run(
            [str(RUN), estagio, "--input", str(entrada), "--output", str(saida)],
            capture_output=True,
            text=True,
            timeout=300,
        )
>       assert r.returncode == 0, f"{estagio} falhou: {r.stderr[-2000:]}"
E       AssertionError: stream falhou: 1063)
E               at org.apache.spark.internal.config.package$.<clinit>(package.scala)
E               ... 10 more
E         Caused by: java.net.UnknownHostException: 7d1f5e810714: Temporary failure in name resolution
E               at java.base/java.net.Inet6AddressImpl.lookupAllHostAddr(Native Method)
E               at java.base/java.net.InetAddress$PlatformNameService.lookupAllHostAddr(InetAddress.java:934)
E               at java.base/java.net.InetAddress.getAddressesFromNameService(InetAddress.java:1543)
E               at java.base/java.net.InetAddress$NameServiceAddresses.get(InetAddress.java:852)
E               at java.base/java.net.InetAddress.getAllByName0(InetAddress.java:1533)
E               at java.base/java.net.InetAddress.getLocalHost(InetAddress.java:1666)
E               ... 18 more
E         [erro] falha no estágio 'stream': [JAVA_GATEWAY_EXITED] Java gateway process exited before sending its port number.
E         Traceback (most recent call last):
E           File "/app/src/mercadofacil/cli.py", line 70, in main
E             caminho = modulo.executar(args.input, args.output)
E           File "/app/src/mercadofacil/stream.py", line 63, in executar
E             spark = spark_util.criar_session()
E           File "/app/src/mercadofacil/spark_util.py", line 45, in criar_session
E             .getOrCreate()
E           File "/usr/local/lib/python3.10/site-packages/pyspark/sql/session.py", line 497, in getOrCreate
E             sc = SparkContext.getOrCreate(sparkConf)
E           File "/usr/local/lib/python3.10/site-packages/pyspark/context.py", line 515, in getOrCreate
E             SparkContext(conf=conf or SparkConf())
E           File "/usr/local/lib/python3.10/site-packages/pyspark/context.py", line 201, in __init__
E             SparkContext._ensure_initialized(self, gateway=gateway, conf=conf)
E           File "/usr/local/lib/python3.10/site-packages/pyspark/context.py", line 436, in _ensure_initialized
E             SparkContext._gateway = gateway or launch_gateway(conf)
E           File "/usr/local/lib/python3.10/site-packages/pyspark/java_gateway.py", line 107, in launch_gateway
E             raise PySparkRuntimeError(
E         pyspark.errors.exceptions.base.PySparkRuntimeError: [JAVA_GATEWAY_EXITED] Java gateway process exited before sending its port number.
E
E       assert 1 == 0
E        +  where 1 = CompletedProcess(args=['/app/run.sh', 'stream', '--input', '/app/data/amostra/events.jsonl', '--output', '/tmp/pytest-...eptions.base.PySparkRuntimeError: [JAVA_GATEWAY_EXITED] Java gateway process exited before sending its port number.\n').returncode

tests/test_integracao_spark.py:32: AssertionError
____________________________ test_pipeline_summary _____________________________

amostra = PosixPath('/app/data/amostra')
tmp_path = PosixPath('/tmp/pytest-of-root/pytest-0/test_pipeline_summary0')

    def test_pipeline_summary(amostra, tmp_path):
        saida = tmp_path / "pipeline_summary.json"
>       _run("pipeline", amostra, saida)

tests/test_integracao_spark.py:65:
_ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _

estagio = 'pipeline', entrada = PosixPath('/app/data/amostra')
saida = PosixPath('/tmp/pytest-of-root/pytest-0/test_pipeline_summary0/pipeline_summary.json')

    def _run(estagio, entrada, saida):
        r = subprocess.run(
            [str(RUN), estagio, "--input", str(entrada), "--output", str(saida)],
            capture_output=True,
            text=True,
            timeout=300,
        )
>       assert r.returncode == 0, f"{estagio} falhou: {r.stderr[-2000:]}"
E       AssertionError: pipeline falhou: 5e810714: Temporary failure in name resolution
E               at java.base/java.net.Inet6AddressImpl.lookupAllHostAddr(Native Method)
E               at java.base/java.net.InetAddress$PlatformNameService.lookupAllHostAddr(InetAddress.java:934)
E               at java.base/java.net.InetAddress.getAddressesFromNameService(InetAddress.java:1543)
E               at java.base/java.net.InetAddress$NameServiceAddresses.get(InetAddress.java:852)
E               at java.base/java.net.InetAddress.getAllByName0(InetAddress.java:1533)
E               at java.base/java.net.InetAddress.getLocalHost(InetAddress.java:1666)
E               ... 18 more
E         [erro] falha no estágio 'pipeline': [JAVA_GATEWAY_EXITED] Java gateway process exited before sending its port number.
E         Traceback (most recent call last):
E           File "/app/src/mercadofacil/cli.py", line 70, in main
E             caminho = modulo.executar(args.input, args.output)
E           File "/app/src/mercadofacil/pipeline.py", line 57, in executar
E             stream.executar(bruto / "events.jsonl", t / "event_counts.csv")
E           File "/app/src/mercadofacil/stream.py", line 63, in executar
E             spark = spark_util.criar_session()
E           File "/app/src/mercadofacil/spark_util.py", line 45, in criar_session
E             .getOrCreate()
E           File "/usr/local/lib/python3.10/site-packages/pyspark/sql/session.py", line 497, in getOrCreate
E             sc = SparkContext.getOrCreate(sparkConf)
E           File "/usr/local/lib/python3.10/site-packages/pyspark/context.py", line 515, in getOrCreate
E             SparkContext(conf=conf or SparkConf())
E           File "/usr/local/lib/python3.10/site-packages/pyspark/context.py", line 201, in __init__
E             SparkContext._ensure_initialized(self, gateway=gateway, conf=conf)
E           File "/usr/local/lib/python3.10/site-packages/pyspark/context.py", line 436, in _ensure_initialized
E             SparkContext._gateway = gateway or launch_gateway(conf)
E           File "/usr/local/lib/python3.10/site-packages/pyspark/java_gateway.py", line 107, in launch_gateway
E             raise PySparkRuntimeError(
E         pyspark.errors.exceptions.base.PySparkRuntimeError: [JAVA_GATEWAY_EXITED] Java gateway process exited before sending its port number.
E
E       assert 1 == 0
E        +  where 1 = CompletedProcess(args=['/app/run.sh', 'pipeline', '--input', '/app/data/amostra', '--output', '/tmp/pytest-of-root/pyt...eptions.base.PySparkRuntimeError: [JAVA_GATEWAY_EXITED] Java gateway process exited before sending its port number.\n').returncode

tests/test_integracao_spark.py:32: AssertionError
=========================== short test summary info ============================
FAILED tests/test_integracao_spark.py::test_rdd_revenue_by_user - AssertionEr...
FAILED tests/test_integracao_spark.py::test_sql_revenue_by_category - Asserti...
FAILED tests/test_integracao_spark.py::test_stream_event_counts - AssertionEr...
FAILED tests/test_integracao_spark.py::test_pipeline_summary - AssertionError...
ERROR tests/test_job_etl.py::test_marcar_rejeicoes - pyspark.errors.exception...
ERROR tests/test_job_etl.py::test_silver_e_quarentena - pyspark.errors.except...
ERROR tests/test_job_etl.py::test_gold_receita_por_categoria - pyspark.errors...
4 failed, 18 passed, 3 errors in 14.13s

What's next:
    Debug this container error with Gordon → docker ai "help me fix this container error"

Pergunta: "Rodei docker run --rm --network none prova pytest -q e 7 testes falharam com JAVA_GATEWAY_EXITED / UnknownHostException. Qual a origem e em qual arquivo corrijo?"
Contexto/erro: 18 testes passaram (os não-Spark); as 7 falhas eram todas em Spark, com java.net.UnknownHostException: <hostname do container>.
Resposta: na inicialização, o Spark chama InetAddress.getLocalHost() e tenta resolver o hostname do container; com --network none esse nome não resolve, a JVM morre e o PySpark reporta JAVA_GATEWAY_EXITED. É problema de ambiente/resolução de hostname, não da lógica. Corrigir forçando o loopback com a variável de ambiente SPARK_LOCAL_IP=127.0.0.1. Primeiro validei que, sem o --network none, tudo passava (25/25), provando que a lógica estava certa.
Alternativas discutidas: colocar a variável no run.sh (cobre só o que passa pelo run.sh) ou usar spark.driver.bindAddress/spark.driver.host no spark_util.py. Escolhi o Dockerfile porque a variável entra na imagem e vale pra todos os estágios, testes e API.
O que aproveitei/descartei: aproveitei SPARK_LOCAL_IP no Dockerfile; descartei run.sh e spark_util.py por cobertura.
Validação: rebuild + docker run --network none pytest -q → 25 passed.



Job do Glue falhando com SystemExit: 0
Pergunta: "O Glue Job deu FAILED. A ErrorMessage é só SystemExit: 0. O que é isso?"
Contexto/erro: o ETL rodou e retornou 0, mas o job ficou FAILED.
Resposta: o Glue trata qualquer SystemExit levantado como término anormal — mesmo código 0. O culpado era o entrypoint if __name__ == "__main__": raise SystemExit(main()). Essa linha é boa localmente (repassa o código de saída pro run.sh), mas no Glue se vira contra. Princípio do fix: só levantar SystemExit em erro (código ≠ 0); no sucesso, deixar o script terminar normalmente.
Como re-publicar: como o script é versionado via aws_s3_object com etag = filemd5(...), um terraform apply re-sobe o script sozinho; os dados do raw/ já estavam no S3.
Validação: reeditei o entrypoint, terraform apply (1 changed), re-disparei o job → SUCCEEDED; o fix não quebrou os 25 testes locais.



6. --arguments: expected one argument no start-job-run
Pergunta: "Colei o comando aws glue start-job-run ... --arguments "--bucket=...,--regiao=..." e deu ParamValidation: expected one argument."
Resposta: como o valor começa com --, o CLI acha que é uma nova opção e diz que faltou argumento. Corrigir juntando com =: --arguments="--bucket=...,--regiao=...". Também apontei que o mesmo bug está no meu aws-lab/scripts/aws_pipeline.sh (forma com espaço) e precisa ser ajustado antes do PR.
Validação: o comando com = retornou o JobRunId normalmente, e o job depois chegou a SUCCEEDED.


7. Saída do Athena ilegível
Pergunta: "A saída do get-query-results --output table veio cheia de ResultSet/ColumnInfo e com -- Mais --. Essa é a evidência?"
Resposta: a consulta funcionou (já apareceu moda 5131745.77); a bagunça era o --output table mostrando a estrutura inteira mais o paginador do AWS CLI. Pra um print limpo: --query "ResultSet.Rows[*].Data[*].VarCharValue" --output text --no-cli-pager, e echo %date% %time% antes pra ter timestamp.
Validação: saiu a lista enxuta (5 categorias + receita, ordenada) → virou a Evidência 5.


Pergunta: "borra pra mim e me manda a foto correta" 
Resposta: era sobre a evidência 01-get-caller-identity.png, que ainda mostrava o número da conta. Eu fiz o mascaramento — apliquei a tarja preta sobre o número da conta nas duas ocorrências (na linha "Account" e dentro do "Arn"), preservando o voclabs e o timestamp, e devolvi o arquivo 01-get-caller-identity.png já tarjado. Foi a única vez em que produzi o artefato (edição de imagem); no resto só expliquei/revisei.
Validação: abri a imagem tarjada e conferi visualmente que o número da conta estava coberto nos dois lugares e que voclabs e a data/hora continuavam legíveis; depois confirmei no fork que a versão commitada estava mascarada.
```
