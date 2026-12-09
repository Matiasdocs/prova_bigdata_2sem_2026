# Ambiente de execução da Prova Final de Big Data — MercadoFacil.
#
# A correção constrói esta imagem SEM alterá-la e executa ./run.sh dentro do
# container, SEM rede e SEM credenciais AWS. O ambiente reproduz exatamente o
# exigido pelo enunciado (seção 3): Python 3.10, JDK 17 e as bibliotecas nas
# versões fixadas em requirements.txt.
#
# Decisões registradas em docs/DECISOES.md (seção "Ambiente de execução").

FROM python:3.10-slim-bookworm

# ---------------------------------------------------------------------------
# JDK 17 — exigido pelo PySpark (o Spark roda sobre a JVM). A versão headless
# evita dependências gráficas desnecessárias. procps entra para diagnóstico.
# ---------------------------------------------------------------------------
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-17-jdk-headless \
        procps \
        bash \
    && rm -rf /var/lib/apt/lists/*

# JAVA_HOME robusto a arquitetura (amd64/arm64): resolve o diretório real da
# JDK a partir do binário `java` e cria um symlink estável em /opt/java.
RUN JAVA_DIR="$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" \
    && ln -s "${JAVA_DIR}" /opt/java
ENV JAVA_HOME=/opt/java
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# ---------------------------------------------------------------------------
# Determinismo e reprodutibilidade.
# ---------------------------------------------------------------------------
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONHASHSEED=0 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    # O PySpark usa o mesmo interpretador Python do driver e dos executores.
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    # Garante que o pacote em src/ seja importável em qualquer invocação.
    PYTHONPATH=/app/src

WORKDIR /app

# Instala primeiro as dependências (camada cacheável) a partir das versões
# fixadas. Todas têm wheels manylinux para cp310 — nada é compilado.
COPY requirements.txt /app/requirements.txt
RUN python -m pip install --upgrade pip \
    && python -m pip install -r /app/requirements.txt

# Copia o restante do projeto (código, dados de amostra, docs, run.sh).
COPY . /app

# run.sh precisa ser executável e usar quebras de linha Unix.
RUN chmod +x /app/run.sh

# Comando padrão: ajuda do CLI. A correção sobrescreve com ./run.sh <estagio>.
CMD ["bash", "-lc", "./run.sh --help || true"]
