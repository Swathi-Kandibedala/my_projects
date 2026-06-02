FROM python:3.9-slim

RUN mkdir -p /usr/share/man/man1 && \
    apt-get update && \
    apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    curl \
    procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH=$JAVA_HOME/bin:$PATH

WORKDIR /app

RUN pip install --no-cache-dir \
    pyspark==3.4.1 \
    delta-spark==2.4.0

COPY sql/ /app/sql/
COPY src/ /app/src/

CMD ["python", "src/reconciliation_check.py"]
