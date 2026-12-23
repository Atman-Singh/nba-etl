FROM python:3.13-slim

RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-21-jre-headless && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY . .

ENTRYPOINT ["spark-submit", "--packages", "org.apache.hadoop:hadoop-aws:3.4.1", "main.py"]

CMD ["--help"]