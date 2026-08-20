FROM python:3.12-slim

RUN pip install --no-cache-dir grpcio-tools

WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src
COPY proto ./proto
COPY scripts ./scripts

RUN python scripts/compile_proto.py && pip install --no-cache-dir .

CMD ["python", "-m", "fr24_pipeline"]
