FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 HORIZON_ENV_FILE="" HOME=/work
RUN apt-get update && apt-get install -y --no-install-recommends git ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY pyproject.toml README.md ./
COPY pipeline ./pipeline
COPY scripts ./scripts
RUN pip install --no-cache-dir -e '.[pipeline,orchestration]' && chmod -R a+rX /app
# A new volume takes its owner from these directories.
RUN useradd --create-home --home-dir /work horizon && mkdir -p /work /dagster && chown horizon /work /dagster
USER horizon
ENTRYPOINT ["python", "-m"]
CMD ["pipeline.automation", "--check"]
