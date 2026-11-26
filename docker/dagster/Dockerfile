FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir -e ".[dev]"
COPY tests ./tests
ENV DAGSTER_HOME=/opt/dagster
COPY docker/dagster/dagster.yaml /opt/dagster/dagster.yaml
