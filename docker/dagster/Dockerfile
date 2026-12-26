FROM python:3.12.16-slim-trixie
WORKDIR /app
COPY pyproject.toml constraints.txt ./
# Packages first, so a code change does not install them again.
RUN mkdir src && pip install --no-cache-dir -c constraints.txt -e ".[dev]"
COPY src ./src
COPY tests ./tests
COPY dbt ./dbt
# Dagster reads the models from this manifest. Parsing needs a password to be set, but not a real one.
RUN WAREHOUSE_PASSWORD=unused dbt parse --project-dir dbt --profiles-dir dbt
ENV DAGSTER_HOME=/opt/dagster
COPY docker/dagster/dagster.yaml /opt/dagster/dagster.yaml
