# Superset 5.x là image "lean": không kèm driver DB. Cài driver PostgreSQL (metadata) và Trino.
FROM apache/superset:5.0.0
USER root
RUN . /app/.venv/bin/activate && uv pip install psycopg2-binary "trino[sqlalchemy]"
USER superset
