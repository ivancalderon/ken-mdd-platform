FROM python:3.11-slim
WORKDIR /app
RUN pip install --no-cache-dir duckdb==1.3.2 polars==1.7.0 pyarrow==17.0.0 \
    gcsfs==2024.6.0 google-cloud-storage==2.18.0
COPY pip_based_mdd_duckdb.py /app/pip_based_mdd_duckdb.py
ENTRYPOINT ["python", "-u", "/app/pip_based_mdd_duckdb.py"]
