# data/ — equivalencia con Databricks

Los datos **no** se versionan. En Databricks Free Edition cada carpeta del enunciado es un Volume o un esquema de Unity Catalog (catálogo `grupo2_etl`, definido en `config/etl_config.yaml`):

| Carpeta del enunciado | Databricks |
|---|---|
| `data/raw/yellow/year=2023/month=01/...` | `/Volumes/grupo2_etl/raw/files/yellow/year=2023/month=01/...` |
| `data/raw/bad_parquet/archivos_provenientes_de_apache_parquet_testing/` | `/Volumes/grupo2_etl/raw/files/bad_parquet/apache_parquet_testing/` |
| `data/bronze/` | tabla `grupo2_etl.bronze.trips_bronze` |
| `data/silver/` | `grupo2_etl.silver.trips_evaluated`, `grupo2_etl.silver.trips_silver` |
| `data/gold/` | `grupo2_etl.gold.*` + `/Volumes/grupo2_etl/gold/export/` (Parquet puro) |
| `data/quarantine/` | `grupo2_etl.quarantine.*` + `/Volumes/grupo2_etl/quarantine/files/` (copias y columnas recuperadas) |
| `data/audit/` | `grupo2_etl.audit.*` + `/Volumes/grupo2_etl/audit/logs/` (logs por process_id y evidencias CSV) |