# data/ — equivalencia con Databricks

Los datos **no** se versionan. En Databricks Free Edition cada carpeta del enunciado es un Volume o un esquema de Unity Catalog (catálogo `workspace`):

| Carpeta del enunciado | Databricks |
|---|---|
| `data/raw/yellow/year=2023/month=01/...` | `/Volumes/workspace/raw/files/yellow/year=2023/month=01/...` |
| `data/raw/bad_parquet/archivos_provenientes_de_apache_parquet_testing/` | `/Volumes/workspace/raw/files/bad_parquet/apache_parquet_testing/` |
| `data/bronze/` | tabla `workspace.bronze.trips_bronze` |
| `data/silver/` | `workspace.silver.trips_evaluated`, `workspace.silver.trips_silver` |
| `data/gold/` | `workspace.gold.*` + `/Volumes/workspace/gold/export/` (Parquet puro) |
| `data/quarantine/` | `workspace.quarantine.*` + `/Volumes/workspace/quarantine/files/` (copias y columnas recuperadas) |
| `data/audit/` | `workspace.audit.*` + `/Volumes/workspace/audit/logs/` (logs por process_id y evidencias CSV) |
