# ETL Spark + Parquet avanzado · NYC TLC en Databricks

Proyecto II Parcial · Modelado Avanzado de Base de Datos.

El pipeline ETL está hecho en **PySpark** sobre **Databricks Free Edition** (serverless + Unity Catalog). Procesa los viajes reales de NYC TLC (yellow, green y fhvhv) y los archivos dañados de Apache `parquet-testing`. Los datos pasan por las capas raw → bronze → silver → gold, con cuarentena y auditoría aparte, y el resultado se carga en **Delta Lake**.

## Estructura

```
etl_spark_parquet_advanced/
├── config/etl_config.yaml           parámetros externos (rutas, fuentes, umbrales, opciones)
├── metadata/
│   ├── expected_schema_{yellow,green,fhvhv}.json   esquema esperado por servicio (diccionarios TLC)
│   ├── canonical_schema_trips.json  esquema canónico + matriz de homologación
│   └── business_rules.json          reglas de rechazo, sospecha y outliers (expresiones SQL)
├── notebooks/
│   ├── 00_setup_databricks.ipynb    esquemas, Volumes, tablas, CHECK, GRANT, prueba de protecciones
│   ├── 01_extraccion.ipynb          Fase 1: descarga, inventario técnico, carpetas particionadas
│   ├── 01b_perfilado.ipynb          perfil por columna de raw, línea base de rechazos y explorador de Parquet
│   ├── 02_diagnostico_reconstruccion.ipynb  Fases 2-3: esquemas, homologación, bronze, clasificación
│   ├── 03_transformacion_validacion.ipynb   Fases 4-5: métricas derivadas, reglas, silver, conciliación
│   ├── 04_carga_base_datos.ipynb    Fases 6-7: gold (MERGE), OPTIMIZE, export, consultas SQL obligatorias
│   ├── 05_reporte_calidad_conclusiones.ipynb  reporte, trazabilidad, cifras y reflexión
│   └── 06_validacion.ipynb          13 controles de cierre; si pasan, avanza la marca de agua
├── src/  utils · extract · watermark · profiling · schema_recovery · transformations · quality_rules · load · validation
├── job/etl_trips_pipeline_job.yaml  Job de 7 tareas con reintentos
├── tests/                           prueba local (Spark sin Delta) con datos sintéticos + bad_data real
├── data/README.md                   equivalencia data/<capa> ↔ Unity Catalog
└── docs/decisiones_tecnicas.md      decisiones y su justificación (base del documento técnico)
```

## Equivalencia de capas

| Enunciado | Databricks (catálogo `grupo2_etl`) |
|---|---|
| `data/raw/` | Volume `/Volumes/grupo2_etl/raw/files/<servicio>/year=AAAA/month=MM/` y `bad_parquet/apache_parquet_testing/` |
| `data/bronze/` | `bronze.trips_bronze` (particionada por `service_type/year/month`) |
| `data/silver/` | `silver.trips_evaluated` (staging) y `silver.trips_silver` (válidos) |
| `data/gold/` | `gold.gold_trips_clean`, `gold.gold_daily_revenue`, `gold.gold_location_performance` y el Volume `gold/export` |
| `data/quarantine/` | `quarantine.quarantine_files`, `quarantine.quality_rejected_records` y el Volume `quarantine/files` |
| `data/audit/` | `audit.audit_file_inventory`, `quality_metrics_summary`, `etl_run_log`, `schema_diagnosis`… y el Volume `audit/logs` |

## Cómo preparar el entorno

1. Suban el repositorio a GitHub y en Databricks vayan a **Settings → Linked accounts → GitHub**. Luego **Workspace → Create → Git folder** (una carpeta por integrante).
2. Para versionar los resultados de los notebooks, activen *Allow repos to export IPYNB outputs* en la configuración del workspace y, al hacer commit desde el Git folder, marquen la opción de incluir las salidas.
3. Ejecuten **`00_setup_databricks`** una sola vez. Deben salir **4 × "BLOQUEADO (correcto)"**. Si agregan compañeros, vuelvan a ejecutar la celda 5 (permisos) después de agregarlos.

## Cómo descargar los datos

`01_extraccion` (Parte A) descarga los archivos TLC de `sources.tlc.files` (los 11 del enunciado más green 2023-03 a 06, 15 en total) desde `https://d37ci6vzurychx.cloudfront.net/trip-data/` y los 9 archivos de `bad_data` del commit fijado de `apache/parquet-testing`.

- La descarga es **idempotente**: salta los archivos que ya existen.
- Es **atómica**: escribe primero `.partial` y solo al final renombra.
- Verifica la firma `PAR1` y registra el SHA-256 de cada archivo.

Free Edition restringe internet. Si una descarga falla, bajen el archivo en su PC y súbanlo al Volume `raw/files` con la misma ruta (`yellow/year=2023/month=01/yellow_tripdata_2023-01.parquet`). La Parte B inventaría lo que encuentre.

> Cuota: `only_services` limita los servicios que se procesan. Orden recomendado: `[green]` para desarrollar, luego `[green, yellow]` y al final `[]` (todos), porque `fhvhv` tiene unos 18 M de filas. Cada paso es incremental: solo se cargan las particiones nuevas.

## Cómo ejecutar el pipeline

- **Manual:** ejecuten 01 → 01b → 02 → 03 → 04 → 06 → 05. El notebook 01 crea el `process_id` y los demás toman el último proceso abierto.
- **Job:** peguen `job/etl_trips_pipeline_job.yaml` en *Edit as YAML* (las rutas apuntan al Git folder de `mcbarrionuevo@espe.edu.ec`; si otro integrante crea el Job, cambie ese correo). El Job se llama `etl_spark_parquet_advanced_pipeline`. El `process_id` es `job_{{job.run_id}}`. Para la demostración de reintentos, ejecuten una vez con `forzar_error = true` y después hagan un *Repair run* con `false`.

## Carga incremental: marca de agua + manifiesto

`audit.etl_watermark` guarda hasta qué año/mes está cargado cada servicio, y `audit.partition_manifest` qué archivo (con su SHA-256) está cargado en cada partición. Cada archivo recibe una decisión:

- `SIN_CAMBIOS`: misma huella. Si además está detrás de la marca y no cambió su tamaño ni su fecha, ni se relee.
- `NUEVA`: posterior a la marca.
- `ATRASADA`: anterior a la marca y nunca cargada.
- `CORREGIDA`: anterior a la marca, pero el archivo cambió.

Silver y gold procesan solo lo pendiente. La marca avanza en `06_validacion` solo si pasan los 13 controles.

## Enriquecimiento con el catálogo de zonas

`01_extraccion` también descarga el *Taxi Zone Lookup* de TLC (`raw/files/reference/taxi_zone_lookup.csv`). En gold se carga como `gold.dim_zone` y se une a `gold_location_performance` con un **join seguro**:
- se verifica que `LocationID` sea único;
- se usa `left join`;
- se comprueba que pares, viajes e ingreso sean iguales antes y después;
- se reportan las zonas huérfanas.

La evidencia queda en el evento `GOLD_ENRICH` de `audit.etl_run_log`.

## Explorar cualquier archivo Parquet

La celda 7 de `01b_perfilado` lee cualquier Parquet (archivo o carpeta) con los widgets `explorar_ruta`, `explorar_filas`, `explorar_columnas` y `explorar_filtro`. Si el archivo está dañado, muestra la etapa en que falla en lugar de detenerse.

## Parámetros principales (`config/etl_config.yaml`)

| Clave | Para qué |
|---|---|
| `sources.tlc.files` / `only_services` | Qué archivos y servicios se procesan |
| `sources.parquet_testing.ref` | Commit fijado de parquet-testing |
| `inventory.full_scan_*` | Escaneo completo (necesario: `count()` no detecta páginas dañadas) |
| `homologation.fhvhv_total_amount` | `enunciado` (por defecto, fórmula del enunciado) o `comparable` |
| `quality.*` | Umbrales: duración máxima, velocidad, propina, factor IQR |
| `gold.*` | Columnas de ZORDER, archivos del export, tolerancia monetaria |

## Base de datos utilizada

**Delta Lake sobre Unity Catalog**, que aparece en las dos listas del enunciado. Ofrece ACID por tabla, `CHECK`, `delta.appendOnly` en auditoría y cuarentena, PK informativa en gold e historial (`DESCRIBE HISTORY` / `RESTORE`). Se consulta con SQL desde los notebooks o desde el SQL warehouse.

## Cómo validar los resultados

- `04_carga_base_datos` ejecuta las **3 consultas obligatorias** con el texto exacto del enunciado y guarda CSV en `audit/logs/evidencias/<process_id>/`.
- `06_validacion` ejecuta 13 controles y falla si alguno no pasa:
  - inventario completo;
  - cuarentena completa;
  - conciliación por partición, en filas y en monto;
  - métricas iguales a la recomputación;
  - silver igual a gold;
  - `trip_id` único;
  - gold sin datos inválidos;
  - raw intacto;
  - idempotencia (mismo archivo y mismas reglas ⇒ mismo resultado);
  - falla simulada;
  - línea base del perfilado = rechazos por regla y columna (C11);
  - nada pendiente antes de avanzar la marca de agua (C12);
  - agregados de gold = detalle (viajes, monto y rechazos diarios), y `dim_zone` con clave única (C13).
- **Idempotencia:** ejecuten el pipeline dos veces. En la segunda:
  - bronze sale `OMITIDO_YA_INGERIDO`;
  - silver sale `OMITIDO_SIN_CAMBIOS`;
  - el MERGE de gold da 0 / 0 / 0;
  - el control C9 da `IDEMPOTENTE: true`.

## Prueba local (opcional, antes de gastar cuota)

```bash
pip install pyspark==3.5.3 pyarrow pyyaml
git clone --filter=blob:none --sparse https://github.com/apache/parquet-testing /tmp/pt && (cd /tmp/pt && git sparse-checkout set bad_data)
python tests/run_notebooks_local.py /tmp/etl_local /tmp/pt/bad_data
```

Esta prueba ejecuta los notebooks 01 a 06 cinco veces (normal, repetición, regla cambiada, regla devuelta, y un archivo viejo corregido más un mes que llega tarde) con datos sintéticos (problemas sembrados con conteos conocidos) y con los `bad_data` reales. Reemplaza solo las operaciones exclusivas de Delta.

## Restricciones respetadas

- Spark como único motor: no se usa Pandas.
- Los archivos dañados nunca se ignoran: todos quedan en el inventario y en cuarentena con su excepción.
- Cada rechazo lleva regla, columna, valor original y motivo.
- Raw es de solo lectura y se verifica por SHA-256.
- No hay credenciales en el repositorio.