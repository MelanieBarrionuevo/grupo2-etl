"""
load.py — DDL de todas las tablas y escrituras idempotentes (Delta Lake en Unity Catalog).

Estrategia de idempotencia por capa (por qué cada una):
  bronze   replaceWhere de la partición (servicio, año, mes) + salto por SHA-256 del archivo.
           NO MERGE por trip_id: bronze debe conservar los duplicados técnicos tal cual
           vienen; un MERGE los colapsaría antes de poder detectarlos y contarlos.
  silver   replaceWhere de la partición: se recalcula entera desde bronze (determinista).
  rechazos append + anti-join por (trip_id, ocurrencia, regla, columna, huella del archivo).
  métricas MERGE por (servicio, año, mes) en quality_metrics_summary (estado vigente, la
           consulta obligatoria no se duplica) + append en quality_metrics_history (historial).
  gold     MERGE por trip_id con la partición en la condición (partition pruning); solo
           actualiza filas cuyo row_hash cambió y borra las que ya no son válidas en esa partición.
  agregados gold_daily_revenue / gold_location_performance: se reconstruyen completos (son derivados).
"""
from __future__ import annotations

import os

from pyspark.sql import functions as F

from src import utils

# ---------------------------------------------------------------------------
# DDL (una sola definición: la usa 00_setup y las pruebas locales)
# ---------------------------------------------------------------------------
PART = ["service_type", "year", "month"]

TRIP_CANONICAL_COLS = """
  service_type STRING, vendor_id STRING, pickup_datetime TIMESTAMP, dropoff_datetime TIMESTAMP,
  passenger_count INT, trip_distance DOUBLE, pickup_location_id INT, dropoff_location_id INT, payment_type INT,
  fare_amount DECIMAL(12,2), extra_amount DECIMAL(12,2), mta_tax DECIMAL(12,2), tip_amount DECIMAL(12,2),
  tolls_amount DECIMAL(12,2), improvement_surcharge DECIMAL(12,2), total_amount DECIMAL(12,2),
  congestion_surcharge DECIMAL(12,2), airport_fee DECIMAL(12,2), ratecode_id INT, store_and_fwd_flag STRING,
  trip_type INT, dispatching_base_num STRING, trip_time_seconds BIGINT, sales_tax DECIMAL(12,2),
  bcf DECIMAL(12,2), driver_pay DECIMAL(12,2), ehail_fee DECIMAL(12,2), originating_base_num STRING,
  request_datetime TIMESTAMP, on_scene_datetime TIMESTAMP, shared_request_flag STRING, shared_match_flag STRING,
  access_a_ride_flag STRING, wav_request_flag STRING, wav_match_flag STRING,
  year INT, month INT, source_file STRING, file_sha256 STRING,
  ingestion_timestamp TIMESTAMP, process_id STRING, cast_error_columns ARRAY<STRING>"""

DERIVED_COLS = """
  trip_id STRING, trip_duration_minutes DOUBLE, average_speed_mph DOUBLE, fare_per_mile DOUBLE,
  tip_percentage DOUBLE, is_airport_trip BOOLEAN, processing_date DATE, record_occurrence INT,
  is_suspicious_trip BOOLEAN, is_fare_outlier BOOLEAN"""

METRICS_COLS = """
  process_id STRING, service_type STRING, year INT, month INT, total_records BIGINT, valid_records BIGINT,
  rejected_records BIGINT, duplicate_records BIGINT, null_critical_records BIGINT, suspicious_records BIGINT,
  outlier_records BIGINT, cast_error_records BIGINT, quality_percentage DOUBLE, processed_at TIMESTAMP"""

TABLES: dict[tuple[str, str], dict] = {
    # ------------------------------ audit ------------------------------
    ("audit", "etl_run_log"): {"cols": """process_id STRING, phase STRING, event STRING, status STRING,
        rows_affected BIGINT, details STRING, config_sha256 STRING, logged_at TIMESTAMP, logged_by STRING""",
        "append_only": True, "comment": "Bitácora de ejecución: un evento por fila, nunca se borra"},
    ("audit", "etl_lock"): {"cols": """lock_name STRING, holder_process_id STRING, acquired_at TIMESTAMP,
        acquired_by STRING, released_at TIMESTAMP""", "comment": "Bloqueo: una ejecución a la vez"},
    ("audit", "source_download_log"): {"cols": """process_id STRING, source_system STRING, service_type STRING,
        file_name STRING, url STRING, target_path STRING, status STRING, attempts INT, sha256 STRING,
        size_bytes BIGINT, error_message STRING, logged_at TIMESTAMP""", "append_only": True,
        "comment": "Descargas a raw con SHA-256"},
    ("audit", "audit_file_inventory"): {"cols": """process_id STRING, source_system STRING, service_type STRING,
        file_name STRING, file_path STRING, file_size_mb DOUBLE, partition_year INT, partition_month INT,
        read_status STRING, record_count BIGINT, column_count INT, schema_hash STRING, error_message STRING,
        file_sha256 STRING, failure_stage STRING, recovery_category STRING, all_categories STRING,
        schema_issues STRING, partition_check STRING, schema_json STRING, file_mtime TIMESTAMP,
        incremental_decision STRING, inventory_mode STRING, processed_at TIMESTAMP""",
        "append_only": True, "comment": "Inventario técnico de archivos (una fila por archivo y process_id)"},
    ("audit", "partition_manifest"): {"cols": """service_type STRING, year INT, month INT, file_path STRING,
        file_sha256 STRING, file_size_bytes BIGINT, file_mtime TIMESTAMP, last_decision STRING,
        loaded_process_id STRING, loaded_at TIMESTAMP""",
        "comment": "Manifiesto: qué archivo (y con qué huella) está cargado hoy en cada partición"},
    ("audit", "etl_watermark"): {"cols": """service_type STRING, watermark_year INT, watermark_month INT,
        max_pickup_datetime TIMESTAMP, partitions_loaded BIGINT, process_id STRING, updated_at TIMESTAMP""",
        "comment": "Marca de agua vigente por servicio (avanza solo si pasan los controles)"},
    ("audit", "etl_watermark_history"): {"cols": """service_type STRING, previous_year INT, previous_month INT,
        watermark_year INT, watermark_month INT, max_pickup_datetime TIMESTAMP, process_id STRING,
        changed_at TIMESTAMP""", "append_only": True, "comment": "Historial de la marca de agua"},
    ("audit", "schema_diagnosis"): {"cols": """process_id STRING, service_type STRING, file_name STRING,
        file_path STRING, partition_year INT, partition_month INT, expected_columns INT, actual_columns INT,
        missing_columns STRING, missing_required STRING, extra_columns STRING, renamed_columns STRING,
        type_mismatches STRING, all_null_columns STRING, recovery_category STRING, diagnosed_at TIMESTAMP""",
        "append_only": True, "comment": "Esquema real vs esperado por archivo"},
    ("audit", "homologation_matrix"): {"cols": """canonical_column STRING, canonical_type STRING, yellow STRING,
        green STRING, fhvhv STRING, justification STRING""", "comment": "Matriz de homologación vigente"},
    ("audit", "quality_metrics_summary"): {"cols": METRICS_COLS,
        "checks": {"chk_conciliacion": "total_records = valid_records + rejected_records",
                   "chk_porcentaje": "quality_percentage BETWEEN 0 AND 100"},
        "comment": "Métricas vigentes por servicio/año/mes (MERGE)"},
    ("audit", "quality_metrics_history"): {"cols": METRICS_COLS, "append_only": True,
        "checks": {"chk_conciliacion": "total_records = valid_records + rejected_records"},
        "comment": "Historial de métricas por process_id"},
    ("audit", "raw_profile_columns"): {"cols": """process_id STRING, service_type STRING, year INT, month INT,
        file_name STRING, file_sha256 STRING, column_name STRING, data_type STRING, total_rows BIGINT,
        null_count BIGINT, null_pct DOUBLE, distinct_approx BIGINT, min_value STRING, max_value STRING,
        negative_count BIGINT, zero_count BIGINT, out_of_partition_count BIGINT, profiled_at TIMESTAMP""",
        "append_only": True, "comment": "Perfil por columna del Parquet crudo (antes de convertir nada)"},
    ("audit", "quality_baseline"): {"cols": """process_id STRING, service_type STRING, year INT, month INT,
        file_sha256 STRING, rules_fingerprint STRING, rule_id STRING, column_name STRING, expected_records BIGINT,
        total_rows BIGINT, profiled_at TIMESTAMP""", "append_only": True,
        "comment": "Línea base: rechazos esperados por regla y columna, calculados de forma independiente"},
    ("audit", "validation_results"): {"cols": """process_id STRING, check_id STRING, check_name STRING,
        passed BOOLEAN, detail STRING, validated_at TIMESTAMP""", "append_only": True},
    ("audit", "run_snapshot"): {"cols": """process_id STRING, service_type STRING, year INT, month INT,
        file_sha256 STRING, rules_fingerprint STRING, bronze_records BIGINT, silver_records BIGINT, rejected_distinct BIGINT, gold_records BIGINT,
        gold_total_amount DECIMAL(18,2), snapshot_at TIMESTAMP""", "append_only": True,
        "comment": "Foto por ejecución para demostrar idempotencia"},
    # ---------------------------- quarantine ----------------------------
    ("quarantine", "quarantine_files"): {"cols": """process_id STRING, source_system STRING, service_type STRING,
        file_name STRING, original_file_path STRING, quarantine_copy_path STRING, file_sha256 STRING,
        recovery_category STRING, rejection_reason STRING, captured_exception STRING, failure_stage STRING,
        recommended_action STRING, recovered_columns STRING, recovered_path STRING, unrecoverable_columns STRING,
        quarantined_at TIMESTAMP""", "append_only": True, "comment": "Archivos en cuarentena con evidencia"},
    ("quarantine", "quality_rejected_records"): {"cols": """process_id STRING, trip_id STRING, record_occurrence INT,
        service_type STRING, year INT, month INT, trip_date DATE, source_file STRING, file_sha256 STRING,
        rejection_stage STRING, rejection_rule STRING, rejection_column STRING, original_value STRING,
        technical_reason STRING, business_reason STRING, rules_fingerprint STRING, rejected_at TIMESTAMP""", "partition": PART,
        "append_only": True, "comment": "Una fila por registro, regla y columna incumplida"},
    # ------------------------------ capas ------------------------------
    ("bronze", "trips_bronze"): {"cols": TRIP_CANONICAL_COLS, "partition": PART,
        "comment": "Viajes leídos y reconstruidos al esquema canónico (con duplicados y errores)"},
    ("silver", "trips_evaluated"): {"cols": TRIP_CANONICAL_COLS + "," + DERIVED_COLS + """,
        violations ARRAY<STRUCT<priority:INT,rule_id:STRING,stage:STRING,column_name:STRING,original_value:STRING>>,
        quality_status STRING, main_rejection_rule STRING""", "partition": PART,
        "comment": "Staging: todos los registros evaluados (reemplaza a cache(), no disponible en serverless)"},
    ("silver", "trips_silver"): {"cols": TRIP_CANONICAL_COLS + "," + DERIVED_COLS + ", quality_status STRING",
        "partition": PART, "comment": "Viajes válidos, normalizados y con métricas derivadas"},
    ("gold", "gold_trips_clean"): {"cols": """trip_id STRING NOT NULL, service_type STRING, pickup_datetime TIMESTAMP,
        dropoff_datetime TIMESTAMP, trip_duration_minutes DOUBLE, trip_distance DOUBLE, pickup_location_id INT,
        dropoff_location_id INT, payment_type INT, fare_amount DECIMAL(12,2), tip_amount DECIMAL(12,2),
        total_amount DECIMAL(12,2), tip_percentage DOUBLE, average_speed_mph DOUBLE, year INT, month INT,
        source_file STRING, is_airport_trip BOOLEAN, is_suspicious_trip BOOLEAN, fare_per_mile DOUBLE,
        quality_status STRING, row_hash STRING, process_id STRING, loaded_at TIMESTAMP""",
        "partition": PART, "pk": "trip_id",
        "checks": {"chk_distancia": "trip_distance > 0", "chk_duracion": "trip_duration_minutes > 0",
                   "chk_fechas": "pickup_datetime < dropoff_datetime",
                   "chk_montos": "fare_amount >= 0 AND total_amount >= 0 AND (tip_amount IS NULL OR tip_amount >= 0)",
                   "chk_estado": "quality_status = 'VALID'",
                   "chk_servicio": "service_type IN ('yellow','green','fhvhv')",
                   "chk_mes": "month BETWEEN 1 AND 12"},
        "comment": "Viajes limpios (grano: un viaje)"},
    ("gold", "gold_daily_revenue"): {"cols": """service_type STRING, trip_date DATE, total_trips BIGINT,
        total_revenue DECIMAL(18,2), average_fare DOUBLE, average_tip DOUBLE, average_trip_distance DOUBLE,
        average_trip_duration DOUBLE, rejected_records BIGINT, quality_percentage DOUBLE, process_id STRING""",
        "comment": "Resumen diario por servicio"},
    ("gold", "dim_zone"): {"cols": """location_id INT, borough STRING, zone STRING, service_zone STRING,
        source_file STRING, file_sha256 STRING, loaded_at TIMESTAMP""",
        "comment": "Catálogo de zonas TLC (una fila por LocationID)"},
    ("gold", "gold_location_performance"): {"cols": """service_type STRING, pickup_location_id INT,
        pickup_borough STRING, pickup_zone STRING, dropoff_location_id INT, dropoff_borough STRING,
        dropoff_zone STRING, total_trips BIGINT, total_revenue DECIMAL(18,2), average_fare DOUBLE,
        average_distance DOUBLE, average_duration DOUBLE, suspicious_trip_count BIGINT, process_id STRING""",
        "comment": "Resumen por par origen-destino"},
}


def create_tables(spark, cfg: dict, delta: bool = True, log=print) -> None:
    """CREATE TABLE IF NOT EXISTS + propiedades + CHECK (idempotente: se puede ejecutar N veces)."""
    for (layer, name), spec in TABLES.items():
        full = utils.tbl(cfg, layer, name)
        cols = " ".join(spec["cols"].split())
        if delta and spec.get("pk"):
            cols += f", CONSTRAINT pk_{name} PRIMARY KEY ({spec['pk']}) NOT ENFORCED"
        part = f" PARTITIONED BY ({', '.join(spec['partition'])})" if spec.get("partition") else ""
        props = ""
        if delta and spec.get("append_only"):
            props = " TBLPROPERTIES ('delta.appendOnly' = 'true')"
        comment = f" COMMENT '{spec['comment']}'" if spec.get("comment") else ""
        using = "USING DELTA" if delta else "USING PARQUET"
        spark.sql(f"CREATE TABLE IF NOT EXISTS {full} ({cols}) {using}{part}{comment}{props}")
        if delta:
            existing = {r["key"] for r in spark.sql(f"SHOW TBLPROPERTIES {full}").collect()}
            for cname, expr in spec.get("checks", {}).items():
                if f"delta.constraints.{cname}" not in existing:
                    spark.sql(f"ALTER TABLE {full} ADD CONSTRAINT {cname} CHECK ({expr})")
        log(f"OK {full}")


# ---------------------------------------------------------------------------
# Escrituras
# ---------------------------------------------------------------------------
def _part_predicate(service: str, year: int, month: int, alias: str = "") -> str:
    # valores validados: servicio de una lista cerrada y enteros (no hay texto libre en el SQL)
    assert service in ("yellow", "green", "fhvhv"), service
    a = f"{alias}." if alias else ""
    return f"{a}service_type = '{service}' AND {a}year = {int(year)} AND {a}month = {int(month)}"


def overwrite_partition(spark, df, table: str, service: str, year: int, month: int) -> None:
    """Reemplaza SOLO la partición indicada (Delta replaceWhere). Repetir = mismo resultado."""
    (utils.align_to_table(spark, df, table).write.format("delta").mode("overwrite")
         .option("replaceWhere", _part_predicate(service, year, month)).saveAsTable(table))


def upsert(spark, df, table: str, keys: list[str]) -> None:
    """MERGE genérico por claves (tablas de control pequeñas: manifiesto, marca de agua)."""
    view = "_upsert_" + table.replace(".", "_")
    utils.align_to_table(spark, df, table).createOrReplaceTempView(view)
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    spark.sql(f"MERGE INTO {table} t USING {view} s ON {on} WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")


def bronze_already_loaded(spark, cfg: dict, service: str, year: int, month: int, sha: str) -> bool:
    t = utils.tbl(cfg, "bronze", "trips_bronze")
    return bool(spark.sql(f"SELECT 1 FROM {t} WHERE {_part_predicate(service, year, month)} AND file_sha256 = :sha LIMIT 1",
                          args={"sha": sha}).collect())


def append_new_rejections(spark, cfg: dict, rej_df) -> None:
    t = utils.tbl(cfg, "quarantine", "quality_rejected_records")
    keys = ["trip_id", "record_occurrence", "rejection_rule", "rejection_column", "file_sha256", "rules_fingerprint"]
    existing = spark.table(t).select(*keys, "service_type", "year", "month")
    new = rej_df.join(existing, keys + ["service_type", "year", "month"], "left_anti")
    utils.align_to_table(spark, new, t).write.mode("append").partitionBy(*PART).saveAsTable(t)


def upsert_metrics(spark, cfg: dict, metrics_df) -> None:
    t = utils.tbl(cfg, "audit", "quality_metrics_summary")
    h = utils.tbl(cfg, "audit", "quality_metrics_history")
    m = utils.align_to_table(spark, metrics_df, t)
    m.write.mode("append").saveAsTable(h)
    m.createOrReplaceTempView("_metrics_src")
    spark.sql(f"""MERGE INTO {t} t USING _metrics_src s
                  ON t.service_type = s.service_type AND t.year = s.year AND t.month = s.month
                  WHEN MATCHED THEN UPDATE SET *
                  WHEN NOT MATCHED THEN INSERT *""")


GOLD_TRIP_COLS = ["trip_id", "service_type", "pickup_datetime", "dropoff_datetime", "trip_duration_minutes",
                  "trip_distance", "pickup_location_id", "dropoff_location_id", "payment_type", "fare_amount",
                  "tip_amount", "total_amount", "tip_percentage", "average_speed_mph", "year", "month",
                  "source_file", "is_airport_trip", "is_suspicious_trip", "fare_per_mile", "quality_status"]


def gold_source(spark, cfg: dict, service: str, year: int, month: int, process_id: str):
    s = spark.table(utils.tbl(cfg, "silver", "trips_silver")).where(_part_predicate(service, year, month))
    s = s.select(*GOLD_TRIP_COLS)
    # row_hash: cambia solo si cambia el contenido -> el MERGE no reescribe filas iguales
    s = s.withColumn("row_hash", F.sha2(F.to_json(F.struct(*[c for c in GOLD_TRIP_COLS if c != "source_file"])), 256))
    return s.withColumn("process_id", F.lit(process_id)).withColumn("loaded_at", F.current_timestamp())


def merge_gold_partition(spark, cfg: dict, service: str, year: int, month: int, process_id: str) -> dict:
    t = utils.tbl(cfg, "gold", "gold_trips_clean")
    src = utils.align_to_table(spark, gold_source(spark, cfg, service, year, month, process_id), t)
    src.createOrReplaceTempView("_gold_src")
    pred = _part_predicate(service, year, month, alias="t")
    spark.sql(f"""MERGE INTO {t} t USING _gold_src s
                  ON t.service_type = s.service_type AND t.year = s.year AND t.month = s.month
                     AND {pred} AND t.trip_id = s.trip_id
                  WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET *
                  WHEN NOT MATCHED THEN INSERT *
                  WHEN NOT MATCHED BY SOURCE AND {pred} THEN DELETE""")
    return last_operation_metrics(spark, t)


def last_operation_metrics(spark, table: str) -> dict:
    row = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").collect()[0]
    om = row["operationMetrics"] or {}
    return {"version": row["version"], "operation": row["operation"],
            "inserted": int(om.get("numTargetRowsInserted", 0)), "updated": int(om.get("numTargetRowsUpdated", 0)),
            "deleted": int(om.get("numTargetRowsDeleted", 0))}


def rebuild_gold_aggregates(spark, cfg: dict, process_id: str) -> None:
    """Reconstruye los agregados de gold.

    gold_daily_revenue usa FULL OUTER JOIN entre viajes válidos y rechazos por día: así ningún rechazo
    se pierde (Fase 5, porcentaje de rechazados). Quedan visibles:
      * días que solo tienen rechazos (p. ej. viajes de 2008 en el archivo de 2023-01, regla R04):
        total_trips = 0 y quality_percentage = 0;
      * rechazos sin fecha de recogida válida (R01/R02 sobre pickup_datetime): trip_date = NULL.
    Con esto sum(rejected_records) = rechazos distintos vigentes (control C13).
    """
    g = spark.table(utils.tbl(cfg, "gold", "gold_trips_clean"))
    from src.quality_rules import current_rejections
    rej = (current_rejections(spark, cfg)            # versión vigente del archivo y de las reglas
                .select("service_type", "year", "month", "trip_date", "trip_id", "record_occurrence").distinct()
                .groupBy("service_type", "trip_date").agg(F.count(F.lit(1)).alias("rejected_records")))
    daily = (g.groupBy("service_type", F.to_date("pickup_datetime").alias("trip_date"))
              .agg(F.count(F.lit(1)).alias("total_trips"),
                   F.sum("total_amount").cast("decimal(18,2)").alias("total_revenue"),
                   F.round(F.avg("fare_amount").cast("double"), 4).alias("average_fare"),
                   F.round(F.avg("tip_amount").cast("double"), 4).alias("average_tip"),
                   F.round(F.avg("trip_distance"), 4).alias("average_trip_distance"),
                   F.round(F.avg("trip_duration_minutes"), 4).alias("average_trip_duration"))
              .join(rej, ["service_type", "trip_date"], "full_outer")
              .fillna({"rejected_records": 0, "total_trips": 0})
              .withColumn("quality_percentage",
                          F.round(F.col("total_trips") * 100.0 / (F.col("total_trips") + F.col("rejected_records")), 4))
              .withColumn("process_id", F.lit(process_id)))
    t_d = utils.tbl(cfg, "gold", "gold_daily_revenue")
    utils.align_to_table(spark, daily, t_d).write.format("delta").mode("overwrite").saveAsTable(t_d)

    loc_ids = (g.groupBy("service_type", "pickup_location_id", "dropoff_location_id")
             .agg(F.count(F.lit(1)).alias("total_trips"),
                  F.sum("total_amount").cast("decimal(18,2)").alias("total_revenue"),
                  F.round(F.avg("fare_amount").cast("double"), 4).alias("average_fare"),
                  F.round(F.avg("trip_distance"), 4).alias("average_distance"),
                  F.round(F.avg("trip_duration_minutes"), 4).alias("average_duration"),
                  F.sum(F.col("is_suspicious_trip").cast("int")).cast("bigint").alias("suspicious_trip_count"))
             .withColumn("process_id", F.lit(process_id)))
    loc = enrich_with_zones(spark, cfg, loc_ids, process_id)
    t_l = utils.tbl(cfg, "gold", "gold_location_performance")
    utils.align_to_table(spark, loc, t_l).write.format("delta").mode("overwrite").saveAsTable(t_l)


def load_zone_dim(spark, cfg: dict) -> dict:
    """Carga gold.dim_zone desde el CSV de raw, con esquema explícito, y verifica que la clave sea única.

    La clave única es lo que garantiza que el join no multiplique viajes: si LocationID 132
    apareciera dos veces, cada viaje desde JFK se contaría dos veces.
    """
    zl = cfg["sources"]["tlc"].get("zone_lookup")
    path = utils.volume_path(cfg, "raw_files", zl["raw_path"]) if zl else None
    if not path or not os.path.exists(path):
        return {"status": "SIN_CATALOGO", "path": path}
    z = (spark.read.option("header", True)
              .schema("LocationID INT, Borough STRING, Zone STRING, service_zone STRING").csv(path))
    total, distinct = z.count(), z.select("LocationID").distinct().count()
    nulls = z.where(F.col("LocationID").isNull()).count()
    if total != distinct or nulls:
        raise RuntimeError(f"Catálogo de zonas inválido: {total} filas, {distinct} LocationID distintos, {nulls} nulos. "
                           "Un catálogo con claves repetidas multiplicaría viajes en el join.")
    dim = z.select(F.col("LocationID").alias("location_id"), F.col("Borough").alias("borough"),
                   F.col("Zone").alias("zone"), "service_zone",
                   F.lit(path).alias("source_file"), F.lit(utils.sha256_file(path)).alias("file_sha256"),
                   F.current_timestamp().alias("loaded_at"))
    t = utils.tbl(cfg, "gold", "dim_zone")
    utils.align_to_table(spark, dim, t).write.format("delta").mode("overwrite").saveAsTable(t)
    return {"status": "OK", "rows": total, "path": path}


def enrich_with_zones(spark, cfg: dict, loc_ids, process_id: str):
    """Join seguro N (pares origen-destino) <- 1 (zona): left join, conteo y monto iguales antes y después, huérfanas reportadas."""
    info = load_zone_dim(spark, cfg)
    if info["status"] != "OK":
        utils.log_event(spark, cfg, process_id, "GOLD", "GOLD_ENRICH", "SIN_CATALOGO", 0, info)
        return (loc_ids.withColumn("pickup_borough", F.lit(None).cast("string")).withColumn("pickup_zone", F.lit(None).cast("string"))
                       .withColumn("dropoff_borough", F.lit(None).cast("string")).withColumn("dropoff_zone", F.lit(None).cast("string")))
    dim = spark.table(utils.tbl(cfg, "gold", "dim_zone"))
    pu = dim.select(F.col("location_id").alias("pickup_location_id"), F.col("borough").alias("pickup_borough"),
                    F.col("zone").alias("pickup_zone"))
    do = dim.select(F.col("location_id").alias("dropoff_location_id"), F.col("borough").alias("dropoff_borough"),
                    F.col("zone").alias("dropoff_zone"))
    out = (loc_ids.join(F.broadcast(pu), "pickup_location_id", "left")
                  .join(F.broadcast(do), "dropoff_location_id", "left"))
    agg = lambda d: d.agg(F.count(F.lit(1)).alias("n"), F.sum("total_trips").alias("trips"),  # noqa: E731
                          F.sum("total_revenue").alias("rev")).collect()[0]
    before, after = agg(loc_ids), agg(out)
    orphans = sorted({r["id"] for r in out.where(F.col("pickup_borough").isNull()).select(F.col("pickup_location_id").alias("id"))
                     .union(out.where(F.col("dropoff_borough").isNull()).select(F.col("dropoff_location_id").alias("id")))
                     .distinct().collect()})
    ok = before["n"] == after["n"] and before["trips"] == after["trips"] and before["rev"] == after["rev"]
    utils.log_event(spark, cfg, process_id, "GOLD", "GOLD_ENRICH", "OK" if ok else "JOIN_MULTIPLICO_FILAS", after["n"],
                    {"pares_antes": before["n"], "pares_despues": after["n"], "viajes_antes": before["trips"],
                     "viajes_despues": after["trips"], "ingreso_antes": str(before["rev"]), "ingreso_despues": str(after["rev"]),
                     "zonas_huerfanas": orphans})
    if not ok:
        raise RuntimeError(f"El join con dim_zone cambió conteos o montos: antes {before}, después {after}")
    return out


def optimize_gold(spark, cfg: dict) -> list:
    """Compacta archivos pequeños y ordena por zona (data skipping para filtros por origen/destino)."""
    t = utils.tbl(cfg, "gold", "gold_trips_clean")
    z = ", ".join(cfg["gold"]["zorder_columns"])
    return spark.sql(f"OPTIMIZE {t} ZORDER BY ({z})").collect()


def export_gold_parquet(spark, cfg: dict) -> list[dict]:
    """Parquet 'puro' (sin _delta_log) para consumidores externos, con número de archivos controlado."""
    out = []
    n = int(cfg["gold"]["export_files_per_partition"])
    for name in cfg["gold"]["export_tables"]:
        dest = utils.volume_path(cfg, "gold_export", name)
        spark.table(utils.tbl(cfg, "gold", name)).repartition(n).write.mode("overwrite").parquet(dest)
        out.append({"table": name, "path": dest})
    return out


def _last_events(spark, cfg: dict, event: str) -> dict:
    rows = spark.sql(
        f"""SELECT get_json_object(details, '$.service_type') s, CAST(get_json_object(details, '$.year') AS INT) y,
                   CAST(get_json_object(details, '$.month') AS INT) m,
                   max_by(get_json_object(details, '$.file_sha256'), logged_at) sha,
                   max_by(get_json_object(details, '$.fingerprint'), logged_at) fp
            FROM {utils.tbl(cfg, 'audit', 'etl_run_log')}
            WHERE event = :e AND status = 'OK' GROUP BY 1, 2, 3""", args={"e": event}).collect()
    return {(r["s"], r["y"], r["m"]): (r["sha"], r["fp"]) for r in rows}


def gold_sync_status(spark, cfg: dict) -> list[dict]:
    """Por partición cargada (manifiesto): ¿silver y gold están al día con su archivo y sus reglas actuales?"""
    from src.quality_rules import current_fingerprint
    fp = current_fingerprint(cfg)
    enabled = utils.services_enabled(cfg)
    silver, gold = _last_events(spark, cfg, "SILVER_PARTITION"), _last_events(spark, cfg, "GOLD_MERGE")
    out = []
    for r in spark.table(utils.tbl(cfg, "audit", "partition_manifest")).orderBy(*PART).collect():
        if r["service_type"] not in enabled:
            continue
        key, cur = (r["service_type"], r["year"], r["month"]), (r["file_sha256"], fp)
        out.append({"service_type": key[0], "year": key[1], "month": key[2], "file_sha256": cur[0], "fingerprint": fp,
                    "silver_ready": silver.get(key) == cur, "pending": gold.get(key) != cur,
                    "motivo": (r["last_decision"] or "NUEVA") if key not in gold else ("CORREGIDA" if gold[key][0] != cur[0] else
                              ("REGLAS_CAMBIADAS" if gold[key][1] != fp else "SIN_CAMBIOS"))})
    return out


def run_gold(spark, cfg: dict, process_id: str, logger, force: bool = False) -> list[dict]:
    """MERGE en gold SOLO de las particiones pendientes (nuevas, corregidas o con reglas nuevas)."""
    out, merged = [], 0
    for p in gold_sync_status(spark, cfg):
        tag = f"{p['service_type']} {p['year']}-{p['month']:02d}"
        if not p["pending"] and not force:
            out.append({**p, "operation": "OMITIDO_SIN_CAMBIOS", "inserted": 0, "updated": 0, "deleted": 0})
            continue
        if not p["silver_ready"]:
            raise RuntimeError(f"{tag}: silver no está al día con su archivo y reglas actuales. Ejecute 03 antes de 04.")
        r = merge_gold_partition(spark, cfg, p["service_type"], p["year"], p["month"], process_id)
        merged += 1
        out.append({**p, **r})
        logger.info(f"gold {tag} ({p['motivo']}): +{r['inserted']} ~{r['updated']} -{r['deleted']}")
        utils.log_event(spark, cfg, process_id, "GOLD", "GOLD_MERGE", "OK", r["inserted"],
                        {"service_type": p["service_type"], "year": p["year"], "month": p["month"],
                         "file_sha256": p["file_sha256"], "fingerprint": p["fingerprint"], "motivo": p["motivo"], **r})
    if merged or force or spark.table(utils.tbl(cfg, "gold", "gold_daily_revenue")).limit(1).count() == 0:
        rebuild_gold_aggregates(spark, cfg, process_id)
    return out
