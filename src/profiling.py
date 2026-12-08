"""
profiling.py — perfilado de raw y línea base de calidad (antes de aplicar las reglas).

Dos productos por archivo TLC (como la Fase A del taller):

1. audit.raw_profile_columns: perfil de CADA columna tal como viene en el archivo (tipo real,
   nulos, distintos aproximados, mínimo, máximo, negativos, ceros, fechas fuera del mes).
   Se lee el Parquet sin convertir nada: así se ve el dato original.

2. audit.quality_baseline: cuántos registros DEBERÍAN rechazarse por cada regla y columna.
   Las condiciones están escritas aquí de nuevo, a mano, sin leer business_rules.json: es una
   segunda implementación independiente. El control C11 del notebook 06 exige que coincida
   exactamente con lo que rechazó el pipeline. Si alguien cambia una regla en el JSON y no aquí
   (o al revés), C11 lo detecta.
"""
from __future__ import annotations

import os

from pyspark.sql import functions as F
from pyspark.sql import types as T

from src import utils

NUMERIC = (T.ByteType, T.ShortType, T.IntegerType, T.LongType, T.FloatType, T.DoubleType, T.DecimalType)


def _is_ts(dt) -> bool:
    return isinstance(dt, T.TimestampType) or type(dt).__name__ == "TimestampNTZType"


# ---------------------------------------------------------------------------
# 1. Perfil por columna (dato crudo)
# ---------------------------------------------------------------------------
def profile_columns(df, year: int, month: int) -> list[dict]:
    """Una sola pasada sobre el archivo: todas las métricas de todas las columnas en un agg."""
    aggs = [F.count(F.lit(1)).alias("__rows")]
    for i, f in enumerate(df.schema.fields):
        c = F.col(f"`{f.name}`")
        aggs.append(F.sum(F.when(c.isNull(), 1).otherwise(0)).alias(f"{i}_nulls"))
        if isinstance(f.dataType, T.NullType):
            continue
        aggs.append(F.approx_count_distinct(c).alias(f"{i}_distinct"))
        aggs.append(F.min(c).cast("string").alias(f"{i}_min"))
        aggs.append(F.max(c).cast("string").alias(f"{i}_max"))
        if isinstance(f.dataType, NUMERIC):
            aggs.append(F.sum(F.when(c < 0, 1).otherwise(0)).alias(f"{i}_neg"))
            aggs.append(F.sum(F.when(c == 0, 1).otherwise(0)).alias(f"{i}_zero"))
        if _is_ts(f.dataType):
            aggs.append(F.sum(F.when((F.year(c) != year) | (F.month(c) != month), 1).otherwise(0)).alias(f"{i}_oop"))
    r = df.agg(*aggs).collect()[0].asDict()
    rows = r["__rows"]
    out = []
    for i, f in enumerate(df.schema.fields):
        nulls = r.get(f"{i}_nulls") or 0
        out.append({"column_name": f.name, "data_type": f.dataType.simpleString(), "total_rows": rows,
                    "null_count": nulls, "null_pct": round(nulls * 100.0 / rows, 4) if rows else None,
                    "distinct_approx": r.get(f"{i}_distinct"), "min_value": r.get(f"{i}_min"),
                    "max_value": r.get(f"{i}_max"), "negative_count": r.get(f"{i}_neg"),
                    "zero_count": r.get(f"{i}_zero"), "out_of_partition_count": r.get(f"{i}_oop")})
    return out


# ---------------------------------------------------------------------------
# 2. Línea base: rechazos esperados por regla y columna (implementación independiente)
# ---------------------------------------------------------------------------
def baseline_counts(canon_df, cfg: dict, canonical: dict, rules: dict) -> list[dict]:
    """canon_df = el archivo reconstruido al esquema canónico (lo mismo que irá a bronze).

    Se cuentan los registros DISTINTOS (las copias exactas se cuentan aparte como R10), igual
    que hace el pipeline: una copia se rechaza solo por ser duplicado.
    """
    q = cfg["quality"]
    biz = [c["name"] for c in canonical["columns"] if c["kind"] in ("business", "service_extra")]
    total = canon_df.count()
    d = canon_df.dropDuplicates(["service_type", *biz, "cast_error_columns"])

    # Duración y velocidad calculadas aquí, con la misma definición del enunciado
    dur = F.round(F.expr("timestampdiff(SECOND, pickup_datetime, dropoff_datetime)") / F.lit(60.0), 2)
    d = d.withColumn("_dur", dur)
    d = d.withColumn("_speed", F.round(F.expr("try_divide(trip_distance, _dur / 60.0)"), 2))

    cond = {}
    by_id = {r["rule_id"]: r for r in rules["reject_rules"]}          # solo para saber QUÉ columnas revisa cada regla
    for col in by_id["R01_NULO_CRITICO"]["columns"]:
        cond[("R01_NULO_CRITICO", col)] = F.col(col).isNull()
    for col in by_id["R02_TIPO_INVALIDO"]["columns"]:
        cond[("R02_TIPO_INVALIDO", col)] = F.array_contains("cast_error_columns", col)
    p, dr = F.col("pickup_datetime"), F.col("dropoff_datetime")
    cond[("R03_FECHA_FUTURA", "pickup_datetime")] = p > F.current_timestamp()
    cond[("R04_FECHA_FUERA_DE_PARTICION", "pickup_datetime")] = (F.year(p) != F.col("year")) | (F.month(p) != F.col("month"))
    cond[("R05_FECHAS_INVERTIDAS", "pickup_datetime")] = p > dr
    cond[("R06_DURACION_INVALIDA", "trip_duration_minutes")] = (p <= dr) & ((F.col("_dur") <= 0) | (F.col("_dur") > q["max_duration_minutes"]))
    for col in by_id["R07_MONTO_NEGATIVO"]["columns"]:
        cond[("R07_MONTO_NEGATIVO", col)] = F.col(col) < 0
    cond[("R08_DISTANCIA_INVALIDA", "trip_distance")] = F.col("trip_distance") <= 0
    cond[("R09_VELOCIDAD_IRREAL", "average_speed_mph")] = F.col("_speed") > q["max_speed_mph"]

    keys = list(cond)
    aggs = [F.count(F.lit(1)).alias("__distinct")] + \
           [F.sum(F.when(cond[k], 1).otherwise(0)).alias(f"k{i}") for i, k in enumerate(keys)]
    r = d.agg(*aggs).collect()[0].asDict()
    out = [{"rule_id": "R10_DUPLICADO_TECNICO", "column_name": "trip_id", "expected_records": total - r["__distinct"]}]
    out += [{"rule_id": k[0], "column_name": k[1], "expected_records": int(r[f"k{i}"] or 0)} for i, k in enumerate(keys)]
    return [{**o, "total_rows": total} for o in out]


# ---------------------------------------------------------------------------
# Orquestación: un archivo a la vez, idempotente por (huella del archivo, huella de reglas)
# ---------------------------------------------------------------------------
COL_SCHEMA = ("process_id string, service_type string, year int, month int, file_name string, file_sha256 string, "
              "column_name string, data_type string, total_rows bigint, null_count bigint, null_pct double, "
              "distinct_approx bigint, min_value string, max_value string, negative_count bigint, zero_count bigint, "
              "out_of_partition_count bigint")
BASE_SCHEMA = ("process_id string, service_type string, year int, month int, file_sha256 string, rules_fingerprint string, "
               "rule_id string, column_name string, expected_records bigint, total_rows bigint")


def run_profiling(spark, cfg: dict, process_id: str, canonical: dict, expected_by_service: dict, rules: dict,
                  fingerprint: str, logger) -> list[dict]:
    from src.schema_recovery import reconstruct

    inv = spark.sql(f"""SELECT * FROM {utils.tbl(cfg, 'audit', 'audit_file_inventory')}
                        WHERE process_id = :pid AND source_system = :src ORDER BY service_type, partition_year, partition_month""",
                    args={"pid": process_id, "src": cfg["sources"]["tlc"]["source_system"]}).collect()
    t_col, t_base = utils.tbl(cfg, "audit", "raw_profile_columns"), utils.tbl(cfg, "audit", "quality_baseline")
    # La clave es partición + huella: el mismo contenido en otra partición es OTRO perfil
    # (las fechas fuera del mes y la regla R04 dependen del año y mes de la partición).
    pk = ["service_type", "year", "month", "file_sha256"]
    done_cols = {tuple(r) for r in spark.table(t_col).select(*pk).distinct().collect()}
    done_base = {tuple(r) for r in spark.table(t_base).select(*pk, "rules_fingerprint").distinct().collect()}
    out = []
    for r in inv:
        cat = r["recovery_category"]
        if cat.startswith("NOT_RECOVERABLE") or cat == "PARTIALLY_RECOVERABLE" or r["partition_check"] != "OK":
            out.append({"file_name": r["file_name"], "status": "NO_SE_PERFILA (cuarentena)"})
            continue
        svc, y, m, sha = r["service_type"], r["partition_year"], r["partition_month"], r["file_sha256"]
        status = []
        raw = spark.read.parquet(r["file_path"])
        if (svc, y, m, sha) not in done_cols:
            prof = profile_columns(raw, y, m)
            rows = [(process_id, svc, y, m, r["file_name"], sha, p["column_name"], p["data_type"], p["total_rows"],
                     p["null_count"], p["null_pct"], p["distinct_approx"], p["min_value"], p["max_value"],
                     p["negative_count"], p["zero_count"], p["out_of_partition_count"]) for p in prof]
            df = spark.createDataFrame(rows, COL_SCHEMA).withColumn("profiled_at", F.current_timestamp())
            utils.align_to_table(spark, df, t_col).write.mode("append").saveAsTable(t_col)
            status.append(f"perfil {len(prof)} columnas")
        else:
            status.append("perfil OMITIDO (misma huella)")
        if (svc, y, m, sha, fingerprint) not in done_base:
            canon = reconstruct(raw, svc, cfg, canonical, expected_by_service[svc],
                                {"service_type": svc, "year": y, "month": m, "source_file": r["file_path"],
                                 "file_sha256": sha, "process_id": process_id})
            base = baseline_counts(canon, cfg, canonical, rules)
            rows = [(process_id, svc, y, m, sha, fingerprint, b["rule_id"], b["column_name"], b["expected_records"],
                     b["total_rows"]) for b in base]
            df = spark.createDataFrame(rows, BASE_SCHEMA).withColumn("profiled_at", F.current_timestamp())
            utils.align_to_table(spark, df, t_base).write.mode("append").saveAsTable(t_base)
            status.append(f"línea base: {sum(b['expected_records'] for b in base if b['expected_records'])} incumplimientos esperados")
        else:
            status.append("línea base OMITIDA (mismo archivo y reglas)")
        out.append({"file_name": r["file_name"], "status": " · ".join(status)})
        logger.info(f"{r['file_name']}: {' · '.join(status)}")
    return out


def baseline_vs_rejections(spark, cfg: dict):
    """Línea base vigente vs rechazos vigentes, por partición, regla y columna (lo usa el control C11)."""
    from src.quality_rules import current_fingerprint, current_rejections
    keys = ["service_type", "year", "month", "file_sha256"]
    files = spark.table(utils.tbl(cfg, "bronze", "trips_bronze")).select(*keys).distinct()
    base = (spark.table(utils.tbl(cfg, "audit", "quality_baseline"))
                 .where(F.col("rules_fingerprint") == current_fingerprint(cfg))
                 .join(F.broadcast(files), keys, "left_semi")
                 .dropDuplicates(keys + ["rule_id", "column_name"])
                 .select("service_type", "year", "month", "rule_id", "column_name", "expected_records"))
    rej = current_rejections(spark, cfg)
    got = (rej.where((F.col("record_occurrence") == 1) | (F.col("rejection_rule") == "R10_DUPLICADO_TECNICO"))
              .groupBy("service_type", "year", "month", F.col("rejection_rule").alias("rule_id"),
                       F.col("rejection_column").alias("column_name"))
              .agg(F.countDistinct("trip_id", "record_occurrence").alias("rejected_records")))
    cmp = (base.join(got, ["service_type", "year", "month", "rule_id", "column_name"], "full_outer")
               .fillna(0, ["expected_records", "rejected_records"])
               .withColumn("difference", F.col("rejected_records") - F.col("expected_records")))
    partitions_without_baseline = files.join(base.select("service_type", "year", "month").distinct(),
                                             ["service_type", "year", "month"], "left_anti")
    return cmp, partitions_without_baseline
