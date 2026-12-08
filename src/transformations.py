"""
transformations.py — Fase 4: trip_id, métricas derivadas, banderas y ocurrencias.

Todo con funciones nativas de Spark (sin UDF de Python), con try_divide/timestampdiff
para que el modo ANSI de serverless no rompa el proceso ante divisiones por cero.
"""
from __future__ import annotations

import re

from pyspark.sql import Window
from pyspark.sql import functions as F


def normalize_column_name(name: str) -> str:
    """CamelCase / mayúsculas -> snake_case. Ej.: PULocationID -> pu_location_id, Airport_fee -> airport_fee."""
    s = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", name)
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", s)
    return re.sub(r"[^0-9a-zA-Z]+", "_", s).strip("_").lower()


def business_columns(canonical: dict) -> list[str]:
    return [c["name"] for c in canonical["columns"] if c["kind"] in ("business", "service_extra")]


def add_trip_id(df, canonical: dict):
    """trip_id determinista = SHA-256(servicio | todas las columnas de negocio).

    NO incluye process_id, ingestion_timestamp ni source_file: así el mismo viaje produce
    el mismo trip_id en cada ejecución (idempotencia) y dos filas idénticas del mismo archivo
    producen el mismo trip_id (detección de duplicados técnicos).
    """
    parts = [F.col("service_type")] + [F.coalesce(F.col(c).cast("string"), F.lit("∅")) for c in business_columns(canonical)]
    # Un NULL que viene así del archivo y un NULL que nace de un error de conversión NO son el mismo viaje
    parts.append(F.coalesce(F.array_join(F.array_sort(F.col("cast_error_columns")), ","), F.lit("")))
    return df.withColumn("trip_id", F.sha2(F.concat_ws("|", *parts), 256))


def add_derived(df, cfg: dict):
    q = cfg["quality"]
    airports = [int(x) for x in q["airport_location_ids"]]
    secs = F.expr("timestampdiff(SECOND, pickup_datetime, dropoff_datetime)")
    duration = F.round(secs / F.lit(60.0), 2)
    df = df.withColumn("trip_duration_minutes", duration)
    df = df.withColumn("average_speed_mph",
                       F.round(F.expr("try_divide(trip_distance, trip_duration_minutes / 60.0)"), 2))
    df = df.withColumn("fare_per_mile",
                       F.when(F.col("trip_distance") > 0,
                              F.round(F.expr("try_divide(cast(fare_amount as double), trip_distance)"), 4)))
    df = df.withColumn("tip_percentage",
                       F.when(F.col("fare_amount") > 0,
                              F.round(F.expr("try_divide(cast(tip_amount as double) * 100, cast(fare_amount as double))"), 2)))
    df = df.withColumn(
        "is_airport_trip",
        F.coalesce(F.col("airport_fee") > 0, F.lit(False))
        | F.coalesce(F.col("pickup_location_id").isin(airports), F.lit(False))
        | F.coalesce(F.col("dropoff_location_id").isin(airports), F.lit(False))
        | F.coalesce(F.col("ratecode_id").isin(2, 3), F.lit(False)),        # 2 = JFK, 3 = Newark
    )
    df = df.withColumn("processing_date", F.current_date())
    return df


def add_occurrence(df):
    """Número de ocurrencia del trip_id dentro del archivo: 1 = se conserva; >1 = duplicado técnico.

    Las filas con el mismo trip_id son idénticas en todas las columnas de negocio, así que
    cuál recibe el 1 no cambia el resultado: es determinista en contenido.
    """
    w = Window.partitionBy("service_type", "year", "month", "trip_id").orderBy("source_file")
    return df.withColumn("record_occurrence", F.row_number().over(w))


def add_suspicious(df, cfg: dict, rules: dict):
    conds = [F.coalesce(F.expr(c.format(**cfg["quality"])), F.lit(False)) for c in rules["suspicious_conditions"]]
    flag = conds[0]
    for c in conds[1:]:
        flag = flag | c
    return df.withColumn("is_suspicious_trip", flag)


def add_fare_outlier(df, cfg: dict):
    """Outlier de tarifa por milla con IQR por archivo (servicio, año, mes). Solo bandera, no rechazo."""
    k = float(cfg["quality"]["outlier_iqr_factor"])
    keys = ["service_type", "year", "month"]
    base = df.where((F.col("trip_distance") > 0) & (F.col("fare_amount") > 0))
    thr = (base.groupBy(*keys)
               .agg(F.percentile_approx("fare_per_mile", [0.25, 0.75], 1000).alias("q"))
               .select(*keys, F.col("q")[0].alias("q1"), F.col("q")[1].alias("q3"))
               .withColumn("lo", F.col("q1") - k * (F.col("q3") - F.col("q1")))
               .withColumn("hi", F.col("q3") + k * (F.col("q3") - F.col("q1"))))
    out = df.join(F.broadcast(thr.select(*keys, "lo", "hi")), keys, "left")
    out = out.withColumn("is_fare_outlier",
                         F.coalesce((F.col("fare_per_mile") < F.col("lo")) | (F.col("fare_per_mile") > F.col("hi")),
                                    F.lit(False)))
    return out.drop("lo", "hi")


def transform(bronze_df, cfg: dict, canonical: dict, rules: dict):
    """Bronze reconstruido -> registro transformado (todavía sin decidir válido/rechazado)."""
    df = add_trip_id(bronze_df, canonical)
    df = add_derived(df, cfg)
    df = add_occurrence(df)
    df = add_suspicious(df, cfg, rules)
    df = add_fare_outlier(df, cfg)
    return df
