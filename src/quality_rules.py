"""
quality_rules.py — Fase 5: reglas explícitas (metadata/business_rules.json), separación
válidos/rechazados, tabla de rechazos y métricas de calidad.

Cada registro recibe un arreglo `violations` con TODAS las reglas que incumple
(struct ordenable: priority primero). El motivo principal es el de menor prioridad,
igual que el reason_code principal + reason_codes del taller: ningún problema se pierde.
"""
from __future__ import annotations

import json
import os

from pyspark.sql import functions as F
from pyspark.sql import types as T

VIOLATION_TYPE = "struct<priority:int,rule_id:string,stage:string,column_name:string,original_value:string>"


def load_rules(cfg: dict) -> dict:
    with open(os.path.join(cfg["_root"], cfg["metadata"]["business_rules"]), encoding="utf-8") as fh:
        return json.load(fh)


def _fmt(text: str, cfg: dict, col: str | None = None) -> str:
    params = dict(cfg["quality"])
    if col is not None:
        params["col"] = col
    return text.format(**params)


def rule_catalog(spark, rules: dict):
    rows = [(r["rule_id"], r["stage"], r["technical_reason"], r["business_reason"]) for r in rules["reject_rules"]]
    d = rules["duplicate_rule"]
    rows.append((d["rule_id"], d["stage"], d["technical_reason"], d["business_reason"]))
    return spark.createDataFrame(rows, "rule_id string, rule_stage string, technical_reason string, business_reason string")


def evaluate(df, cfg: dict, rules: dict):
    """Agrega violations, quality_status y main_rejection_rule."""
    checks = []
    for r in rules["reject_rules"]:
        for col in r["columns"]:
            cond = F.expr(_fmt(r["condition"], cfg, col))
            val = F.expr(_fmt(r["value_expr"], cfg, col)).cast("string")
            checks.append(F.when(cond, F.struct(F.lit(int(r["priority"])).alias("priority"), F.lit(r["rule_id"]).alias("rule_id"),
                                                F.lit(r["stage"]).alias("stage"), F.lit(col).alias("column_name"),
                                                val.alias("original_value"))))
    business = F.array_compact(F.array(*checks))
    d = rules["duplicate_rule"]
    dup = F.array(F.struct(F.lit(int(d["priority"])).alias("priority"), F.lit(d["rule_id"]).alias("rule_id"),
                           F.lit(d["stage"]).alias("stage"), F.lit(d["column"]).alias("column_name"),
                           F.concat(F.lit("ocurrencia "), F.col("record_occurrence").cast("string")).alias("original_value")))
    # La copia (ocurrencia > 1) se rechaza SOLO como duplicado: sus otros problemas ya quedan
    # registrados en la ocurrencia 1, que es idéntica.
    violations = F.when(F.col("record_occurrence") > 1, dup).otherwise(business).cast(f"array<{VIOLATION_TYPE}>")
    return (df.withColumn("violations", violations)
              .withColumn("quality_status", F.when(F.size("violations") == 0, F.lit("VALID")).otherwise(F.lit("REJECTED")))
              .withColumn("main_rejection_rule", F.array_min("violations")["rule_id"]))


def rejected_records(evaluated, spark, rules: dict, process_id: str, fingerprint: str):
    """Una fila por (registro, regla, columna) incumplida."""
    cat = rule_catalog(spark, rules)
    ex = (evaluated.where(F.col("quality_status") == "REJECTED")
                   .select("trip_id", "record_occurrence", "service_type", "year", "month",
                           F.to_date("pickup_datetime").alias("trip_date"), "source_file", "file_sha256",
                           F.explode("violations").alias("v")))
    return (ex.select("trip_id", "record_occurrence", "service_type", "year", "month", "trip_date",
                      "source_file", "file_sha256",
                      F.col("v.stage").alias("rejection_stage"), F.col("v.rule_id").alias("rejection_rule"),
                      F.col("v.column_name").alias("rejection_column"), F.col("v.original_value").alias("original_value"))
              .join(F.broadcast(cat.select("rule_id", "technical_reason", "business_reason")
                                   .withColumnRenamed("rule_id", "rejection_rule")), "rejection_rule", "left")
              .withColumn("process_id", F.lit(process_id))
              .withColumn("rules_fingerprint", F.lit(fingerprint))
              .withColumn("rejected_at", F.current_timestamp()))


def has_rule(rule_id: str):
    return F.exists("violations", lambda v: v["rule_id"] == F.lit(rule_id))


def quality_metrics(evaluated, process_id: str):
    keys = ["service_type", "year", "month"]
    m = evaluated.groupBy(*keys).agg(
        F.count(F.lit(1)).alias("total_records"),
        F.sum(F.when(F.col("quality_status") == "VALID", 1).otherwise(0)).alias("valid_records"),
        F.sum(F.when(F.col("quality_status") == "REJECTED", 1).otherwise(0)).alias("rejected_records"),
        F.sum(F.when(F.col("record_occurrence") > 1, 1).otherwise(0)).alias("duplicate_records"),
        F.sum(F.when(has_rule("R01_NULO_CRITICO"), 1).otherwise(0)).alias("null_critical_records"),
        F.sum(F.when((F.col("record_occurrence") == 1) & F.col("is_suspicious_trip"), 1).otherwise(0)).alias("suspicious_records"),
        F.sum(F.when((F.col("record_occurrence") == 1) & F.col("is_fare_outlier"), 1).otherwise(0)).alias("outlier_records"),
        F.sum(F.when(has_rule("R02_TIPO_INVALIDO"), 1).otherwise(0)).alias("cast_error_records"),
    )
    return (m.withColumn("quality_percentage",
                         F.round(F.col("valid_records") * 100.0 / F.col("total_records"), 4))
             .withColumn("process_id", F.lit(process_id))
             .withColumn("processed_at", F.current_timestamp()))


def rule_breakdown(evaluated):
    """Registros por motivo principal (para el reporte)."""
    return (evaluated.where(F.col("quality_status") == "REJECTED")
                     .groupBy("service_type", "year", "month", "main_rejection_rule").count())


def current_fingerprint(cfg: dict) -> str:
    from src import utils
    return rules_fingerprint(cfg, load_rules(cfg), utils.load_json(cfg, cfg["metadata"]["canonical_schema"]))


def current_rejections(spark, cfg: dict):
    """Rechazos VIGENTES: de la versión del archivo que está hoy en bronze y de las reglas actuales.

    La tabla es append-only (nada se borra): si cambia una regla o llega otra versión del
    archivo, los rechazos anteriores quedan como historial, pero no cuentan en la conciliación.
    """
    from src import utils
    keys = ["service_type", "year", "month", "file_sha256"]
    files = spark.table(utils.tbl(cfg, "bronze", "trips_bronze")).select(*keys).distinct()
    return (spark.table(utils.tbl(cfg, "quarantine", "quality_rejected_records"))
                 .where(F.col("rules_fingerprint") == current_fingerprint(cfg))
                 .join(F.broadcast(files), keys, "left_semi"))


def conciliation(spark, cfg: dict, tbl, service: str, year: int, month: int) -> dict:
    """bronze = válidos (silver) + registros distintos rechazados, leído DESDE LAS TABLAS (control independiente)."""
    p = {"s": service, "y": int(year), "m": int(month)}
    where = "service_type = :s AND year = :y AND month = :m"
    bronze = spark.sql(f"SELECT count(*) c FROM {tbl(cfg,'bronze','trips_bronze')} WHERE {where}", args=p).collect()[0]["c"]
    silver = spark.sql(f"SELECT count(*) c FROM {tbl(cfg,'silver','trips_silver')} WHERE {where}", args=p).collect()[0]["c"]
    rej = (current_rejections(spark, cfg)
           .where((F.col("service_type") == service) & (F.col("year") == int(year)) & (F.col("month") == int(month)))
           .select("trip_id", "record_occurrence").distinct().count())
    # Conciliación de MONTOS (no solo de filas): total_amount de bronze = válidos + rechazados.
    # Los rechazados se toman de la evaluación (trips_evaluated) de la versión vigente del archivo.
    amt = lambda t, extra="": spark.sql(  # noqa: E731
        f"SELECT coalesce(sum(total_amount), 0) a FROM {t} WHERE {where} {extra}", args=p).collect()[0]["a"]
    b_amt = amt(tbl(cfg, 'bronze', 'trips_bronze'))
    s_amt = amt(tbl(cfg, 'silver', 'trips_silver'))
    r_amt = amt(tbl(cfg, 'silver', 'trips_evaluated'), "AND quality_status = 'REJECTED'")
    tol = float(cfg["gold"]["money_tolerance"])
    amount_ok = abs(float(b_amt) - float(s_amt) - float(r_amt)) <= tol
    return {"service_type": service, "year": year, "month": month, "bronze": bronze, "silver_valid": silver,
            "rejected_distinct": rej, "bronze_amount": float(b_amt), "silver_amount": float(s_amt),
            "rejected_amount": float(r_amt), "rows_ok": bronze == silver + rej, "amount_ok": amount_ok,
            "ok": bronze == silver + rej and amount_ok}


# ---------------------------------------------------------------------------
# Orquestación de las Fases 4 y 5 por partición (= por archivo)
# ---------------------------------------------------------------------------
def rules_fingerprint(cfg: dict, rules: dict, canonical: dict) -> str:
    """Huella de TODO lo que define el resultado de silver: si no cambia, recalcular da lo mismo."""
    import hashlib
    payload = json.dumps({"rules": rules, "quality": cfg["quality"], "canonical": canonical,
                          "homologation": cfg["homologation"]}, sort_keys=True, default=str)
    return hashlib.sha256(payload.encode()).hexdigest()


def run_quality(spark, cfg: dict, process_id: str, canonical: dict, rules: dict, logger, force: bool = False) -> list[dict]:
    from src import load, utils
    from src.transformations import transform

    fp = rules_fingerprint(cfg, rules, canonical)
    t_b, t_e, t_s = (utils.tbl(cfg, "bronze", "trips_bronze"), utils.tbl(cfg, "silver", "trips_evaluated"),
                     utils.tbl(cfg, "silver", "trips_silver"))
    enabled = utils.services_enabled(cfg)
    parts = (spark.table(t_b).where(F.col("service_type").isin(enabled))
                  .select("service_type", "year", "month", "file_sha256").distinct()
                  .orderBy("service_type", "year", "month").collect())
    # Última partición procesada con éxito: se omite solo si su archivo Y su huella de reglas son los actuales
    last = {}
    if not force:
        for r in spark.sql(
            f"""SELECT get_json_object(details, '$.service_type') s, CAST(get_json_object(details, '$.year') AS INT) y,
                       CAST(get_json_object(details, '$.month') AS INT) m,
                       max_by(get_json_object(details, '$.file_sha256'), logged_at) sha,
                       max_by(get_json_object(details, '$.fingerprint'), logged_at) fp
                FROM {utils.tbl(cfg, 'audit', 'etl_run_log')}
                WHERE event = 'SILVER_PARTITION' AND status = 'OK' GROUP BY 1, 2, 3""").collect():
            last[(r["s"], r["y"], r["m"])] = (r["sha"], r["fp"])
    out = []
    for p in parts:
        svc, y, m, sha = p["service_type"], p["year"], p["month"], p["file_sha256"]
        tag = f"{svc} {y}-{m:02d}"
        if last.get((svc, y, m)) == (sha, fp):
            conc = conciliation(spark, cfg, utils.tbl, svc, y, m)
            out.append({**conc, "status": "OMITIDO_SIN_CAMBIOS", "motivo": "SIN_CAMBIOS"})
            logger.info(f"{tag}: sin cambios de archivo ni de reglas -> OMITIDO_SIN_CAMBIOS")
            continue
        prev_sha, prev_fp = last.get((svc, y, m), (None, None))
        motivo = "NUEVA" if prev_sha is None else ("CORREGIDA" if prev_sha != sha else
                 ("REGLAS_CAMBIADAS" if prev_fp != fp else "FORZADO"))
        bronze = spark.table(t_b).where((F.col("service_type") == svc) & (F.col("year") == y) & (F.col("month") == m))
        ev = evaluate(transform(bronze, cfg, canonical, rules), cfg, rules)
        load.overwrite_partition(spark, ev, t_e, svc, y, m)                 # 1 lectura de bronze -> staging Delta
        e = spark.table(t_e).where((F.col("service_type") == svc) & (F.col("year") == y) & (F.col("month") == m))
        load.overwrite_partition(spark, e.where(F.col("quality_status") == "VALID"), t_s, svc, y, m)
        load.append_new_rejections(spark, cfg, rejected_records(e, spark, rules, process_id, fp))
        load.upsert_metrics(spark, cfg, quality_metrics(e, process_id))
        conc = conciliation(spark, cfg, utils.tbl, svc, y, m)
        status = "OK" if conc["ok"] else "CONCILIACION_FALLIDA"
        utils.log_event(spark, cfg, process_id, "SILVER", "SILVER_PARTITION", status, conc["silver_valid"],
                        {**conc, "file_sha256": sha, "fingerprint": fp, "motivo": motivo})
        logger.info(f"{tag}: bronze={conc['bronze']} válidos={conc['silver_valid']} rechazados={conc['rejected_distinct']} -> {status}")
        out.append({**conc, "status": status, "motivo": motivo})
        if not conc["ok"] and cfg["quality"]["conciliation_must_match"]:
            raise RuntimeError(f"Conciliación fallida en {tag}: {conc}. Se detiene antes de cargar gold.")
    return out
