"""
schema_recovery.py — Fase 2/3: comparación de esquemas, homologación y reconstrucción canónica.

Estrategia de reconstrucción (dos pasos, ambos con try_cast porque serverless corre en ANSI):
  A. Cada columna ESPERADA del servicio se busca en el archivo sin distinguir mayúsculas
     (Airport_fee == airport_fee) o por alias documentado. Si falta, se crea con NULL
     tipado ("nulo controlado"). Se convierte a su familia de tipo esperada.
  B. Cada columna CANÓNICA se calcula con la expresión de la matriz de homologación
     (metadata/canonical_schema_trips.json) y se convierte al tipo canónico.
  En ambos pasos: origen no nulo + destino nulo = error de conversión, que se guarda en
  `cast_error_columns` y luego rechaza el REGISTRO (regla R02), no el archivo.
"""
from __future__ import annotations

import hashlib
import json
import re

from pyspark.sql import functions as F
from pyspark.sql import types as T

FAMILY_TO_SQL = {"integer": "bigint", "double": "double", "timestamp": "timestamp", "string": "string"}


def type_family(dt: T.DataType) -> str:
    if isinstance(dt, (T.ByteType, T.ShortType, T.IntegerType, T.LongType)):
        return "integer"
    if isinstance(dt, (T.FloatType, T.DoubleType, T.DecimalType)):
        return "double"
    if isinstance(dt, T.TimestampType) or type(dt).__name__ == "TimestampNTZType":
        return "timestamp"
    if isinstance(dt, T.StringType):
        return "string"
    if isinstance(dt, T.NullType):
        return "null"
    return dt.simpleString()


def schema_hash(schema: T.StructType) -> str:
    """SHA-256 de (nombre, tipo) en el orden del archivo: dos archivos con el mismo hash tienen exactamente el mismo esquema."""
    sig = json.dumps([(f.name, f.dataType.simpleString()) for f in schema.fields])
    return hashlib.sha256(sig.encode()).hexdigest()


def _resolve(actual_names: list[str], expected_name: str, aliases: list[str]) -> str | None:
    lower = {n.lower(): n for n in actual_names}
    for cand in [expected_name, *aliases]:
        if cand in actual_names:
            return cand
        if cand.lower() in lower:
            return lower[cand.lower()]
    return None


def compare_schema(actual: T.StructType, expected: dict) -> dict:
    """Diferencias entre el esquema real y el esperado del servicio."""
    names = actual.fieldNames()
    by_name = {f.name: f for f in actual.fields}
    aliases = expected.get("aliases", {})
    used, missing, missing_required, renamed, type_mismatch, all_null = set(), [], [], [], [], []
    for col in expected["columns"]:
        found = _resolve(names, col["name"], aliases.get(col["name"], []))
        if found is None:
            missing.append(col["name"])
            if col["required"]:
                missing_required.append(col["name"])
            continue
        used.add(found)
        if found != col["name"]:
            renamed.append({"expected": col["name"], "actual": found})
        fam = type_family(by_name[found].dataType)
        if fam == "null":
            all_null.append(found)          # columna sin tipo (todo nulo): se tipa como la esperada
        elif fam != col["type"]:
            type_mismatch.append({"column": found, "actual": by_name[found].dataType.simpleString(),
                                  "expected": col["type"]})
    extra = [n for n in names if n not in used]
    return {"missing": missing, "missing_required": missing_required, "extra": extra, "renamed": renamed,
            "type_mismatch": type_mismatch, "all_null_columns": all_null}


def classify_schema_diff(diff: dict) -> list[str]:
    cats = []
    if diff.get("missing"):
        cats.append("RECUPERABLE_MISSING_COLUMNS")
    if diff.get("type_mismatch") or diff.get("all_null_columns"):
        cats.append("RECUPERABLE_TYPE_CASTING")
    if diff.get("extra") or diff.get("renamed"):
        cats.append("RECUPERABLE_SCHEMA_MISMATCH")
    return cats


def fhvhv_total_expr(cfg: dict, canonical: dict) -> str:
    return canonical["fhvhv_total_amount"][cfg["homologation"]["fhvhv_total_amount"]]


def mapping_expr(col: dict, service: str, cfg: dict, canonical: dict) -> str | None:
    m = col["mapping"].get(service)
    if m == "__FHVHV_TOTAL__":
        return fhvhv_total_expr(cfg, canonical)
    return m


def homologation_matrix(cfg: dict, canonical: dict) -> list[dict]:
    """Filas para mostrar/guardar la matriz concepto canónico x servicio."""
    rows = []
    for c in canonical["columns"]:
        if c["kind"] not in ("business", "service_extra"):
            continue
        rows.append({"canonical_column": c["name"], "canonical_type": c["type"],
                     "yellow": mapping_expr(c, "yellow", cfg, canonical) or "NULL (no existe)",
                     "green": mapping_expr(c, "green", cfg, canonical) or "NULL (no existe)",
                     "fhvhv": mapping_expr(c, "fhvhv", cfg, canonical) or "NULL (no existe)",
                     "justification": c["description"]})
    return rows


def reconstruct(df, service: str, cfg: dict, canonical: dict, expected: dict, meta: dict):
    """DataFrame del archivo -> DataFrame con el esquema canónico (bronze reconstruido).

    meta: service_type, year, month, source_file, file_sha256, process_id
    """
    names = df.columns
    aliases = expected.get("aliases", {})
    exp_names = [c["name"] for c in expected["columns"]]

    # ---- Paso A: columnas esperadas, tipadas, con nulos controlados y bandera de error
    sel = []
    for c in expected["columns"]:
        sql_t = FAMILY_TO_SQL[c["type"]]
        found = _resolve(names, c["name"], aliases.get(c["name"], []))
        if found is None:
            sel.append(F.lit(None).cast(sql_t).alias(c["name"]))
            sel.append(F.lit(False).alias(f"__err__{c['name']}"))
        else:
            src = F.col(f"`{found}`")
            typed = F.expr(f"try_cast(`{found}` AS {sql_t})")
            sel.append(typed.alias(c["name"]))
            sel.append((src.isNotNull() & typed.isNull()).alias(f"__err__{c['name']}"))
    a = df.select(*sel)

    # ---- Paso B: columnas canónicas según la matriz de homologación
    word = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
    out, err_flags = [], []
    for c in canonical["columns"]:
        if c["kind"] not in ("business", "service_extra"):
            continue
        expr = mapping_expr(c, service, cfg, canonical)
        if not expr:
            out.append(F.lit(None).cast(c["type"]).alias(c["name"]))      # no existe en este servicio
            continue
        val = F.expr(f"try_cast(({expr}) AS {c['type']})")
        raw = F.expr(f"({expr})")
        out.append(val.alias(c["name"]))
        feeding = [w for w in set(word.findall(expr)) if w in exp_names]
        cond = raw.isNotNull() & val.isNull()
        for w in feeding:
            cond = cond | F.col(f"__err__{w}")
        err_flags.append(F.when(cond, F.lit(c["name"])))

    errors = F.array_compact(F.array(*err_flags)) if err_flags else F.array().cast("array<string>")
    return a.select(
        F.lit(meta["service_type"]).alias("service_type"),
        *out,
        F.lit(int(meta["year"])).alias("year"),
        F.lit(int(meta["month"])).alias("month"),
        F.lit(meta["source_file"]).alias("source_file"),
        F.lit(meta["file_sha256"]).alias("file_sha256"),
        F.current_timestamp().alias("ingestion_timestamp"),
        F.lit(meta["process_id"]).alias("process_id"),
        errors.alias("cast_error_columns"),
    )


# ---------------------------------------------------------------------------
# Orquestación de la Fase 2/3: diagnóstico por archivo + carga a bronze
# ---------------------------------------------------------------------------
DIAG_SCHEMA = ("process_id string, service_type string, file_name string, file_path string, partition_year int, "
               "partition_month int, expected_columns int, actual_columns int, missing_columns string, "
               "missing_required string, extra_columns string, renamed_columns string, type_mismatches string, "
               "all_null_columns string, recovery_category string")


def diagnosis_row(inv_row, expected: dict, process_id: str) -> dict:
    issues = json.loads(inv_row["schema_issues"]) if inv_row["schema_issues"] else {}
    return {
        "process_id": process_id, "service_type": inv_row["service_type"], "file_name": inv_row["file_name"],
        "file_path": inv_row["file_path"], "partition_year": inv_row["partition_year"],
        "partition_month": inv_row["partition_month"], "expected_columns": len(expected["columns"]),
        "actual_columns": inv_row["column_count"],
        **{k: json.dumps(issues.get(src, []), ensure_ascii=False) for k, src in [
            ("missing_columns", "missing"), ("missing_required", "missing_required"), ("extra_columns", "extra"),
            ("renamed_columns", "renamed"), ("type_mismatches", "type_mismatch"), ("all_null_columns", "all_null_columns")]},
        "recovery_category": inv_row["recovery_category"],
    }


def build_bronze(spark, cfg: dict, process_id: str, canonical: dict, expected_by_service: dict, logger) -> list[dict]:
    """Lee cada archivo TLC recuperable POR SEPARADO, lo reconstruye y reemplaza su partición en bronze.

    * Salta el archivo si la misma huella SHA-256 ya está en bronze (OMITIDO_YA_INGERIDO).
    * Si la lectura completa falla (página dañada que el inventario no vio), el archivo va a
      cuarentena con failure_stage = BRONZE y el resto del pipeline sigue.
    * Delta es atómico: una escritura que falla no deja datos a medias en la partición.
    """
    from src import load, utils
    from src import watermark as wmk
    from src.extract import RECOMMENDED_ACTION, _error_family, write_quarantine_files

    inv_t = utils.tbl(cfg, "audit", "audit_file_inventory")
    inv = spark.sql(f"""SELECT * FROM {inv_t} WHERE process_id = :pid AND source_system = :src
                        ORDER BY service_type, partition_year, partition_month""",
                    args={"pid": process_id, "src": cfg["sources"]["tlc"]["source_system"]}).collect()
    if not inv:
        raise RuntimeError("El inventario de este process_id no tiene archivos TLC. Ejecute 01_extraccion.")
    bronze_t = utils.tbl(cfg, "bronze", "trips_bronze")
    results, diag, quarantine = [], [], []
    for r in inv:
        svc, y, m = r["service_type"], r["partition_year"], r["partition_month"]
        expected = expected_by_service[svc]
        diag.append(diagnosis_row(r, expected, process_id))
        base = {"service_type": svc, "year": y, "month": m, "file_name": r["file_name"], "category": r["recovery_category"],
                "decision": r["incremental_decision"]}
        if r["recovery_category"].startswith("NOT_RECOVERABLE") or r["recovery_category"] == "PARTIALLY_RECOVERABLE":
            results.append({**base, "status": "EN_CUARENTENA", "rows": 0})
            continue
        if r["partition_check"] != "OK":
            quarantine.append({"process_id": process_id, "source_system": r["source_system"], "service_type": svc,
                               "file_name": r["file_name"], "original_file_path": r["file_path"],
                               "file_sha256": r["file_sha256"], "recovery_category": r["recovery_category"],
                               "rejection_reason": "La ruta year=/month= no coincide con el nombre del archivo",
                               "failure_stage": "PARTITION_CHECK",
                               "recommended_action": "Mover el archivo a la carpeta de su periodo y volver a ejecutar"})
            results.append({**base, "status": "EN_CUARENTENA", "rows": 0})
            continue
        decision = r["incremental_decision"] or "NUEVA"
        base["decision"] = decision
        if decision == "SIN_CAMBIOS":
            # el manifiesto dice que este archivo (misma huella) ya está cargado: ni se consulta bronze
            results.append({**base, "status": "OMITIDO_SIN_CAMBIOS", "rows": 0})
            utils.log_event(spark, cfg, process_id, "BRONZE", "BRONZE_FILE", "OMITIDO_SIN_CAMBIOS", 0,
                            {"file": r["file_name"], "sha256": r["file_sha256"], "decision": decision})
            continue
        if load.bronze_already_loaded(spark, cfg, svc, y, m, r["file_sha256"]):
            wmk.update_manifest(spark, cfg, process_id, [{"service_type": svc, "year": y, "month": m,
                                "file_path": r["file_path"], "file_sha256": r["file_sha256"], "decision": decision}])
            results.append({**base, "status": "OMITIDO_YA_INGERIDO", "rows": 0})
            utils.log_event(spark, cfg, process_id, "BRONZE", "BRONZE_FILE", "OMITIDO_YA_INGERIDO", 0,
                            {"file": r["file_name"], "sha256": r["file_sha256"]})
            logger.info(f"{r['file_name']}: OMITIDO_YA_INGERIDO (misma huella SHA-256)")
            continue
        try:
            src_df = spark.read.parquet(r["file_path"])
            b = reconstruct(src_df, svc, cfg, canonical, expected,
                            {"service_type": svc, "year": y, "month": m, "source_file": r["file_path"],
                             "file_sha256": r["file_sha256"], "process_id": process_id})
            load.overwrite_partition(spark, b, bronze_t, svc, y, m)
            n = spark.sql(f"SELECT count(*) c FROM {bronze_t} WHERE service_type = :s AND year = :y AND month = :m",
                          args={"s": svc, "y": y, "m": m}).collect()[0]["c"]
            wmk.update_manifest(spark, cfg, process_id, [{"service_type": svc, "year": y, "month": m,
                                "file_path": r["file_path"], "file_sha256": r["file_sha256"], "decision": decision}])
            results.append({**base, "status": "CARGADO", "rows": n})
            utils.log_event(spark, cfg, process_id, "BRONZE", "BRONZE_FILE", "CARGADO", n,
                            {"file": r["file_name"], "sha256": r["file_sha256"], "category": r["recovery_category"],
                             "decision": decision})
            logger.info(f"{r['file_name']}: CARGADO {n} filas ({r['recovery_category']})")
        except Exception as exc:  # noqa: BLE001
            msg = utils.short_error(exc, cfg["inventory"]["max_error_chars"])
            cat = ("NOT_RECOVERABLE_UNSUPPORTED_FORMAT" if _error_family(msg) == "UNSUPPORTED"
                   else "NOT_RECOVERABLE_CORRUPT_METADATA")
            quarantine.append({"process_id": process_id, "source_system": r["source_system"], "service_type": svc,
                               "file_name": r["file_name"], "original_file_path": r["file_path"],
                               "file_sha256": r["file_sha256"], "recovery_category": cat,
                               "rejection_reason": "Falló la lectura completa al cargar bronze",
                               "captured_exception": msg, "failure_stage": "BRONZE",
                               "recommended_action": RECOMMENDED_ACTION[cat]})
            results.append({**base, "status": "FALLIDO", "rows": 0, "error": msg[:200]})
            utils.log_event(spark, cfg, process_id, "BRONZE", "BRONZE_FILE", "FALLIDO", 0,
                            {"file": r["file_name"], "error": msg[:500]})
            logger.error(f"{r['file_name']}: FALLIDO -> cuarentena. {msg[:200]}")

    if diag:
        d_t = utils.tbl(cfg, "audit", "schema_diagnosis")
        cols = [f.name for f in spark.table(d_t).schema.fields if f.name != "diagnosed_at"]
        ddf = spark.createDataFrame([tuple(d.get(c) for c in cols) for d in diag], DIAG_SCHEMA)
        ddf = ddf.withColumn("diagnosed_at", F.current_timestamp())
        utils.align_to_table(spark, ddf, d_t).write.mode("append").saveAsTable(d_t)
    if quarantine:
        write_quarantine_files(spark, cfg, quarantine)
    return results
