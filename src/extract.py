"""
extract.py — Fase 1: descarga a raw, inventario técnico y clasificación de archivos.

Principios:
  * raw es de solo lectura para Spark: los archivos se descargan una vez (idempotente por
    existencia + SHA-256) y nunca se reescriben. A cuarentena se COPIA, no se mueve.
  * Cada archivo se lee POR SEPARADO y en tres etapas (esquema -> conteo -> escaneo), para
    que un archivo dañado falle solo y quede registrado sin detener el pipeline.
"""
from __future__ import annotations

import json
import os
import re
import shutil
import time
import urllib.request
from typing import Any

from pyspark.sql import functions as F
from pyspark.sql import types as T

from src import utils
from src.schema_recovery import compare_schema, classify_schema_diff, schema_hash

TLC_PATH_RE = re.compile(r"/(yellow|green|fhvhv)/year=(\d{4})/month=(\d{2})/([^/]+\.parquet)$")
TLC_NAME_RE = re.compile(r"^(yellow|green|fhvhv)_tripdata_(\d{4})-(\d{2})\.parquet$")

# Patrones de la causa raíz -> familia de error (verificados con los archivos de bad_data)
UNSUPPORTED_RE = re.compile(r"Illegal Parquet type|UnsupportedOperationException|not supported|"
                            r"PARQUET_TYPE_ILLEGAL|PARQUET_TYPE_NOT_SUPPORTED|Unsupported", re.I)
CORRUPT_META_RE = re.compile(r"TProtocolException|can not read class org\.apache\.parquet\.format|"
                             r"is not a Parquet file|footer|magic number|Required field", re.I)

CATEGORY_PRIORITY = [  # menor índice = más grave (motivo principal)
    "NOT_RECOVERABLE_CORRUPT_METADATA",
    "NOT_RECOVERABLE_UNSUPPORTED_FORMAT",
    "NOT_RECOVERABLE_EMPTY_FILE",
    "PARTIALLY_RECOVERABLE",
    "RECUPERABLE_MISSING_COLUMNS",
    "RECUPERABLE_TYPE_CASTING",
    "RECUPERABLE_SCHEMA_MISMATCH",
    "OK",
]
RECOMMENDED_ACTION = {
    "NOT_RECOVERABLE_CORRUPT_METADATA": "Pedir al productor que regenere el archivo; validar footer/encabezados con parquet-tools antes de publicarlo",
    "NOT_RECOVERABLE_UNSUPPORTED_FORMAT": "Convertir el tipo no soportado en origen (p. ej. TIME -> INT/STRING) o usar un lector que lo soporte",
    "NOT_RECOVERABLE_EMPTY_FILE": "Confirmar con el productor si el periodo realmente no tiene datos; reintentar la descarga",
    "PARTIALLY_RECOVERABLE": "Usar solo las columnas legibles guardadas en quarantine/files/recovered; solicitar reenvío del archivo completo",
    "RECUPERABLE_MISSING_COLUMNS": "Se cargan con nulos controlados en las columnas ausentes; documentar el impacto en métricas",
    "RECUPERABLE_TYPE_CASTING": "Se convierten con try_cast; los valores que no convierten se rechazan por registro (R02)",
    "RECUPERABLE_SCHEMA_MISMATCH": "Se homologan nombres y se descartan columnas no documentadas (quedan listadas en el inventario)",
    "OK": "Ninguna",
}
# Archivo de bad_data que Spark lee completo pero que no pertenece al dominio de viajes: su categoría
# técnica es RECUPERABLE_SCHEMA_MISMATCH (se puede leer), pero no se homologa ni se carga a bronze.
ACTION_BAD_PARQUET_READABLE = ("No se carga: el archivo es legible pero no tiene columnas del esquema de viajes. "
                               "Se conserva en cuarentena como evidencia del caso de prueba de Apache Parquet Testing")


# ---------------------------------------------------------------------------
# Plan de archivos y descarga
# ---------------------------------------------------------------------------
def planned_tlc_files(cfg: dict) -> list[dict]:
    tlc = cfg["sources"]["tlc"]
    enabled = set(utils.services_enabled(cfg))
    out = []
    seen = set()
    for f in tlc["files"]:
        if f["service"] not in enabled:
            continue
        # "month: 1" = un mes · "months: [1, 2, 3]" = lista · "months: all" = los 12 meses
        months = f.get("months", [f.get("month")])
        if months == "all":
            months = list(range(1, 13))
        for mo in months:
            key = (f["service"], int(f["year"]), int(mo))
            if key in seen:
                continue
            seen.add(key)
            name = tlc["file_pattern"].format(service=f["service"], year=int(f["year"]), month=int(mo))
            rel = f"{f['service']}/year={int(f['year']):04d}/month={int(mo):02d}/{name}"
            out.append({"service_type": f["service"], "year": int(f["year"]), "month": int(mo), "file_name": name,
                        "url": f"{tlc['base_url']}/{name}", "target_path": utils.volume_path(cfg, "raw_files", rel)})
    return out


def _is_parquet(path: str) -> bool:
    size = os.path.getsize(path)
    if size < 12:
        return False
    with open(path, "rb") as fh:
        head = fh.read(4)
        fh.seek(-4, os.SEEK_END)
        tail = fh.read(4)
    return head == b"PAR1" and tail == b"PAR1"


def download_file(url: str, target: str, cfg: dict, check_magic: bool) -> dict:
    """Descarga atómica: se escribe en <target>.partial y solo al final se renombra.

    Así un corte de red nunca deja en raw un archivo a medias con el nombre definitivo.
    """
    d = cfg["download"]
    if os.path.exists(target):
        return {"status": "SKIPPED_EXISTS", "attempts": 0, "error_message": None}
    os.makedirs(os.path.dirname(target), exist_ok=True)
    tmp = target + ".partial"
    last_err = None
    for attempt in range(1, int(d["retries"]) + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "etl-spark-parquet-advanced/1.0"})
            with urllib.request.urlopen(req, timeout=int(d["timeout_seconds"])) as resp, open(tmp, "wb") as out:
                shutil.copyfileobj(resp, out, int(d["chunk_mb"]) * 1024 * 1024)
            if check_magic and not _is_parquet(tmp):
                raise IOError("El archivo descargado no tiene la firma PAR1 (¿página de error en lugar del Parquet?)")
            shutil.move(tmp, target)   # rename; si el sistema de archivos no lo soporta, copia + borra
            return {"status": "DOWNLOADED", "attempts": attempt, "error_message": None}
        except Exception as exc:  # noqa: BLE001
            last_err = utils.short_error(exc, 500)
            if os.path.exists(tmp):
                os.remove(tmp)
            time.sleep(int(d["backoff_seconds"]) * attempt)
    return {"status": "FAILED", "attempts": int(d["retries"]), "error_message": last_err}


def list_parquet_testing(cfg: dict) -> list[dict]:
    """Lista bad_data en el commit fijado (API de GitHub). Si la API falla, usa la lista de respaldo."""
    pt = cfg["sources"]["parquet_testing"]
    base_raw = f"https://raw.githubusercontent.com/{pt['repo']}/{pt['ref']}"

    def _walk(folder: str) -> list[dict]:
        api = f"https://api.github.com/repos/{pt['repo']}/contents/{folder}?ref={pt['ref']}"
        with urllib.request.urlopen(urllib.request.Request(api, headers={"User-Agent": "etl"}), timeout=60) as r:
            items = json.loads(r.read().decode())
        out = []
        for it in items:
            if it["type"] == "file" and it["name"].endswith(".parquet"):
                out.append({"rel": it["path"][len(pt["folder"]) + 1:], "url": f"{base_raw}/{it['path']}"})
            elif it["type"] == "dir" and pt.get("include_subfolders"):
                out.extend(_walk(it["path"]))
        return out

    try:
        return _walk(pt["folder"])
    except Exception as exc:  # noqa: BLE001
        print(f"[parquet-testing] API no disponible ({utils.short_error(exc, 150)}); se usa la lista de respaldo")
        return [{"rel": n, "url": f"{base_raw}/{pt['folder']}/{n}"} for n in pt["fallback_files"]]


def download_all(spark, cfg: dict, process_id: str, logger) -> list[dict]:
    rows = []
    tlc = cfg["sources"]["tlc"]
    for f in planned_tlc_files(cfg):
        res = download_file(f["url"], f["target_path"], cfg, cfg["download"]["verify_parquet_magic"])
        rows.append({**f, **res, "source_system": tlc["source_system"]})
        logger.info(f"TLC {f['file_name']}: {res['status']} {res['error_message'] or ''}")
    zl = tlc.get("zone_lookup")
    if zl:
        target = utils.volume_path(cfg, "raw_files", zl["raw_path"])
        res = download_file(zl["url"], target, cfg, check_magic=False)
        rows.append({"service_type": "reference", "year": None, "month": None, "file_name": os.path.basename(target),
                     "url": zl["url"], "target_path": target, **res, "source_system": tlc["source_system"]})
        logger.info(f"Catálogo de zonas: {res['status']}")
    pt = cfg["sources"]["parquet_testing"]
    for it in list_parquet_testing(cfg):
        target = utils.volume_path(cfg, "raw_files", pt["raw_subdir"], it["rel"])
        res = download_file(it["url"], target, cfg, check_magic=False)  # dañados a propósito: no se exige PAR1
        rows.append({"service_type": None, "year": None, "month": None, "file_name": os.path.basename(target),
                     "url": it["url"], "target_path": target, **res, "source_system": pt["source_system"]})
        logger.info(f"bad_data {it['rel']}: {res['status']}")
    # hash y tamaño de lo que quedó en disco (también si ya existía o se subió a mano)
    for r in rows:
        if os.path.exists(r["target_path"]):
            r["sha256"] = utils.sha256_file(r["target_path"])
            r["size_bytes"] = os.path.getsize(r["target_path"])
        else:
            r["sha256"], r["size_bytes"] = None, None
    write_download_log(spark, cfg, process_id, rows)
    return rows


DOWNLOAD_LOG_SCHEMA = T.StructType([
    T.StructField("process_id", T.StringType()), T.StructField("source_system", T.StringType()),
    T.StructField("service_type", T.StringType()), T.StructField("file_name", T.StringType()),
    T.StructField("url", T.StringType()), T.StructField("target_path", T.StringType()),
    T.StructField("status", T.StringType()), T.StructField("attempts", T.IntegerType()),
    T.StructField("sha256", T.StringType()), T.StructField("size_bytes", T.LongType()),
    T.StructField("error_message", T.StringType()),
])


def write_download_log(spark, cfg: dict, process_id: str, rows: list[dict]) -> None:
    data = [(process_id, r["source_system"], r["service_type"], r["file_name"], r["url"], r["target_path"],
             r["status"], int(r["attempts"]), r["sha256"], r["size_bytes"], r["error_message"]) for r in rows]
    df = spark.createDataFrame(data, DOWNLOAD_LOG_SCHEMA).withColumn("logged_at", F.current_timestamp())
    t = utils.tbl(cfg, "audit", "source_download_log")
    utils.align_to_table(spark, df, t).write.mode("append").saveAsTable(t)


# ---------------------------------------------------------------------------
# Descubrimiento de lo que hay en raw (incluye archivos subidos a mano)
# ---------------------------------------------------------------------------
def discover_raw_files(cfg: dict) -> list[dict]:
    root = utils.volume_path(cfg, "raw_files")
    pt = cfg["sources"]["parquet_testing"]
    bad_root = os.path.join(root, pt["raw_subdir"])
    out = []
    for dirpath, _, files in os.walk(root):
        for name in sorted(files):
            if not name.endswith(".parquet"):
                continue
            path = os.path.join(dirpath, name)
            item = {"file_name": name, "file_path": path, "file_size_bytes": os.path.getsize(path),
                    "service_type": None, "partition_year": None, "partition_month": None,
                    "partition_check": None}
            m = TLC_PATH_RE.search(path)
            if path.startswith(bad_root):
                item["source_system"] = pt["source_system"]
                item["service_type"] = "bad_parquet"
            elif m:
                svc, y, mo, fname = m.group(1), int(m.group(2)), int(m.group(3)), m.group(4)
                item.update(source_system=cfg["sources"]["tlc"]["source_system"], service_type=svc,
                            partition_year=y, partition_month=mo)
                nm = TLC_NAME_RE.match(fname)
                # integridad de partición: la ruta year=/month= debe coincidir con el nombre del archivo
                item["partition_check"] = ("OK" if nm and (nm.group(1), int(nm.group(2)), int(nm.group(3))) == (svc, y, mo)
                                           else "MISMATCH_PATH_VS_FILENAME")
            else:
                item["source_system"] = "UNKNOWN"
                item["service_type"] = "unknown"
            out.append(item)
    enabled = set(utils.services_enabled(cfg)) | {"bad_parquet", "unknown"}
    return [i for i in out if i["service_type"] in enabled]


# ---------------------------------------------------------------------------
# Inspección individual en tres etapas
# ---------------------------------------------------------------------------
def _error_family(msg: str) -> str:
    if UNSUPPORTED_RE.search(msg):
        return "UNSUPPORTED"
    if CORRUPT_META_RE.search(msg):
        return "CORRUPT_METADATA"
    return "CORRUPT_DATA"


def _full_scan(df) -> None:
    """Fuerza la lectura y decodificación de TODAS las columnas.

    max(xxhash64(...)) obliga a decodificar cada valor (count() no lo hace) y, a
    diferencia de sum(), no desborda en modo ANSI.
    """
    df.select(F.max(F.xxhash64(*[F.col(f"`{c}`") for c in df.columns]))).collect()


def inspect_file(spark, path: str, full_scan: bool, probe_columns: bool, max_err: int = 2000) -> dict:
    res: dict[str, Any] = {"read_status": None, "failure_stage": None, "record_count": None, "column_count": None,
                           "schema_json": None, "schema_hash": None, "error_message": None, "error_family": None,
                           "readable_columns": None, "unreadable_columns": None, "_schema": None}
    if os.path.getsize(path) == 0:
        res.update(read_status="EMPTY", failure_stage="SIZE_CHECK", error_message="Archivo de 0 bytes")
        return res
    stage = "READ_SCHEMA"
    try:
        df = spark.read.parquet(path)                    # lee el footer: esquema
        res["_schema"] = df.schema
        res["schema_json"] = df.schema.json()
        res["schema_hash"] = schema_hash(df.schema)
        res["column_count"] = len(df.columns)
        stage = "COUNT"
        res["record_count"] = df.count()                 # usa metadatos de row groups
        if res["record_count"] == 0:
            res.update(read_status="EMPTY", failure_stage="COUNT", error_message="0 registros")
            return res
        if full_scan:
            stage = "FULL_SCAN"
            _full_scan(df)                               # decodifica páginas: detecta daños que count() no ve
        res["read_status"] = "OK"
        return res
    except Exception as exc:  # noqa: BLE001
        msg = utils.short_error(exc, max_err)
        res.update(read_status=f"FAILED_{stage}", failure_stage=stage, error_message=msg,
                   error_family=_error_family(msg))
    # Recuperación parcial: ¿qué columnas sí se pueden leer?
    if stage == "FULL_SCAN" and probe_columns and res["_schema"] is not None:
        ok, bad = [], []
        for c in res["_schema"].fieldNames():
            try:
                _full_scan(spark.read.parquet(path).select(f"`{c}`"))
                ok.append(c)
            except Exception:  # noqa: BLE001
                bad.append(c)
        res["readable_columns"], res["unreadable_columns"] = ok, bad
    return res


def classify(item: dict, insp: dict, expected: dict | None) -> tuple[str, list[str], dict]:
    """Devuelve (categoría principal, todas las categorías, detalle del diff de esquema)."""
    cats: list[str] = []
    diff: dict = {}
    rs = insp["read_status"]
    if rs == "EMPTY":
        cats.append("NOT_RECOVERABLE_EMPTY_FILE")
    elif rs and rs.startswith("FAILED"):
        if insp.get("readable_columns"):
            cats.append("PARTIALLY_RECOVERABLE")
        elif insp["error_family"] == "UNSUPPORTED":
            cats.append("NOT_RECOVERABLE_UNSUPPORTED_FORMAT")
        else:
            # footer, conteo o encabezados de página ilegibles: metadatos del archivo dañados
            cats.append("NOT_RECOVERABLE_CORRUPT_METADATA")
    elif rs == "OK":
        if expected is not None:
            diff = compare_schema(insp["_schema"], expected)
            cats.extend(classify_schema_diff(diff))
        elif item["service_type"] == "bad_parquet":
            # Spark lo lee completo, pero no es un archivo de viajes: legible y sin columnas canónicas.
            cats.append("RECUPERABLE_SCHEMA_MISMATCH")
            diff = {"note": "Legible por Spark pero sin columnas del esquema de viajes; no se carga a bronze"}
        if not cats:
            cats.append("OK")
    cats = sorted(set(cats), key=CATEGORY_PRIORITY.index)
    return cats[0], cats, diff


# ---------------------------------------------------------------------------
# Inventario + cuarentena de archivos
# ---------------------------------------------------------------------------
INVENTORY_SCHEMA = T.StructType([
    T.StructField("process_id", T.StringType()), T.StructField("source_system", T.StringType()),
    T.StructField("service_type", T.StringType()), T.StructField("file_name", T.StringType()),
    T.StructField("file_path", T.StringType()), T.StructField("file_size_mb", T.DoubleType()),
    T.StructField("partition_year", T.IntegerType()), T.StructField("partition_month", T.IntegerType()),
    T.StructField("read_status", T.StringType()), T.StructField("record_count", T.LongType()),
    T.StructField("column_count", T.IntegerType()), T.StructField("schema_hash", T.StringType()),
    T.StructField("error_message", T.StringType()),
    # --- columnas adicionales (enriquecen el mínimo del enunciado) ---
    T.StructField("file_sha256", T.StringType()), T.StructField("failure_stage", T.StringType()),
    T.StructField("recovery_category", T.StringType()), T.StructField("all_categories", T.StringType()),
    T.StructField("schema_issues", T.StringType()), T.StructField("partition_check", T.StringType()),
    T.StructField("schema_json", T.StringType()),
    T.StructField("file_mtime", T.TimestampType()), T.StructField("incremental_decision", T.StringType()),
    T.StructField("inventory_mode", T.StringType()),
])

QUARANTINE_FILES_SCHEMA = T.StructType([
    T.StructField("process_id", T.StringType()), T.StructField("source_system", T.StringType()),
    T.StructField("service_type", T.StringType()), T.StructField("file_name", T.StringType()),
    T.StructField("original_file_path", T.StringType()), T.StructField("quarantine_copy_path", T.StringType()),
    T.StructField("file_sha256", T.StringType()), T.StructField("recovery_category", T.StringType()),
    T.StructField("rejection_reason", T.StringType()), T.StructField("captured_exception", T.StringType()),
    T.StructField("failure_stage", T.StringType()), T.StructField("recommended_action", T.StringType()),
    T.StructField("recovered_columns", T.StringType()), T.StructField("recovered_path", T.StringType()),
    T.StructField("unrecoverable_columns", T.StringType()),
])


def _save_recovered(spark, cfg: dict, path: str, cols: list[str], file_name: str) -> str | None:
    dest = utils.volume_path(cfg, "quarantine_files", "recovered", os.path.splitext(file_name)[0])
    try:
        spark.read.parquet(path).select(*[f"`{c}`" for c in cols]).coalesce(1).write.mode("overwrite").parquet(dest)
        return dest
    except Exception:  # noqa: BLE001
        return None


def build_inventory(spark, cfg: dict, process_id: str, expected_by_service: dict, logger) -> tuple[list, list]:
    from src import watermark as wmk
    inv_cfg = cfg["inventory"]
    inventory, quarantine = [], []
    wm, man = wmk.get_watermarks(spark, cfg), wmk.get_manifest(spark, cfg)
    prev = {r["file_path"]: r.asDict() for r in spark.sql(
        f"""SELECT file_path, max_by(struct(*), processed_at) r FROM {utils.tbl(cfg, 'audit', 'audit_file_inventory')}
            GROUP BY file_path""").select("file_path", "r.*").collect()}
    for item in discover_raw_files(cfg):
        is_bad = item["service_type"] == "bad_parquet"
        item["file_mtime"] = wmk._mtime(item["file_path"])
        # Marca de agua: archivo por detrás de la marca, sin cambios de tamaño ni fecha → se reutiliza su
        # inventario anterior sin volver a leerlo ni a calcular su SHA-256 (lo que hace escalable al pipeline).
        if not is_bad and item.get("partition_check") == "OK" and wmk.quick_unchanged(item, wm, man) \
                and item["file_path"] in prev:
            row = {**prev[item["file_path"]], "process_id": process_id, "incremental_decision": "SIN_CAMBIOS",
                   "inventory_mode": "REUTILIZADO (marca de agua)"}
            inventory.append(row)
            logger.info(f"{item['file_name']}: SIN_CAMBIOS (detrás de la marca de agua, no se relee)")
            continue
        full = inv_cfg["full_scan_bad_parquet"] if is_bad else inv_cfg["full_scan_tlc"]
        insp = inspect_file(spark, item["file_path"], full, inv_cfg["probe_columns_on_failure"],
                            inv_cfg["max_error_chars"])
        main, cats, diff = classify(item, insp, expected_by_service.get(item["service_type"]))
        sha = utils.sha256_file(item["file_path"])
        read_status = insp["read_status"]
        if read_status == "OK" and main != "OK":
            read_status = "OK_WITH_SCHEMA_ISSUES"
        row = {**item, "process_id": process_id, "file_size_mb": round(item["file_size_bytes"] / 1024 / 1024, 4),
               "read_status": read_status, "record_count": insp["record_count"], "column_count": insp["column_count"],
               "schema_hash": insp["schema_hash"], "error_message": insp["error_message"], "file_sha256": sha,
               "failure_stage": insp["failure_stage"], "recovery_category": main, "all_categories": ",".join(cats),
               "schema_issues": json.dumps(diff, ensure_ascii=False) if diff else None,
               "schema_json": insp["schema_json"], "inventory_mode": "LEIDO",
               "incremental_decision": (wmk.decide(item, sha, wm, man) if item["source_system"] == cfg["sources"]["tlc"]["source_system"]
                                        and item.get("partition_check") == "OK" else None)}
        inventory.append(row)
        logger.info(f"{item['file_name']}: {read_status} -> {main} ({insp['record_count']} filas) · {row['incremental_decision'] or '-'}")

        # A cuarentena: todo lo NO recuperable, lo parcial y los archivos de prueba que no son viajes
        if main.startswith("NOT_RECOVERABLE") or main == "PARTIALLY_RECOVERABLE" or is_bad:
            copy_path = None
            if is_bad or item["file_size_bytes"] < 50 * 1024 * 1024:   # copia física solo si es chica
                copy_path = utils.volume_path(cfg, "quarantine_files", "files", main, item["file_name"])
                os.makedirs(os.path.dirname(copy_path), exist_ok=True)
                if not os.path.exists(copy_path):
                    shutil.copyfile(item["file_path"], copy_path)   # COPIA: raw queda intacto
            rec_path = None
            if main == "PARTIALLY_RECOVERABLE":
                rec_path = _save_recovered(spark, cfg, item["file_path"], insp["readable_columns"], item["file_name"])
            reason = {"NOT_RECOVERABLE_EMPTY_FILE": "Archivo vacío (0 bytes o 0 registros)",
                      "NOT_RECOVERABLE_UNSUPPORTED_FORMAT": "Tipo o codificación Parquet no soportada por Spark",
                      "NOT_RECOVERABLE_CORRUPT_METADATA": "Metadatos (footer/encabezados de página) ilegibles",
                      "PARTIALLY_RECOVERABLE": "Solo algunas columnas se pueden decodificar",
                      }.get(main, "Archivo de prueba legible, pero no es un archivo de viajes")
            quarantine.append({
                "process_id": process_id, "source_system": item["source_system"], "service_type": item["service_type"],
                "file_name": item["file_name"], "original_file_path": item["file_path"],
                "quarantine_copy_path": copy_path, "file_sha256": sha, "recovery_category": main,
                "rejection_reason": reason, "captured_exception": insp["error_message"],
                "failure_stage": insp["failure_stage"] or "INVENTORY",
                "recommended_action": (RECOMMENDED_ACTION[main] if main.startswith("NOT_RECOVERABLE")
                                       or main == "PARTIALLY_RECOVERABLE" else ACTION_BAD_PARQUET_READABLE),
                "recovered_columns": json.dumps(insp["readable_columns"]) if insp["readable_columns"] else None,
                "recovered_path": rec_path,
                "unrecoverable_columns": json.dumps(insp["unreadable_columns"]) if insp["unreadable_columns"] else None,
            })
    return inventory, quarantine


def write_inventory(spark, cfg: dict, inventory: list, quarantine: list) -> None:
    inv_rows = [tuple(r.get(f.name) for f in INVENTORY_SCHEMA.fields) for r in inventory]
    inv = spark.createDataFrame(inv_rows, INVENTORY_SCHEMA).withColumn("processed_at", F.current_timestamp())
    t_inv = utils.tbl(cfg, "audit", "audit_file_inventory")
    utils.align_to_table(spark, inv, t_inv).write.mode("append").saveAsTable(t_inv)   # historial por process_id
    if quarantine:
        write_quarantine_files(spark, cfg, quarantine)


def write_quarantine_files(spark, cfg: dict, quarantine: list) -> None:
    q_rows = [tuple(r.get(f.name) for f in QUARANTINE_FILES_SCHEMA.fields) for r in quarantine]
    q = spark.createDataFrame(q_rows, QUARANTINE_FILES_SCHEMA).withColumn("quarantined_at", F.current_timestamp())
    t_q = utils.tbl(cfg, "quarantine", "quarantine_files")
    existing = spark.table(t_q).select("original_file_path", "file_sha256", "recovery_category")
    # idempotente: el mismo archivo (misma huella) con la misma categoría no se vuelve a registrar
    new = q.join(existing, ["original_file_path", "file_sha256", "recovery_category"], "left_anti")
    utils.align_to_table(spark, new, t_q).write.mode("append").saveAsTable(t_q)


# ---------------------------------------------------------------------------
# Lectura de carpetas particionadas completas (actividad 4 de la Fase 1)
# ---------------------------------------------------------------------------
def read_partitioned_folder(spark, cfg: dict, service: str, years: list[int] | None = None):
    """Lee la carpeta del servicio con descubrimiento de particiones year=/month=.

    Devuelve (df, error). OJO: sin mergeSchema, Spark toma el esquema de UN archivo y no
    avisa si los demás difieren (un count() "funciona" aunque los tipos choquen, porque no lee
    las columnas). Por eso se lee con mergeSchema=true: compara los footers de todos los archivos
    (solo metadatos, barato) y falla si hay tipos incompatibles entre años. Ese error se devuelve
    en lugar de detener el proceso, y es la razón para construir bronze archivo por archivo.
    """
    base = utils.volume_path(cfg, "raw_files", service)
    paths = [os.path.join(base, f"year={y}") for y in years] if years else [base]
    try:
        df = spark.read.option("basePath", base).option("mergeSchema", "true").parquet(*paths)
        df.select(F.max("year")).collect()      # fuerza la planificación de todas las particiones
        return df, None
    except Exception as exc:  # noqa: BLE001
        return None, utils.short_error(exc, 800)
