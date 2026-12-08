"""
utils.py — configuración, nombres, process_id, bitácora, bloqueo y logs.

Diseñado para Databricks Free Edition (serverless / Spark Connect):
  * sin sparkContext, sin RDD, sin cache()/persist();
  * los valores van como parámetros de spark.sql(args=...), los identificadores se arman
    desde la configuración (nunca desde texto ingresado por el usuario).
"""
from __future__ import annotations

import datetime as _dt
import hashlib
import json
import logging
import os
import shutil
import sys
import uuid
from typing import Any

import yaml

CONFIG_REL = os.path.join("config", "etl_config.yaml")


# ---------------------------------------------------------------------------
# Raíz del repositorio y configuración
# ---------------------------------------------------------------------------
def repo_root(start: str | None = None) -> str:
    """Sube carpetas desde `start` (o el directorio actual) hasta encontrar config/etl_config.yaml.

    En un Git folder de Databricks el directorio actual del notebook es notebooks/, por eso
    hay que subir; así funciona igual en Databricks, en local y en un Job.
    """
    d = os.path.abspath(start or os.getcwd())
    while True:
        if os.path.exists(os.path.join(d, CONFIG_REL)):
            return d
        parent = os.path.dirname(d)
        if parent == d:
            raise FileNotFoundError(f"No se encontró {CONFIG_REL} subiendo desde {start or os.getcwd()}")
        d = parent


def add_repo_to_path(start: str | None = None) -> str:
    root = repo_root(start)
    if root not in sys.path:
        sys.path.insert(0, root)
    return root


def load_config(path: str | None = None) -> dict:
    root = repo_root(os.path.dirname(path) if path else None)
    path = path or os.path.join(root, CONFIG_REL)
    with open(path, encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh)
    cfg["_root"] = root
    cfg["_config_path"] = path
    cfg["_config_sha256"] = sha256_file(path)
    return cfg


def load_json(cfg: dict, rel: str) -> dict:
    with open(os.path.join(cfg["_root"], rel), encoding="utf-8") as fh:
        return json.load(fh)


# ---------------------------------------------------------------------------
# Nombres de tablas y rutas
# ---------------------------------------------------------------------------
def tbl(cfg: dict, layer: str, name: str) -> str:
    """Nombre completo catálogo.esquema.tabla. `layer` es la clave de databricks.schemas."""
    db = cfg["databricks"]
    return f"{db['catalog']}.{db['schemas'][layer]}.{name}"


def volume_path(cfg: dict, key: str, *parts: str) -> str:
    db = cfg["databricks"]
    if "_volume_override" in cfg and key in cfg["_volume_override"]:      # solo pruebas locales
        base = cfg["_volume_override"][key]
    else:
        v = db["volumes"][key]
        base = f"/Volumes/{db['catalog']}/{v['schema']}/{v['name']}"
    return os.path.join(base, *parts) if parts else base


def configure_spark(spark, cfg: dict) -> None:
    """Configuraciones permitidas en serverless. Si alguna no se puede cambiar, se informa y se sigue."""
    s = cfg.get("spark", {})
    for key, val in [
        ("spark.sql.shuffle.partitions", s.get("shuffle_partitions")),
        ("spark.sql.session.timeZone", s.get("session_timezone")),
        ("spark.sql.files.ignoreCorruptFiles", str(s.get("ignore_corrupt_files", False)).lower()),
    ]:
        if val is None:
            continue
        try:
            spark.conf.set(key, str(val))
        except Exception as exc:  # noqa: BLE001 — serverless rechaza algunas claves
            print(f"[config] No se pudo fijar {key}={val}: {str(exc).splitlines()[0][:150]}")


# ---------------------------------------------------------------------------
# Tiempo, hashes, process_id
# ---------------------------------------------------------------------------
def utcnow() -> _dt.datetime:
    return _dt.datetime.now(_dt.timezone.utc).replace(tzinfo=None)


def new_process_id(prefix: str = "run") -> str:
    """Único por ejecución: fecha UTC + 8 hex de un UUID4. Ej.: run_20261208T063015Z_1a2b3c4d."""
    return f"{prefix}_{utcnow():%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:8]}"


def sha256_file(path: str, chunk: int = 8 * 1024 * 1024) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(chunk), b""):
            h.update(block)
    return h.hexdigest()


def short_error(exc: BaseException | str, max_chars: int = 2000) -> str:
    """Mensaje de error compacto: primera línea + líneas 'Caused by' (causa raíz)."""
    text = str(exc)
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    keep = lines[:2] + [ln for ln in lines if ln.startswith("Caused by") or "Exception:" in ln][:6]
    seen, out = set(), []
    for ln in keep:
        if ln not in seen:
            seen.add(ln)
            out.append(ln)
    return " | ".join(out)[:max_chars] if out else text[:max_chars]


# ---------------------------------------------------------------------------
# Logs en archivo (requisito "generación de logs")
# ---------------------------------------------------------------------------
_LOGGERS: dict[str, logging.Logger] = {}


def get_logger(cfg: dict, process_id: str, notebook: str) -> logging.Logger:
    """Logger a consola + archivo local temporal; flush_logs() lo copia al Volume audit/logs.

    Se escribe primero en disco local porque los Volumes no están pensados para
    escrituras de anexado línea por línea.
    """
    name = f"etl.{process_id}.{notebook}"
    if name in _LOGGERS:
        return _LOGGERS[name]
    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)
    logger.propagate = False
    fmt = logging.Formatter("%(asctime)sZ | %(levelname)s | " + notebook + " | %(message)s", "%Y-%m-%dT%H:%M:%S")
    fmt.converter = __import__("time").gmtime
    local = os.path.join("/tmp", "etl_logs", f"{process_id}__{notebook}.log")
    os.makedirs(os.path.dirname(local), exist_ok=True)
    for h in (logging.StreamHandler(sys.stdout), logging.FileHandler(local, encoding="utf-8")):
        h.setFormatter(fmt)
        logger.addHandler(h)
    logger._local_path = local  # type: ignore[attr-defined]
    _LOGGERS[name] = logger
    return logger


def flush_logs(cfg: dict, logger: logging.Logger) -> str | None:
    local = getattr(logger, "_local_path", None)
    if not local or not os.path.exists(local):
        return None
    for h in logger.handlers:
        h.flush()
    dest_dir = volume_path(cfg, "audit_logs", utcnow().strftime("%Y-%m-%d"))
    os.makedirs(dest_dir, exist_ok=True)
    dest = os.path.join(dest_dir, os.path.basename(local))
    shutil.copyfile(local, dest)
    return dest


# ---------------------------------------------------------------------------
# Bitácora de ejecución (audit.etl_run_log, append-only: una fila por evento)
# ---------------------------------------------------------------------------
RUN_LOG_COLS = "process_id, phase, event, status, rows_affected, details, config_sha256, logged_at, logged_by"


def log_event(spark, cfg: dict, process_id: str, phase: str, event: str, status: str = "OK",
              rows: int | None = None, details: dict | None = None) -> None:
    # INSERT ... SELECT (Spark no acepta current_user() dentro de INSERT ... VALUES)
    spark.sql(
        f"""INSERT INTO {tbl(cfg, 'audit', 'etl_run_log')} ({RUN_LOG_COLS})
            SELECT :pid, :phase, :event, :status, CAST(:rows AS BIGINT), :details, :cfg_sha,
                   current_timestamp(), current_user()""",
        args={"pid": process_id, "phase": phase, "event": event, "status": status,
              "rows": None if rows is None else int(rows),
              "details": json.dumps(details or {}, ensure_ascii=False, default=str),
              "cfg_sha": cfg.get("_config_sha256", "")},
    )


def resolve_process_id(spark, cfg: dict, widget_value: str | None, create: bool = False) -> str:
    """process_id de esta ejecución.

    * Job: llega por parámetro ("job_{{job.run_id}}"), igual para todas las tareas; un
      "repair run" conserva el mismo run_id, así el bloqueo es reentrante.
    * Manual: 01_extraccion crea uno nuevo (create=True); los notebooks siguientes toman
      el último proceso iniciado que todavía no terminó.
    """
    if widget_value and widget_value.strip():
        return widget_value.strip()
    if create:
        return new_process_id()
    row = spark.sql(
        f"""SELECT process_id FROM {tbl(cfg, 'audit', 'etl_run_log')}
            WHERE event = 'PIPELINE_STARTED'
              AND process_id NOT IN (SELECT process_id FROM {tbl(cfg, 'audit', 'etl_run_log')}
                                     WHERE event IN ('PIPELINE_FINISHED', 'PIPELINE_FAILED', 'PIPELINE_ABANDONED'))
            ORDER BY logged_at DESC LIMIT 1"""
    ).collect()
    if not row:
        raise RuntimeError("No hay un proceso abierto. Ejecute primero 01_extraccion o pase process_id.")
    return row[0]["process_id"]


# ---------------------------------------------------------------------------
# Bloqueo (audit.etl_lock) — una ejecución a la vez
# ---------------------------------------------------------------------------
def acquire_lock(spark, cfg: dict, process_id: str) -> None:
    """MERGE atómico sobre la fila del pipeline.

    Se toma si: no existe, está libre, es del mismo process_id (reentrante) o venció el TTL.
    Dos MERGE simultáneos chocan por el control de concurrencia optimista de Delta: uno
    falla con ConcurrentModification y ese proceso NO obtiene el bloqueo.
    """
    name = cfg["project"]["pipeline_name"]
    ttl = int(cfg["lock"]["ttl_minutes"])
    lock_t = tbl(cfg, "audit", "etl_lock")
    try:
        spark.sql(
            f"""MERGE INTO {lock_t} t
                USING (SELECT :name AS lock_name, :pid AS holder_process_id) s
                ON t.lock_name = s.lock_name
                WHEN MATCHED AND (t.holder_process_id IS NULL
                                  OR t.holder_process_id = s.holder_process_id
                                  OR t.acquired_at < current_timestamp() - make_interval(0,0,0,0,0,:ttl,0))
                  THEN UPDATE SET holder_process_id = s.holder_process_id, acquired_at = current_timestamp(),
                                  acquired_by = current_user()
                WHEN NOT MATCHED
                  THEN INSERT (lock_name, holder_process_id, acquired_at, acquired_by)
                       VALUES (s.lock_name, s.holder_process_id, current_timestamp(), current_user())""",
            args={"name": name, "pid": process_id, "ttl": ttl},
        )
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError(f"No se obtuvo el bloqueo (otra ejecución lo modificó a la vez): {short_error(exc, 300)}")
    holder = spark.sql(f"SELECT holder_process_id, acquired_at FROM {lock_t} WHERE lock_name = :n",
                       args={"n": name}).collect()
    if not holder or holder[0]["holder_process_id"] != process_id:
        raise RuntimeError(f"Pipeline bloqueado por {holder[0]['holder_process_id']} desde {holder[0]['acquired_at']}. "
                           f"Espere a que termine o a que venza el TTL ({ttl} min).")


def assert_lock(spark, cfg: dict, process_id: str) -> None:
    name = cfg["project"]["pipeline_name"]
    row = spark.sql(f"SELECT holder_process_id FROM {tbl(cfg, 'audit', 'etl_lock')} WHERE lock_name = :n",
                    args={"n": name}).collect()
    if not row or row[0]["holder_process_id"] != process_id:
        # notebook ejecutado suelto: se intenta tomar (reentrante si es el mismo proceso)
        acquire_lock(spark, cfg, process_id)


def release_lock(spark, cfg: dict, process_id: str) -> None:
    spark.sql(
        f"""UPDATE {tbl(cfg, 'audit', 'etl_lock')} SET holder_process_id = NULL, released_at = current_timestamp()
            WHERE lock_name = :n AND holder_process_id = :pid""",
        args={"n": cfg["project"]["pipeline_name"], "pid": process_id},
    )


def force_release_lock(spark, cfg: dict, by_process_id: str) -> list[str]:
    """Solo para desarrollo manual: marca como ABANDONADOS los procesos abiertos y libera el bloqueo.

    Queda registrado en la bitácora quién lo liberó (no se borra nada).
    """
    log_t = tbl(cfg, "audit", "etl_run_log")
    open_ids = [r["process_id"] for r in spark.sql(
        f"""SELECT DISTINCT process_id FROM {log_t} WHERE event = 'PIPELINE_STARTED'
            AND process_id NOT IN (SELECT process_id FROM {log_t}
                                   WHERE event IN ('PIPELINE_FINISHED','PIPELINE_FAILED','PIPELINE_ABANDONED'))""").collect()]
    for pid in open_ids:
        log_event(spark, cfg, pid, "PIPELINE", "PIPELINE_ABANDONED", "ABANDONADO",
                  details={"liberado_por": by_process_id})
    spark.sql(f"UPDATE {tbl(cfg, 'audit', 'etl_lock')} SET holder_process_id = NULL, released_at = current_timestamp() "
              f"WHERE lock_name = :n", args={"n": cfg["project"]["pipeline_name"]})
    return open_ids


# ---------------------------------------------------------------------------
# Utilidades de DataFrame
# ---------------------------------------------------------------------------
def align_to_table(spark, df, table: str):
    """Columnas en el orden, nombre y TIPO exacto de la tabla destino (falla si falta alguna).

    Delta es estricto con los tipos al anexar (int vs bigint, decimal(p,s)); el cast explícito
    equivale a la asignación de un INSERT y, en modo ANSI, un valor que no cabe produce error,
    no un NULL silencioso.
    """
    target = spark.table(table).schema
    missing = [f.name for f in target.fields if f.name not in df.columns]
    if missing:
        raise ValueError(f"Al DataFrame le faltan columnas de {table}: {missing}")
    current = dict(df.dtypes)
    cols = []
    for f in target.fields:
        c = df[f"`{f.name}`"]
        cols.append(c if current[f.name] == f.dataType.simpleString() else c.cast(f.dataType).alias(f.name))
    return df.select(*cols)


def services_enabled(cfg: dict) -> list[str]:
    only = cfg["sources"]["tlc"].get("only_services") or []
    all_s = sorted({f["service"] for f in cfg["sources"]["tlc"]["files"]})
    return [s for s in all_s if not only or s in only]
