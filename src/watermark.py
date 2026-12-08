"""
watermark.py — carga incremental con marca de agua + manifiesto de huellas.

Problema de una marca de agua sola (por fecha): si la fuente corrige un mes que ya se cargó,
o llega tarde un mes anterior, queda "detrás de la marca" y nunca se vuelve a procesar.

Solución: dos piezas que trabajan juntas.
  * audit.etl_watermark      → hasta qué (año, mes) está cargado cada servicio. Da el punto de avance.
  * audit.partition_manifest → qué archivo (ruta, tamaño, fecha de modificación, SHA-256) está cargado
                               en cada partición. Detecta lo que cambió POR DETRÁS de la marca.

Decisión por archivo de raw:
  SIN_CAMBIOS  la partición está en el manifiesto con la misma huella → no se toca.
               Si además está por detrás de la marca y su tamaño y fecha de modificación no
               cambiaron, ni siquiera se vuelve a leer ni a calcular su SHA-256 (ahorro real).
  NUEVA        partición posterior a la marca de agua.
  ATRASADA     partición anterior a la marca que nunca se cargó (llegó tarde).
  CORREGIDA    partición anterior a la marca cuya huella cambió (la fuente la corrigió).

La marca solo avanza al final, en 06_validacion, y solo si pasan todos los controles.
"""
from __future__ import annotations

import datetime as _dt
import os

from pyspark.sql import functions as F

from src import utils


def _mtime(path: str) -> _dt.datetime:
    return _dt.datetime.utcfromtimestamp(int(os.path.getmtime(path)))


def get_watermarks(spark, cfg: dict) -> dict:
    """{servicio: (año, mes)} de la marca vigente."""
    return {r["service_type"]: (r["watermark_year"], r["watermark_month"])
            for r in spark.table(utils.tbl(cfg, "audit", "etl_watermark")).collect()}


def get_manifest(spark, cfg: dict) -> dict:
    """{(servicio, año, mes): fila del manifiesto} con el archivo cargado hoy en cada partición."""
    return {(r["service_type"], r["year"], r["month"]): r
            for r in spark.table(utils.tbl(cfg, "audit", "partition_manifest")).collect()}


def quick_unchanged(item: dict, wm: dict, man: dict) -> bool:
    """Archivo por detrás de la marca, mismo tamaño y misma fecha de modificación que el cargado → no se relee."""
    key = (item["service_type"], item["partition_year"], item["partition_month"])
    w = wm.get(item["service_type"])
    m = man.get(key)
    return bool(w and m and (key[1], key[2]) <= w and m["file_path"] == item["file_path"]
                and m["file_size_bytes"] == item["file_size_bytes"] and m["file_mtime"] == _mtime(item["file_path"]))


def decide(item: dict, sha: str, wm: dict, man: dict) -> str:
    key = (item["service_type"], item["partition_year"], item["partition_month"])
    m = man.get(key)
    if m and m["file_sha256"] == sha:
        return "SIN_CAMBIOS"
    w = wm.get(item["service_type"])
    if w is None or (key[1], key[2]) > w:
        return "NUEVA"
    return "ATRASADA" if m is None else "CORREGIDA"


def update_manifest(spark, cfg: dict, process_id: str, entries: list[dict]) -> None:
    """MERGE por partición: el manifiesto dice qué archivo está cargado HOY en bronze."""
    if not entries:
        return
    rows = [(e["service_type"], int(e["year"]), int(e["month"]), e["file_path"], e["file_sha256"],
             int(os.path.getsize(e["file_path"])), _mtime(e["file_path"]), e["decision"], process_id) for e in entries]
    df = spark.createDataFrame(rows, "service_type string, year int, month int, file_path string, file_sha256 string, "
                                     "file_size_bytes bigint, file_mtime timestamp, last_decision string, loaded_process_id string")
    from src import load
    load.upsert(spark, df.withColumn("loaded_at", F.current_timestamp()), utils.tbl(cfg, "audit", "partition_manifest"),
                ["service_type", "year", "month"])


def pending_partitions(spark, cfg: dict) -> list[dict]:
    """Particiones de bronze que todavía no llegaron a gold con su archivo y reglas actuales."""
    from src.load import gold_sync_status
    return [r for r in gold_sync_status(spark, cfg) if r["pending"]]


def advance_watermark(spark, cfg: dict, process_id: str) -> list[dict]:
    """Mueve la marca de cada servicio a su última partición cargada en gold. Se llama SOLO si pasaron los controles."""
    t_w, t_h = utils.tbl(cfg, "audit", "etl_watermark"), utils.tbl(cfg, "audit", "etl_watermark_history")
    new = (spark.table(utils.tbl(cfg, "gold", "gold_trips_clean"))
                .groupBy("service_type")
                .agg(F.max(F.struct("year", "month")).alias("p"), F.max("pickup_datetime").alias("max_pickup_datetime"),
                     F.countDistinct("year", "month").alias("partitions_loaded"))
                .select("service_type", F.col("p.year").alias("watermark_year"), F.col("p.month").alias("watermark_month"),
                        "max_pickup_datetime", "partitions_loaded")
                .withColumn("process_id", F.lit(process_id)).withColumn("updated_at", F.current_timestamp()))
    old = {r["service_type"]: r for r in spark.table(t_w).collect()}
    rows = new.collect()
    hist = [(r["service_type"], old[r["service_type"]]["watermark_year"] if r["service_type"] in old else None,
             old[r["service_type"]]["watermark_month"] if r["service_type"] in old else None,
             r["watermark_year"], r["watermark_month"], r["max_pickup_datetime"], process_id) for r in rows]
    h = spark.createDataFrame(hist, "service_type string, previous_year int, previous_month int, watermark_year int, "
                                    "watermark_month int, max_pickup_datetime timestamp, process_id string")
    utils.align_to_table(spark, h.withColumn("changed_at", F.current_timestamp()), t_h).write.mode("append").saveAsTable(t_h)
    from src import load
    load.upsert(spark, new, t_w, ["service_type"])
    return [{"service_type": h[0], "anterior": f"{h[1]}-{h[2]:02d}" if h[1] else "(sin marca)",
             "nueva": f"{h[3]}-{h[4]:02d}", "max_pickup_datetime": h[5]} for h in hist]
