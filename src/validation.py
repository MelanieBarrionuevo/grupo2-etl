"""
validation.py — controles independientes de cierre (lección del error 8 del taller:
un solo control puede cuadrar y aun así el resultado estar mal; por eso varios controles
que miran el problema desde lados distintos y leen directamente de las tablas).

Si algún control falla, se lanza una excepción: la tarea del Job falla y aplica el reintento.
"""
from __future__ import annotations

import json
import os

from pyspark.sql import functions as F

from src import utils
from src.load import PART


def _q(spark, sql: str, **args):
    return spark.sql(sql, args=args or None).collect()


def take_snapshot(spark, cfg: dict, process_id: str) -> None:
    t = lambda l, n: utils.tbl(cfg, l, n)  # noqa: E731
    b = spark.table(t("bronze", "trips_bronze")).groupBy(*PART).agg(F.count(F.lit(1)).alias("bronze_records"),
                                                                     F.max("file_sha256").alias("file_sha256"))
    s = spark.table(t("silver", "trips_silver")).groupBy(*PART).agg(F.count(F.lit(1)).alias("silver_records"))
    from src.quality_rules import current_rejections
    r = (current_rejections(spark, cfg)
              .select(*PART, "trip_id", "record_occurrence").distinct()
              .groupBy(*PART).agg(F.count(F.lit(1)).alias("rejected_distinct")))
    g = spark.table(t("gold", "gold_trips_clean")).groupBy(*PART).agg(
        F.count(F.lit(1)).alias("gold_records"), F.sum("total_amount").cast("decimal(18,2)").alias("gold_total_amount"))
    from src.quality_rules import current_fingerprint
    snap = (b.join(s, PART, "left").join(r, PART, "left").join(g, PART, "left").fillna(0)
             .withColumn("rules_fingerprint", F.lit(current_fingerprint(cfg)))
             .withColumn("process_id", F.lit(process_id)).withColumn("snapshot_at", F.current_timestamp()))
    tt = t("audit", "run_snapshot")
    utils.align_to_table(spark, snap, tt).write.mode("append").saveAsTable(tt)


def run_checks(spark, cfg: dict, process_id: str, force_error: bool = False) -> list[dict]:
    T = lambda l, n: utils.tbl(cfg, l, n)  # noqa: E731
    tol = float(cfg["gold"]["money_tolerance"])
    res: list[dict] = []

    def add(cid, name, ok, detail):
        res.append({"check_id": cid, "check_name": name, "passed": bool(ok),
                    "detail": json.dumps(detail, ensure_ascii=False, default=str)[:4000]})

    # C1 — todo archivo de raw tiene fila de inventario con categoría en ESTE proceso
    from src.extract import discover_raw_files
    on_disk = {f["file_path"] for f in discover_raw_files(cfg)}
    inv = {r["file_path"]: r for r in _q(spark, f"""SELECT file_path, recovery_category, read_status, error_message
            FROM {T('audit','audit_file_inventory')} WHERE process_id = :p""", p=process_id)}
    missing = sorted(on_disk - set(inv))
    no_evidence = [p for p, r in inv.items() if (r["read_status"] or "").startswith(("FAILED", "EMPTY")) and not r["error_message"]]
    add("C1", "Inventario completo y con evidencia de error", not missing and not no_evidence,
        {"archivos_en_raw": len(on_disk), "sin_inventario": missing, "fallidos_sin_mensaje": no_evidence})

    # C2 — todo archivo no recuperable o parcial está en cuarentena
    bad = {p for p, r in inv.items() if r["recovery_category"].startswith("NOT_RECOVERABLE")
           or r["recovery_category"] == "PARTIALLY_RECOVERABLE"}
    quar = {r["original_file_path"] for r in _q(spark, f"SELECT DISTINCT original_file_path FROM {T('quarantine','quarantine_files')}")}
    add("C2", "Archivos no recuperables registrados en cuarentena", bad <= quar,
        {"no_recuperables": len(bad), "faltan_en_cuarentena": sorted(bad - quar)})

    # C3 — conciliación por partición desde las tablas
    from src.quality_rules import conciliation
    parts = _q(spark, f"SELECT DISTINCT service_type, year, month FROM {T('bronze','trips_bronze')}")
    concs = [conciliation(spark, cfg, utils.tbl, p["service_type"], p["year"], p["month"]) for p in parts]
    add("C3", "bronze = válidos + rechazados, en filas y en monto (por servicio/año/mes)", all(c["ok"] for c in concs),
        [c for c in concs if not c["ok"]] or f"{len(concs)} particiones cuadran")

    # C4 — la tabla de métricas coincide con la recomputación
    met = {(r["service_type"], r["year"], r["month"]): r for r in _q(spark,
           f"SELECT * FROM {T('audit','quality_metrics_summary')}")}
    diff = [c for c in concs if (c["service_type"], c["year"], c["month"]) not in met
            or met[(c["service_type"], c["year"], c["month"])]["total_records"] != c["bronze"]
            or met[(c["service_type"], c["year"], c["month"])]["valid_records"] != c["silver_valid"]
            or met[(c["service_type"], c["year"], c["month"])]["rejected_records"] != c["rejected_distinct"]]
    add("C4", "quality_metrics_summary = recomputación desde tablas", not diff, diff or "OK")

    # C5 — silver = gold (conteo y monto) por partición
    sg = _q(spark, f"""
        WITH s AS (SELECT service_type, year, month, count(*) n, sum(total_amount) amt FROM {T('silver','trips_silver')} GROUP BY ALL),
             g AS (SELECT service_type, year, month, count(*) n, sum(total_amount) amt FROM {T('gold','gold_trips_clean')} GROUP BY ALL)
        SELECT coalesce(s.service_type, g.service_type) service_type, coalesce(s.year, g.year) year,
               coalesce(s.month, g.month) month, s.n sn, g.n gn, s.amt samt, g.amt gamt
        FROM s FULL OUTER JOIN g ON s.service_type = g.service_type AND s.year = g.year AND s.month = g.month""")
    bad_sg = [dict(r.asDict()) for r in sg if r["sn"] != r["gn"] or r["samt"] is None or r["gamt"] is None
              or abs(float(r["samt"]) - float(r["gamt"])) > tol]
    add("C5", f"silver = gold (conteo y monto ±{tol})", not bad_sg, bad_sg or f"{len(sg)} particiones iguales")

    # C6 — unicidad de trip_id en gold (la PK es informativa: se verifica aquí)
    dup = _q(spark, f"SELECT count(*) - count(DISTINCT trip_id) d FROM {T('gold','gold_trips_clean')}")[0]["d"]
    add("C6", "trip_id único en gold_trips_clean", dup == 0, {"duplicados": dup})

    # C7 — gold no contiene registros que violen reglas duras
    v = _q(spark, f"""SELECT count(*) n FROM {T('gold','gold_trips_clean')}
           WHERE NOT (trip_distance > 0 AND trip_duration_minutes > 0 AND pickup_datetime < dropoff_datetime
                      AND fare_amount >= 0 AND total_amount >= 0 AND quality_status = 'VALID'
                      AND year(pickup_datetime) = year AND month(pickup_datetime) = month)""")[0]["n"]
    add("C7", "gold sin violaciones de reglas duras", v == 0, {"filas_invalidas": v})

    # C8 — el pipeline no modificó raw: la huella de cada archivo al final = la registrada en el inventario
    #      de ESTA ejecución. (Un archivo que la fuente corrigió ENTRE ejecuciones no es un error: lo
    #      detecta la marca de agua como CORREGIDA y queda auditado.)
    inv_sha = _q(spark, f"""SELECT file_path, file_sha256 sha FROM {T('audit','audit_file_inventory')}
                            WHERE process_id = :p""", p=process_id)
    changed = [r["file_path"] for r in inv_sha if os.path.exists(r["file_path"]) and utils.sha256_file(r["file_path"]) != r["sha"]]
    add("C8", "raw sin modificaciones durante la ejecución (SHA-256)", not changed, {"modificados": changed})

    # C9 — idempotencia: MISMAS entradas (archivo + reglas) => MISMOS resultados que la ejecución anterior.
    #      Particiones nuevas (otro mes agregado) o con otro archivo/otras reglas no se comparan: ahí el
    #      resultado DEBE cambiar.
    take_snapshot(spark, cfg, process_id)
    snap_t = T("audit", "run_snapshot")
    rows = _q(spark, f"""
        WITH prev AS (SELECT *, row_number() OVER (PARTITION BY service_type, year, month, file_sha256, rules_fingerprint
                                                   ORDER BY snapshot_at DESC) rn
                      FROM {snap_t} WHERE process_id <> :a)
        SELECT a.service_type, a.year, a.month, b.process_id AS anterior,
               a.bronze_records = b.bronze_records AND a.silver_records = b.silver_records
               AND a.rejected_distinct = b.rejected_distinct AND a.gold_records = b.gold_records
               AND a.gold_total_amount = b.gold_total_amount AS iguales
        FROM {snap_t} a JOIN prev b
          ON a.service_type = b.service_type AND a.year = b.year AND a.month = b.month
         AND a.file_sha256 = b.file_sha256 AND a.rules_fingerprint = b.rules_fingerprint AND b.rn = 1
        WHERE a.process_id = :a""", a=process_id)
    if not rows:
        add("C9", "Idempotencia (mismo archivo y reglas que una ejecución anterior)", True,
            "Sin ejecución anterior comparable (primera vez, o archivos/reglas nuevos)")
    else:
        distintas = [f"{x['service_type']} {x['year']}-{x['month']:02d}" for x in rows if not x["iguales"]]
        add("C9", "Idempotencia (mismo archivo y reglas que una ejecución anterior)", not distintas,
            {"particiones_comparadas": len(rows), "IDEMPOTENTE": not distintas, "diferentes": distintas,
             "comparado_con": sorted({x["anterior"] for x in rows})})

    # C11 — la línea base del perfilado (implementación independiente) = lo que rechazó el pipeline
    from src.profiling import baseline_vs_rejections
    cmp, sin_base = baseline_vs_rejections(spark, cfg)
    diffs = [x.asDict() for x in cmp.where(F.col("difference") != 0).limit(20).collect()]
    faltan = [x.asDict() for x in sin_base.collect()]
    add("C11", "Línea base del perfilado = rechazos por regla y columna", not diffs and not faltan,
        {"diferencias": diffs, "particiones_sin_linea_base": faltan} if (diffs or faltan) else "todas las reglas coinciden")

    # C13 — los agregados de gold suman lo mismo que el detalle (la suma de los grupos concilia con
    #       el origen válido) y el join con el catálogo de zonas no multiplicó filas
    tot = _q(spark, f"""
        SELECT 'gold_trips_clean' t, count(*) viajes, sum(total_amount) monto FROM {T('gold','gold_trips_clean')}
        UNION ALL SELECT 'gold_daily_revenue', sum(total_trips), sum(total_revenue) FROM {T('gold','gold_daily_revenue')}
        UNION ALL SELECT 'gold_location_performance', sum(total_trips), sum(total_revenue)
                  FROM {T('gold','gold_location_performance')}""")
    base_t = tot[0]
    bad_agg = [r.asDict() for r in tot[1:] if (r["viajes"] or 0) != (base_t["viajes"] or 0)
               or abs(float(r["monto"] or 0) - float(base_t["monto"] or 0)) > tol]
    dz = _q(spark, f"SELECT count(*) n, count(DISTINCT location_id) d FROM {T('gold','dim_zone')}")[0]
    # los rechazos del resumen diario suman lo mismo que los rechazos distintos vigentes (ninguno se pierde)
    from src.quality_rules import current_rejections
    rej_total = current_rejections(spark, cfg).select("service_type", "year", "month", "trip_id",
                                                      "record_occurrence").distinct().count()
    rej_daily = _q(spark, f"SELECT coalesce(sum(rejected_records), 0) r FROM {T('gold','gold_daily_revenue')}")[0]["r"]
    ok13 = not bad_agg and dz["n"] == dz["d"] and int(rej_daily) == int(rej_total)
    add("C13", "Agregados de gold = detalle (viajes, monto y rechazos); dim_zone con clave única", ok13,
        {"diferencias": bad_agg, "dim_zone_filas": dz["n"], "dim_zone_claves": dz["d"],
         "rechazos_vigentes": rej_total, "rechazos_en_daily": int(rej_daily)} if not ok13
        else {"viajes": base_t["viajes"], "monto": str(base_t["monto"]), "rechazos": rej_total, "zonas": dz["n"]})

    # C12 — carga incremental completa: ninguna partición pendiente antes de mover la marca de agua
    from src.watermark import pending_partitions
    pend = pending_partitions(spark, cfg)
    add("C12", "Carga incremental completa (nada pendiente antes de avanzar la marca de agua)", not pend,
        [{k: p[k] for k in ("service_type", "year", "month", "motivo")} for p in pend] or "todas las particiones al día")

    # C10 — falla simulada (demuestra reintentos y repair del Job)
    add("C10", "Falla simulada (forzar_error)", not force_error, "forzar_error=true" if force_error else "desactivada")

    rows = [(process_id, r["check_id"], r["check_name"], r["passed"], r["detail"]) for r in res]
    df = spark.createDataFrame(rows, "process_id string, check_id string, check_name string, passed boolean, detail string")
    tt = T("audit", "validation_results")
    utils.align_to_table(spark, df.withColumn("validated_at", F.current_timestamp()), tt).write.mode("append").saveAsTable(tt)
    return res
