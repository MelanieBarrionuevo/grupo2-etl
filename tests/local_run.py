"""
Prueba local del pipeline (Spark puro, sin Delta) — solo para validar la lógica antes de
gastar cuota en Databricks. Reemplaza las operaciones exclusivas de Delta (replaceWhere,
MERGE, DESCRIBE HISTORY, bloqueo) por equivalentes en Parquet. Todo lo demás es el mismo
código de src/ que corre en Databricks.

Uso: python tests/local_run.py <carpeta_trabajo> <carpeta_bad_data>
"""
import json
import os
import shutil
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from pyspark.sql import DataFrameWriter, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from src import extract, load, quality_rules, schema_recovery, utils, validation  # noqa: E402

work, bad_src = sys.argv[1], sys.argv[2]
spark = (SparkSession.builder.master("local[2]").appName("etl-local-test")
         .config("spark.sql.ansi.enabled", "true")
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
         .config("spark.sql.warehouse.dir", os.path.join(work, "warehouse"))
         .config("spark.ui.enabled", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

cfg = utils.load_config()
cfg["databricks"]["catalog"] = "spark_catalog"
cfg["_volume_override"] = {k: os.path.join(work, "volumes", k) for k in cfg["databricks"]["volumes"]}
utils.configure_spark(spark, cfg)

# ---------------- reemplazos locales de operaciones Delta ----------------
_orig_format = DataFrameWriter.format
DataFrameWriter.format = lambda self, src: _orig_format(self, "parquet" if src == "delta" else src)


def local_overwrite_partition(spark, df, table, service, year, month):
    load._part_predicate(service, year, month)          # misma validación
    utils.align_to_table(spark, df, table).write.mode("overwrite").insertInto(table)


def local_upsert_metrics(spark, cfg, metrics_df):
    t, h = utils.tbl(cfg, "audit", "quality_metrics_summary"), utils.tbl(cfg, "audit", "quality_metrics_history")
    m = utils.align_to_table(spark, metrics_df, t)
    m.write.mode("append").saveAsTable(h)
    new = m.collect()
    keys = {(r["service_type"], r["year"], r["month"]) for r in new}
    keep = [r for r in spark.table(t).collect() if (r["service_type"], r["year"], r["month"]) not in keys]
    spark.createDataFrame(keep + new, spark.table(t).schema).write.mode("overwrite").saveAsTable(t + "_tmp")
    spark.table(t + "_tmp").write.mode("overwrite").insertInto(t)
    spark.sql(f"DROP TABLE {t}_tmp")


def local_merge_gold(spark, cfg, service, year, month, pid):
    t = utils.tbl(cfg, "gold", "gold_trips_clean")
    before = {r["trip_id"]: r["row_hash"] for r in spark.table(t).where(load._part_predicate(service, year, month)).select("trip_id", "row_hash").collect()}
    src = load.gold_source(spark, cfg, service, year, month, pid)
    after = {r["trip_id"]: r["row_hash"] for r in src.select("trip_id", "row_hash").collect()}
    utils.align_to_table(spark, src, t).write.mode("overwrite").insertInto(t)
    return {"version": None, "operation": "LOCAL_MERGE", "inserted": len(after.keys() - before.keys()),
            "updated": sum(1 for k in after.keys() & before.keys() if after[k] != before[k]),
            "deleted": len(before.keys() - after.keys())}


def local_upsert(spark, df, table, keys):
    new = utils.align_to_table(spark, df, table).collect()
    ks = {tuple(r[k] for k in keys) for r in new}
    keep = [r for r in spark.table(table).collect() if tuple(r[k] for k in keys) not in ks]
    spark.createDataFrame(keep + new, spark.table(table).schema).write.mode("overwrite").saveAsTable(table + "_tmp")
    spark.table(table + "_tmp").write.mode("overwrite").insertInto(table)
    spark.sql(f"DROP TABLE {table}_tmp")


def apply_patches(c=None):
    """Reaplica los reemplazos (los notebooks hacen importlib.reload de src/ y los borrarían)."""
    load.overwrite_partition = local_overwrite_partition
    load.upsert_metrics = local_upsert_metrics
    load.merge_gold_partition = local_merge_gold
    load.upsert = local_upsert
    load.optimize_gold = lambda *a, **k: [{"local": "OPTIMIZE no disponible fuera de Delta"}]
    utils.acquire_lock = utils.assert_lock = utils.release_lock = lambda *a, **k: None
    utils.force_release_lock = lambda *a, **k: []
    if c is not None:
        c["databricks"]["catalog"] = "spark_catalog"
        c["_volume_override"] = cfg["_volume_override"]


apply_patches()


def stage_raw():
    raw = utils.volume_path(cfg, "raw_files")
    if not os.path.exists(os.path.join(raw, "_expected.json")):
        os.system(f"{sys.executable} {ROOT}/tests/make_synthetic_tlc.py {raw} > /dev/null")
        dst = os.path.join(raw, cfg["sources"]["parquet_testing"]["raw_subdir"])
        os.makedirs(dst, exist_ok=True)
        for f in os.listdir(bad_src):
            if f.endswith(".parquet"):
                shutil.copyfile(os.path.join(bad_src, f), os.path.join(dst, f))
    zl = utils.volume_path(cfg, "raw_files", cfg["sources"]["tlc"]["zone_lookup"]["raw_path"])
    if not os.path.exists(zl):   # catálogo sintético: zonas 1..260 (261-263 quedan huérfanas a propósito)
        os.makedirs(os.path.dirname(zl), exist_ok=True)
        boroughs = ["Manhattan", "Queens", "Brooklyn", "Bronx", "Staten Island"]
        with open(zl, "w") as fh:
            fh.write('"LocationID","Borough","Zone","service_zone"\n')
            for i in range(1, 261):
                fh.write(f'{i},"{boroughs[i % 5]}","Zona {i}","Boro Zone"\n')
    return json.load(open(os.path.join(raw, "_expected.json")))


def run_pipeline(label):
    print(f"\n==================== EJECUCIÓN {label} ====================")
    pid = utils.new_process_id("local")
    log = utils.get_logger(cfg, pid, "local")
    utils.log_event(spark, cfg, pid, "PIPELINE", "PIPELINE_STARTED")
    exp_by = {s: utils.load_json(cfg, cfg["metadata"]["expected_schema"].format(service=s)) for s in ("yellow", "green", "fhvhv")}
    canonical = utils.load_json(cfg, cfg["metadata"]["canonical_schema"])
    rules = quality_rules.load_rules(cfg)
    # Fase 1
    inv, quar = extract.build_inventory(spark, cfg, pid, exp_by, log)
    extract.write_inventory(spark, cfg, inv, quar)
    # Fase 2/3
    res_b = schema_recovery.build_bronze(spark, cfg, pid, canonical, exp_by, log)
    # Fase 4/5
    res_q = quality_rules.run_quality(spark, cfg, pid, canonical, rules, log)
    # Fase 6/7
    res_g = load.run_gold(spark, cfg, pid, log)
    checks = validation.run_checks(spark, cfg, pid)
    utils.log_event(spark, cfg, pid, "PIPELINE", "PIPELINE_FINISHED")
    utils.flush_logs(cfg, log)
    return pid, inv, res_b, res_q, res_g, checks


if __name__ == "__main__":
    for s in cfg["databricks"]["schemas"].values():
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {s}")
    load.create_tables(spark, cfg, delta=False, log=lambda *_: None)
    expected = stage_raw()

    pid, inv, rb, rq, rg, checks = run_pipeline("1")
    print("\n--- Inventario ---")
    for r in inv:
        print(f"{r['service_type']:12} {r['file_name']:38} {r['read_status']:22} {r['recovery_category']:36} filas={r['record_count']} etapa={r['failure_stage']}")
    print("\n--- Bronze ---");  [print(x) for x in rb]
    print("\n--- Calidad ---"); [print(x) for x in rq]
    print("\n--- Gold ---");    [print(x) for x in rg]
    print("\n--- Controles ---"); [print(c["check_id"], c["passed"], c["check_name"]) for c in checks]

    T = lambda l, n: utils.tbl(cfg, l, n)  # noqa: E731
    print("\n--- Rechazos por regla (yellow 2023-01) vs sembrados ---")
    spark.sql(f"""SELECT rejection_rule, count(DISTINCT trip_id, record_occurrence) registros, count(*) filas
                  FROM {T('quarantine','quality_rejected_records')} WHERE service_type='yellow' AND year=2023 AND month=1
                  GROUP BY 1 ORDER BY 1""").show(truncate=False)
    print("esperado:", expected["yellow-2023-01"])
    got = {(r["service_type"], r["year"], r["month"]): r for r in spark.table(T("audit", "quality_metrics_summary")).collect()}
    for key, e in expected.items():
        s, y, m = key.split("-"); g = got.get((s, int(y), int(m)))
        sembrados = e.get("dup", 0) + sum(v for k, v in e.items() if k.startswith("R"))
        print(f"{key}: sembrados={sembrados} rechazados={g['rejected_records'] if g else '-'} total={e['total']} "
              f"-> {'COINCIDE' if (g and g['rejected_records'] == sembrados) or (not g and e['total'] == 0) else 'DIFERENTE'}")
    print("\n--- Consultas obligatorias ---")
    spark.sql(f"""SELECT service_type, COUNT(*) AS total_trips, SUM(total_amount) AS total_revenue
                  FROM {T('gold','gold_trips_clean')} GROUP BY service_type ORDER BY total_revenue DESC""").show()
    spark.sql(f"""SELECT service_type, year, month, total_records, valid_records, rejected_records, quality_percentage
                  FROM {T('audit','quality_metrics_summary')} ORDER BY year, month, service_type""").show()
    spark.sql(f"""SELECT pickup_location_id, dropoff_location_id, COUNT(*) AS total_trips, SUM(total_amount) AS total_revenue,
                  AVG(trip_duration_minutes) AS avg_duration FROM {T('gold','gold_trips_clean')}
                  GROUP BY pickup_location_id, dropoff_location_id ORDER BY total_revenue DESC LIMIT 5""").show()
    spark.sql(f"SELECT * FROM {T('quarantine','quarantine_files')}").select(
        "file_name", "recovery_category", "failure_stage", "recovered_columns").show(truncate=60)

    pid2, inv2, rb2, rq2, rg2, checks2 = run_pipeline("2 (idempotencia)")
    print([x["status"] for x in rb2]); print([x["status"] for x in rq2]); print(rg2)
    print([(c["check_id"], c["passed"]) for c in checks2])
    print(next(c for c in checks2 if c["check_id"] == "C9")["detail"])
    for t in [("quarantine", "quality_rejected_records"), ("quarantine", "quarantine_files"), ("gold", "gold_trips_clean"),
              ("audit", "quality_metrics_summary"), ("audit", "quality_metrics_history"), ("audit", "audit_file_inventory")]:
        print(t, spark.table(T(*t)).count())
