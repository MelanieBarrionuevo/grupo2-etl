"""
Ejecuta los notebooks 01-06 en local, celda por celda, con dbutils/display simulados.
Las celdas que solo existen en Databricks (descarga por internet, DESCRIBE DETAIL/HISTORY,
GRANT) se saltan y se informan. Uso: python tests/run_notebooks_local.py <trabajo> <bad_data>
"""
import json, os, sys, traceback
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tests"))
import local_run as L  # noqa: E402  (crea Spark y aplica reemplazos)

SKIP = ("download_all", "DESCRIBE DETAIL", "DESCRIBE HISTORY", "GRANT ")


class Widgets:
    def __init__(self, vals): self.v = dict(vals)
    def text(self, k, d="", *_): self.v.setdefault(k, d)
    def dropdown(self, k, d, *_): self.v.setdefault(k, d)
    def get(self, k): return self.v.get(k, "")


def display(df):
    try:
        df.show(8, truncate=60)
    except AttributeError:
        print(df)


def run(nb, widgets):
    path = os.path.join(ROOT, "notebooks", nb)
    cells = [c for c in json.load(open(path))["cells"] if c["cell_type"] == "code"]
    ns = {"spark": L.spark, "display": display, "dbutils": type("D", (), {"widgets": Widgets(widgets)})()}
    os.chdir(os.path.join(ROOT, "notebooks"))
    print(f"\n########## {nb} ##########")
    for i, c in enumerate(cells, 1):
        src = "".join(c["source"])
        if any(s in src for s in SKIP):
            print(f"[celda {i}] SALTADA (solo Databricks)"); continue
        try:
            exec(compile(src, f"{nb}#{i}", "exec"), ns)
        except Exception:
            print(f"[celda {i}] ERROR"); traceback.print_exc(limit=3); return False
        if i == 1:
            L.apply_patches(ns["cfg"])
    return True


if __name__ == "__main__":
    for s in L.cfg["databricks"]["schemas"].values():
        L.spark.sql(f"CREATE DATABASE IF NOT EXISTS {s}")
    L.load.create_tables(L.spark, L.cfg, delta=False, log=lambda *_: None)
    L.stage_raw()
    ok = True
    cfg_path = os.path.join(ROOT, "config", "etl_config.yaml")
    original = open(cfg_path, encoding="utf-8").read()
    # 1 normal · 2 repetición · 3 regla cambiada · 4 regla devuelta · 5 archivo viejo CORREGIDO + mes ATRASADO
    try:
      for rnd, speed in ((1, None), (2, None), (3, 12.5), (4, None), (5, None)):
        if rnd == 5:
            import pyarrow.parquet as pq, shutil as sh
            raw = L.utils.volume_path(L.cfg, "raw_files")
            f = f"{raw}/yellow/year=2020/month=01/yellow_tripdata_2020-01.parquet"
            t = pq.read_table(f); pq.write_table(t.slice(0, t.num_rows - 7), f)        # la fuente "corrige" el archivo
            dst = f"{raw}/green/year=2022/month=12/green_tripdata_2022-12.parquet"     # llega tarde un mes anterior
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            sh.copyfile(f"{raw}/green/year=2023/month=01/green_tripdata_2023-01.parquet", dst)
        txt = original if speed is None else original.replace("max_speed_mph: 100", f"max_speed_mph: {speed}")
        open(cfg_path, "w", encoding="utf-8").write(txt)
        print(f"\n================ RONDA {rnd} (max_speed_mph={speed or 100}) ================")
        for nb in ["01_extraccion.ipynb", "01b_perfilado.ipynb", "02_diagnostico_reconstruccion.ipynb", "03_transformacion_validacion.ipynb",
                   "04_carga_base_datos.ipynb", "06_validacion.ipynb", "05_reporte_calidad_conclusiones.ipynb"]:
            ok &= run(nb, {"process_id": ""})
    finally:
        open(cfg_path, "w", encoding="utf-8").write(original)
    print("\nRESULTADO:", "TODOS LOS NOTEBOOKS OK" if ok else "HAY ERRORES")
