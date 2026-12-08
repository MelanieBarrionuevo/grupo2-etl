"""
Genera archivos Parquet PEQUEÑOS con los esquemas de NYC TLC para probar el pipeline sin
descargar gigabytes. Cada archivo trae problemas sembrados a propósito, con conteos conocidos,
para comprobar que reglas, conciliación y clasificación dan exactamente lo esperado.

NO reemplaza a los datos reales: solo valida la lógica antes de gastar cuota en Databricks.
Uso: python tests/make_synthetic_tlc.py <carpeta_raw>
"""
import datetime as dt
import json
import os
import random
import sys

import pyarrow as pa
import pyarrow.parquet as pq

random.seed(42)
N = 400


def ts(y, m, d, h, mi):
    return dt.datetime(y, m, d, h, mi)


def base_trip(y, m, i):
    p = ts(y, m, 1 + i % 27, (i * 7) % 24, (i * 13) % 60)
    dur = 5 + (i % 40)
    dist = round(0.1 + dur * 0.2, 2)          # ≈ 12 mph: velocidad realista
    fare = round(3 + dist * 2.5, 2)
    tip = round(fare * 0.15, 2)
    return p, p + dt.timedelta(minutes=dur), dist, fare, tip


def yellow_rows(y, m, seed_issues=True):
    rows = []
    for i in range(N):
        p, d, dist, fare, tip = base_trip(y, m, i)
        rows.append(dict(VendorID=1 + i % 2, tpep_pickup_datetime=p, tpep_dropoff_datetime=d, passenger_count=float(1 + i % 3),
                         trip_distance=dist, RatecodeID=1.0, store_and_fwd_flag="N", PULocationID=1 + i % 263,
                         DOLocationID=1 + (i * 3) % 263, payment_type=1, fare_amount=fare, extra=0.5, mta_tax=0.5,
                         tip_amount=tip, tolls_amount=0.0, improvement_surcharge=1.0,
                         total_amount=round(fare + 0.5 + 0.5 + tip + 1.0 + 2.5, 2), congestion_surcharge=2.5, airport_fee=0.0))
    expected = {"dup": 0, "R01": 0, "R03": 0, "R04": 0, "R05": 0, "R06": 0, "R07": 0, "R08": 0, "R09": 0}
    if seed_issues:
        rows[0]["fare_amount"] = -5.0; rows[0]["total_amount"] = -1.0;           expected["R07"] += 1  # 2 filas de rechazo, 1 registro
        rows[1]["trip_distance"] = 0.0;                                          expected["R08"] += 1
        rows[2]["tpep_pickup_datetime"] = None;                                  expected["R01"] += 1
        rows[3]["tpep_pickup_datetime"] = ts(2008, 12, 31, 23, 0)
        rows[3]["tpep_dropoff_datetime"] = ts(2008, 12, 31, 23, 20);             expected["R04"] += 1
        rows[4]["tpep_dropoff_datetime"] = rows[4]["tpep_pickup_datetime"] - dt.timedelta(minutes=3); expected["R05"] += 1
        rows[5]["tpep_dropoff_datetime"] = rows[5]["tpep_pickup_datetime"] + dt.timedelta(hours=30);  expected["R06"] += 1
        rows[6]["trip_distance"] = 5000.0;                                       expected["R09"] += 1
        rows[7]["tip_amount"] = rows[7]["fare_amount"] * 3                     # sospechoso, válido
        rows[8]["total_amount"] = 0.0                                          # sospechoso, válido
        rows.extend([dict(rows[20]), dict(rows[21]), dict(rows[21])]);         expected["dup"] += 3
    return rows, expected


def write(rows, path, schema):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)


Y_SCHEMA = pa.schema([("VendorID", pa.int64()), ("tpep_pickup_datetime", pa.timestamp("us")),
                      ("tpep_dropoff_datetime", pa.timestamp("us")), ("passenger_count", pa.float64()),
                      ("trip_distance", pa.float64()), ("RatecodeID", pa.float64()), ("store_and_fwd_flag", pa.string()),
                      ("PULocationID", pa.int64()), ("DOLocationID", pa.int64()), ("payment_type", pa.int64()),
                      ("fare_amount", pa.float64()), ("extra", pa.float64()), ("mta_tax", pa.float64()),
                      ("tip_amount", pa.float64()), ("tolls_amount", pa.float64()), ("improvement_surcharge", pa.float64()),
                      ("total_amount", pa.float64()), ("congestion_surcharge", pa.float64()), ("airport_fee", pa.float64())])


def main(raw):
    exp = {}
    # yellow 2023-01: problemas de negocio sembrados
    r, e = yellow_rows(2023, 1); write(r, f"{raw}/yellow/year=2023/month=01/yellow_tripdata_2023-01.parquet", Y_SCHEMA); exp["yellow-2023-01"] = {**e, "total": len(r)}
    # yellow 2023-02: 'Airport_fee' con mayúscula + columna no documentada -> RECUPERABLE_SCHEMA_MISMATCH
    r, e = yellow_rows(2023, 2, seed_issues=False)
    for x in r:
        x["Airport_fee"] = x.pop("airport_fee"); x["undocumented_col"] = "x"
    sch = pa.schema([f if f.name != "airport_fee" else pa.field("Airport_fee", pa.float64()) for f in Y_SCHEMA] + [("undocumented_col", pa.string())])
    write(r, f"{raw}/yellow/year=2023/month=02/yellow_tripdata_2023-02.parquet", sch); exp["yellow-2023-02"] = {**e, "total": len(r)}
    # yellow 2020-01: sin airport_fee (MISSING_COLUMNS) y passenger_count como texto con basura (TYPE_CASTING -> R02)
    r, e = yellow_rows(2020, 1, seed_issues=False)
    for i, x in enumerate(r):
        x.pop("airport_fee"); x["passenger_count"] = "abc" if i < 4 else str(int(x["passenger_count"]))
    sch = pa.schema([f if f.name != "passenger_count" else pa.field("passenger_count", pa.string()) for f in Y_SCHEMA if f.name != "airport_fee"])
    write(r, f"{raw}/yellow/year=2020/month=01/yellow_tripdata_2020-01.parquet", sch); exp["yellow-2020-01"] = {**e, "R02": 4, "total": len(r)}
    # green 2023-01: ehail_fee sin tipo (todo nulo), payment_type/trip_type double
    g = []
    for i in range(N):
        p, d, dist, fare, tip = base_trip(2023, 1, i)
        g.append(dict(VendorID=2, lpep_pickup_datetime=p, lpep_dropoff_datetime=d, store_and_fwd_flag="N", RatecodeID=1.0,
                      PULocationID=1 + i % 263, DOLocationID=1 + (i * 5) % 263, passenger_count=1.0, trip_distance=dist,
                      fare_amount=fare, extra=1.0, mta_tax=0.5, tip_amount=tip, tolls_amount=0.0, ehail_fee=None,
                      improvement_surcharge=1.0, total_amount=round(fare + 1 + 0.5 + tip + 1, 2), payment_type=1.0,
                      trip_type=1.0, congestion_surcharge=0.0))
    g[0]["fare_amount"] = -2.0
    gs = pa.schema([("VendorID", pa.int64()), ("lpep_pickup_datetime", pa.timestamp("us")), ("lpep_dropoff_datetime", pa.timestamp("us")),
                    ("store_and_fwd_flag", pa.string()), ("RatecodeID", pa.float64()), ("PULocationID", pa.int64()),
                    ("DOLocationID", pa.int64()), ("passenger_count", pa.float64()), ("trip_distance", pa.float64()),
                    ("fare_amount", pa.float64()), ("extra", pa.float64()), ("mta_tax", pa.float64()), ("tip_amount", pa.float64()),
                    ("tolls_amount", pa.float64()), ("ehail_fee", pa.null()), ("improvement_surcharge", pa.float64()),
                    ("total_amount", pa.float64()), ("payment_type", pa.float64()), ("trip_type", pa.float64()),
                    ("congestion_surcharge", pa.float64())])
    write(g, f"{raw}/green/year=2023/month=01/green_tripdata_2023-01.parquet", gs); exp["green-2023-01"] = {"R07": 1, "total": N}
    # green 2023-02: archivo con 0 filas -> NOT_RECOVERABLE_EMPTY_FILE
    write([], f"{raw}/green/year=2023/month=02/green_tripdata_2023-02.parquet", gs); exp["green-2023-02"] = {"total": 0}
    # fhvhv 2023-01
    f = []
    for i in range(N):
        p, d, dist, fare, tip = base_trip(2023, 1, i)
        f.append(dict(hvfhs_license_num="HV0003" if i % 3 else "HV0005", dispatching_base_num="B03404", originating_base_num="B03404",
                      request_datetime=p - dt.timedelta(minutes=4), on_scene_datetime=p - dt.timedelta(minutes=1),
                      pickup_datetime=p, dropoff_datetime=d, PULocationID=1 + i % 263, DOLocationID=1 + (i * 7) % 263,
                      trip_miles=dist, trip_time=int((d - p).total_seconds()), base_passenger_fare=fare, tolls=0.0, bcf=0.5,
                      sales_tax=1.2, congestion_surcharge=2.75, airport_fee=0.0, tips=tip, driver_pay=fare * 0.7,
                      shared_request_flag="N", shared_match_flag="N", access_a_ride_flag=" ", wav_request_flag="N", wav_match_flag="N"))
    f[0]["base_passenger_fare"] = None
    fs = pa.schema([("hvfhs_license_num", pa.string()), ("dispatching_base_num", pa.string()), ("originating_base_num", pa.string()),
                    ("request_datetime", pa.timestamp("us")), ("on_scene_datetime", pa.timestamp("us")),
                    ("pickup_datetime", pa.timestamp("us")), ("dropoff_datetime", pa.timestamp("us")),
                    ("PULocationID", pa.int64()), ("DOLocationID", pa.int64()), ("trip_miles", pa.float64()),
                    ("trip_time", pa.int64()), ("base_passenger_fare", pa.float64()), ("tolls", pa.float64()),
                    ("bcf", pa.float64()), ("sales_tax", pa.float64()), ("congestion_surcharge", pa.float64()),
                    ("airport_fee", pa.float64()), ("tips", pa.float64()), ("driver_pay", pa.float64()),
                    ("shared_request_flag", pa.string()), ("shared_match_flag", pa.string()), ("access_a_ride_flag", pa.string()),
                    ("wav_request_flag", pa.string()), ("wav_match_flag", pa.string())])
    write(f, f"{raw}/fhvhv/year=2023/month=01/fhvhv_tripdata_2023-01.parquet", fs); exp["fhvhv-2023-01"] = {"R01": 1, "total": N}
    json.dump(exp, open(os.path.join(raw, "_expected.json"), "w"), indent=1)
    print(json.dumps(exp, indent=1))


if __name__ == "__main__":
    main(sys.argv[1])
