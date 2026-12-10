# Evidencias de ejecución

Notebooks ejecutados en Databricks Free Edition el 10/12/2026, exportados con sus salidas, y capturas del Job.

## Corridas

| Carpeta / archivos | Corrida | process_id | Qué muestra |
|---|---|---|---|
| `evidencias/corrida1_green/` | Manual, solo green 2023-01 a 06 + `bad_data` | `run_20261210T094901Z_1012fa5a` | Primera carga: inventario de los 9 `bad_data` (7 no recuperables), diagnóstico de green 2023-01, 13/13 controles |
| `evidencias/yellow/` | Manual, entra yellow (8 meses); green sale `SIN_CAMBIOS` | `run_20261210T113837Z_b5c0830f` | 25 890 876 registros nuevos, `Airport_fee` renombrada, tipos distintos por año, R10 = 12 949 duplicados, 13/13 controles |
| `evidencias/fhvhv/06_validacion_fhvhv.ipynb` | Job, entra fhvhv 2023-01; green y yellow salen `SIN_CAMBIOS` | `job_642521289697514` | 13/13 controles; C9 compara 14 particiones (`IDEMPOTENTE: true`); 44 220 834 viajes en gold |

## Capturas (`evidencias/capturas/`)

| Archivo | Qué muestra |
|---|---|
| `merge_forzado_0_0_0.png` | `MERGE` forzado sobre green (`forzar_recalculo = true`): 0 insertados, 0 actualizados, 0 borrados |
| `job_corrida_green.png` | Job con green: 7 tareas en verde (5 min 34 s) |
| `job_forzar_error_fallido.png` | Job con `forzar_error = true`: validacion falla en el intento y en el reintento; reporte se omite |
| `job_repair_run_ok.png` | *Repair run* de la misma ejecución con `forzar_error = false`: todo en verde |
| `job_corrida_fhvhv.png` | Job que incorpora fhvhv 2023-01: 7 tareas en verde (13 min 9 s) |

## Cifras finales (notebook 05, celda 9, Job `job_642521289697514`)

| Servicio | Leídos | Válidos | Rechazados | % calidad | Ingreso en gold (USD) |
|---|---|---|---|---|---|
| yellow | 25 890 876 | 25 374 842 | 516 034 | 98,01 % | 589 544 084,12 |
| fhvhv | 18 479 031 | 18 462 183 | 16 848 | 99,91 % | 451 237 475,05 |
| green | 405 180 | 383 809 | 21 371 | 94,73 % | 8 752 785,68 |
| **Total** | **44 775 087** | **44 220 834** | **554 253** | **98,76 %** | **1 049 534 344,85** |

## Dónde están los CSV de las consultas obligatorias

El notebook 04 (celda 14) guarda las tres consultas del enunciado como CSV en el Volume
`/Volumes/grupo2_etl/audit/logs/evidencias/<process_id>/` (`q1_ingresos_por_servicio`, `q2_metricas_calidad`, `q3_top20_origen_destino`).
Los resultados también se ven en las salidas de `evidencias/yellow/04_carga_base_datos_yellow.ipynb`.

## Notas sobre las salidas de yellow

- `01_extraccion_yellow.ipynb`, celda 2: muestra `Pipeline bloqueado por run_20261210T113837Z_b5c0830f`. La celda se volvió a ejecutar después de terminar el notebook y el bloqueo rechazó, correctamente, un segundo proceso mientras el primero seguía abierto. El `process_id` de la corrida es `run_20261210T113837Z_b5c0830f`, como muestran las celdas 2 de los notebooks 03 a 06.
- `04_carga_base_datos_yellow.ipynb`, celda 4: imprime `true`. Es una verificación de que el widget `forzar_recalculo` estaba activo; por eso el `MERGE` de green se ejecutó igual y dio 0 / 0 / 0, la prueba de idempotencia del `MERGE`.