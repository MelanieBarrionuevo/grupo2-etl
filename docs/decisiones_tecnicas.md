# Decisiones técnicas (base del documento técnico)

**Qué se decidió, por qué y qué alternativa se descartó**. Se agregan además los hallazgos que cambiaron el diseño.

## 1. Hallazgos verificados con los archivos reales de `bad_data` (commit `c2530e4`)

Probado con Spark 3.5.3 leyendo cada archivo por separado:

| Archivo | Etapa en la que falla | Causa raíz | Categoría |
|---|---|---|---|
| ARROW-GH-41317, ARROW-GH-41321 | `READ_SCHEMA` (footer) | `Illegal Parquet type: INT32 (TIME(MILLIS,true))` | NOT_RECOVERABLE_UNSUPPORTED_FORMAT |
| PARQUET-1481 | `COUNT` | `TProtocolException: Required field 'type' was not present` | NOT_RECOVERABLE_CORRUPT_METADATA |
| ARROW-RS-GH-6229-LEVELS | `FULL_SCAN` | `Expected 1 values in column chunk … but got 21` | NOT_RECOVERABLE_CORRUPT_METADATA |
| ARROW-GH-47662 | `FULL_SCAN` | `ParquetDecodingException: Failed to read 4 bytes` | NOT_RECOVERABLE_CORRUPT_METADATA |
| ARROW-RS-GH-11261-FLBA-DICT | `FULL_SCAN` | `UnsupportedOperationException` | NOT_RECOVERABLE_UNSUPPORTED_FORMAT |
| ARROW-RS-GH-6229-DICTHEADER | `COUNT` = 0 | 0 filas | NOT_RECOVERABLE_EMPTY_FILE |
| ARROW-GH-43605, ARROW-GH-45185 | — | Spark los lee completos | RECUPERABLE_SCHEMA_MISMATCH (legibles, pero no son viajes: no entran a bronze) |

**Consecuencias para el diseño:**

1. **`count()` no basta.** En la prueba local, `count()` detectó 3 de los 6 archivos ilegibles; en Databricks, solo 3 de los 7 (sección 1b). Los demás fallan recién al decodificar las columnas. Por eso el inventario hace un escaneo completo con `max(xxhash64(todas las columnas))`. Se usa `max` y no `sum` porque `sum` desborda en modo ANSI (error 9 del taller).
2. **`ignoreCorruptFiles` queda en `false`.** Con `true`, Spark saltaría esos archivos sin avisar.
3. **Aviso para el informe:** que Spark lea un archivo "sin error" no garantiza que el dato sea correcto. ARROW-GH-47662 tiene nulos en una columna obligatoria; otros lectores lo rechazan.
4. El clasificador usa la **etapa** y la **causa raíz** del mensaje, y guarda el texto completo como evidencia. En Databricks (Photon/Spark 4) los mensajes pueden variar: si algún archivo cae en otra categoría, el registro permite justificarlo.

## 1b. Resultado real en Databricks Free Edition (serverless)

Inventario del notebook 01 (celda 5), mismo commit de `bad_data`:

| Archivo | Etapa en la que falla | Categoría |
|---|---|---|
| ARROW-GH-41317, ARROW-GH-41321 | `READ_SCHEMA` | NOT_RECOVERABLE_UNSUPPORTED_FORMAT |
| ARROW-RS-GH-6229-DICTHEADER | `COUNT` = 0 | NOT_RECOVERABLE_EMPTY_FILE |
| ARROW-GH-45185, ARROW-GH-47662, ARROW-RS-GH-6229-LEVELS, PARQUET-1481 | `FULL_SCAN` | NOT_RECOVERABLE_CORRUPT_METADATA |
| ARROW-GH-43605, ARROW-RS-GH-11261-FLBA-DICT | — (se leen completos) | RECUPERABLE_SCHEMA_MISMATCH (no son viajes: cuarentena, no entran a bronze) |
| green 2023-01 | — | RECUPERABLE_TYPE_CASTING (68 211 filas) |
| green 2023-02 | — | OK (64 809 filas) |

**Diferencias con la prueba local (Spark 3.5):** el total es el mismo (7 no recuperables, 2 legibles), pero cambian 3 archivos: PARQUET-1481 pasa el `count()`, ARROW-GH-45185 falla y FLBA-DICT se lee. Conclusión: *dañado* depende del lector y de su versión, por eso se guarda la excepción completa como evidencia.

- En Databricks, `count()` detecta solo **3 de los 7** no recuperables: el escaneo completo es obligatorio.
- `spark.sql.files.ignoreCorruptFiles` no se puede fijar en serverless (`CONFIG_NOT_AVAILABLE`), pero su valor por defecto es `false`, que es el correcto.
- Ningún archivo cayó en `PARTIALLY_RECOVERABLE`: al fallar el escaneo se prueba columna por columna, y en estos archivos no hubo ninguna columna legible. La categoría está implementada (se guardan las columnas legibles en `quarantine/files/recovered`), pero `bad_data` no tiene un caso que la active.
- **green 2023-01 cambia de tipos dentro del mismo año.** Comparando los footers mes a mes: `passenger_count`, `RatecodeID`, `payment_type` y `trip_type` vienen como `double` (febrero a junio: `bigint`); `VendorID`, `PULocationID` y `DOLocationID` como `bigint` (resto: `int`); `ehail_fee` como `int` (resto: `double`). Por eso la lectura conjunta de green con `mergeSchema` falla con `CANNOT_MERGE_INCOMPATIBLE_DATA_TYPE` (notebook 01, celda 9) y el archivo queda como `RECUPERABLE_TYPE_CASTING`: la reconstrucción con `try_cast` lo normaliza sin perder registros.
- **yellow cambia de esquema entre años (corrida de yellow, 8 meses).** 2023-02 a 2023-04 traen `airport_fee` renombrada como `Airport_fee` (`RECUPERABLE_SCHEMA_MISMATCH`, se resuelve con el alias del contrato). 2020-01 trae `airport_fee` como `int` y, como 2021-01 a 2023-01, `passenger_count` y `RatecodeID` como `double` (`RECUPERABLE_TYPE_CASTING`). `airport_fee` llega 100 % nula en 2020-01 y casi toda nula en 2021-01 porque TLC empezó a cobrarla en 2021. Hubo 0 errores de conversión en los 25,9 M de filas.
- **fhvhv 2023-01 (corrida del Job).** 18 479 031 registros, 99,91 % válidos; se carga con la fórmula del enunciado para `total_amount`.
- Los dos archivos legibles quedan con la categoría técnica `RECUPERABLE_SCHEMA_MISMATCH` (Spark sí los puede leer), pero su acción recomendada en `quarantine_files` es propia: no se cargan porque no pertenecen al dominio de viajes.

## 2. Correcciones respecto del diseño inicial

| Nota original | Problema detectado | Cambio |
|---|---|---|
| Bronze con `MERGE` por `trip_id` | Los duplicados técnicos tienen el **mismo** `trip_id`, así que un MERGE en bronze los colapsaría antes de poder detectarlos y contarlos. La conciliación `bronze = válidos + rechazados` quedaría falsa. | Bronze usa `replaceWhere` por partición y se salta por SHA-256 del archivo (`OMITIDO_YA_INGERIDO`, como en el taller). El MERGE por `trip_id` queda solo en gold. |
| `quality_metrics_summary` append-only | Después de 2 ejecuciones, la consulta obligatoria 2 mostraría cada mes duplicado. | `quality_metrics_summary` hace MERGE por servicio/año/mes (estado vigente, con `CHECK` de conciliación). El historial va a `quality_metrics_history` (append-only). |
| "Auditoría: una fila por `process_id`" | Con `appendOnly` no se puede actualizar el estado de una fila. | `etl_run_log` guarda un **evento por fila** (STARTED, BRONZE_FILE, SILVER_PARTITION, FINISHED…). |
| Leer la carpeta completa falla por tipos | Sin `mergeSchema`, Spark **no falla**: toma el esquema de un archivo y un `count()` "funciona" (verificado). | La lectura de carpetas usa `mergeSchema=true`: compara los footers (barato) y el conflicto queda registrado. |
| Commit `0e00127…` de parquet-testing | No se pudo verificar el hash completo. | Se fija `c2530e407a50ccd9ccefa7292d45c88582c48865` (verificado, 9 archivos en `bad_data/`). Si ustedes usaron otro, cámbienlo en la config. |

## 2b. Perfilado, línea base y correcciones encontradas al agregarlo

- **Perfilado de raw (notebook 01b).** Perfil por columna del Parquet crudo en `audit.raw_profile_columns` y línea base de rechazos en `audit.quality_baseline`. Las condiciones de las reglas se escriben dos veces (JSON y `src/profiling.py`); el control C11 exige que coincidan.
- **Columnas que se descartaban sin rastro.** fhvhv `originating_base_num`, `request_datetime`, `on_scene_datetime`, los cinco indicadores `shared_*`/`access_a_ride_flag`/`wav_*` y green `ehail_fee` no pasaban al canónico. Ahora todas las columnas documentadas entran como `service_extra`; solo se descartan las no documentadas, que quedan listadas en el inventario.
- **`trip_id` y errores de conversión.** El hash incluye la lista de columnas con error: un NULL de origen y un NULL por error de conversión ya no se tratan como el mismo viaje.
- **Rechazos de versiones anteriores de las reglas.** `quality_rejected_records` guarda `rules_fingerprint`; la conciliación, los agregados y los controles usan solo los rechazos del archivo vigente y de las reglas vigentes. Antes, cambiar una regla y volverla atrás dejaba rechazos viejos que rompían la conciliación.
- **Silver al volver a una regla anterior.** Se omite una partición solo si su ÚLTIMO procesamiento usó el mismo archivo y las mismas reglas (antes bastaba con haberlo usado alguna vez).
- **C9 (idempotencia).** Compara solo particiones con el mismo archivo y las mismas reglas que una ejecución anterior: agregar meses o cambiar reglas cambia el resultado a propósito.
- Probado en local en 4 rondas: normal, repetición, `max_speed_mph` cambiado y devuelto. En la ronda 3 el MERGE sacó de gold los viajes que dejaron de ser válidos; en la 4 volvieron. Los 11 controles pasaron en todas.

## 2c. Marca de agua combinada con manifiesto de huellas

- **Problema de una marca de agua sola (por fecha):** un mes corregido por la fuente o un mes que llega tarde queda "detrás de la marca" y nunca se vuelve a cargar.
- **Solución:** marca de agua (`audit.etl_watermark`) + manifiesto por partición (`audit.partition_manifest`: ruta, tamaño, fecha de modificación y SHA-256). Decisiones: `SIN_CAMBIOS`, `NUEVA`, `ATRASADA`, `CORREGIDA`.
- **Escalabilidad:** los archivos detrás de la marca sin cambios de tamaño ni fecha no se releen ni se vuelven a hashear (se reutiliza su inventario). Gold hace MERGE solo de las particiones pendientes.
- **Seguridad:** la marca avanza solo en 06 y solo si pasan los 13 controles; C12 exige que no quede nada pendiente. El historial queda en `audit.etl_watermark_history`.
- **C8 cambió de sentido:** verifica que el pipeline no modifique raw durante la ejecución. Un archivo que la fuente corrige entre ejecuciones se detecta como `CORREGIDA`.
- **Alternativas descartadas:** ventana de reproceso (pierde correcciones más viejas que la ventana y recalcula lo que no cambió); marca por fecha de llegada (reprocesa archivos vueltos a subir sin cambios); Auto Loader (no detecta archivos reemplazados con el mismo nombre sin configuración adicional, y es otra pieza que explicar).
- **Error encontrado en la prueba local:** el perfilado identificaba un archivo ya hecho solo por su huella; un mismo contenido copiado en otra partición se saltaba y quedaba sin línea base. C11 lo detectó. Ahora la clave es partición + huella.

## 2d. Lo incorporado de las presentaciones del curso

- **Join seguro (Transformación, "Joins sin multiplicar ventas").** `gold.dim_zone` sale del *Taxi Zone Lookup* de TLC, leído con esquema explícito. Antes de unir se verifica que `LocationID` sea único: si una zona estuviera repetida, cada viaje de esa zona se contaría dos veces sin dar error. Se usa `left join` para conservar los viajes de zonas sin catálogo; esas zonas se reportan como huérfanas (en los datos reales, 264 y 265 son "Unknown"). Pares, viajes e ingreso deben ser iguales antes y después, o el proceso se detiene.
- **Conciliación de montos (Transformación, "compara filas y montos").** Además de las filas, `total_amount` de bronze = válidos + rechazados por partición (C3), y la suma de los agregados de gold = el detalle (C13).
- **No incorporado (se menciona en el informe):**
  - duplicado de clave con campos distintos: TLC no tiene clave de negocio ni campo de vigencia, así que no hay regla de precedencia segura;
  - bajas de archivos;
  - reporte JSON por corrida: la bitácora en tablas ya cubre ese papel.
- **Privacidad:** el dataset no tiene datos personales (zonas, horas e importes); no hay credenciales en el repositorio ni en los logs.
- **Granularidad declarada:** `gold_trips_clean` tiene una fila por viaje; `gold_daily_revenue`, una por servicio y día; `gold_location_performance`, una por servicio y par origen–destino; `dim_zone`, una por `LocationID`.

## 3. Decisiones de negocio (validar con el docente las marcadas)

| Decisión | Elegida | Alternativa descartada y motivo | Estado |
|---|---|---|---|
| `total_amount` de fhvhv | Fórmula del enunciado (matriz de homologación, Fase 2): `base_passenger_fare + tolls + sales_tax` | `comparable` (base + peajes + bcf + impuesto + congestión + aeropuerto + propina): sumaría los mismos conceptos que el `total_amount` de yellow/green. Queda como opción en `homologation.fhvhv_total_amount`. **Limitación para el informe:** con la fórmula del enunciado, el ingreso de fhvhv no incluye propina ni recargos, así que la consulta 1 lo subestima frente a yellow/green. | Se sigue el enunciado |
| Fecha fuera de la partición | Rechazo `R04` | Aceptar: el archivo de enero traería viajes de 2008 o diciembre y los totales mensuales se distorsionarían. | Validar |
| Montos negativos | Rechazo `R07` (lo pide el enunciado) | Tratarlos como devolución: son anulaciones (`payment_type` 4/6), no ventas. | — |
| Sospechoso frente a rechazado | Fórmula del enunciado como bandera sobre **todos** los registros. Lo que el enunciado manda rechazar se rechaza. | Rechazar todo lo sospechoso: se perderían viajes reales largos o con propina alta. | — |
| Duración | Rechazo si es ≤ 0 o > 24 h; sospechoso si > 8 h | — | Umbrales en la config |
| Velocidad | Rechazo si > 100 mph (umbral del enunciado) | — | — |
| Duplicado técnico | Mismas columnas de negocio dentro del mismo archivo; se conserva la 1.ª ocurrencia y las copias van a cuarentena con `R10` | Duplicados entre archivos: no pueden existir porque `R04` obliga a que cada viaje esté en su mes. | Supuesto: dos viajes distintos con **todos** los campos idénticos se consideran el mismo |
| Una copia duplicada | Se rechaza **solo** como duplicado; sus otros problemas ya quedan en la ocurrencia 1 | — | — |
| Timestamps | Hora local de NY sin zona; sesión en UTC | Sesión en America/New_York: el cambio de horario desplazaría o anularía horas. | — |
| Rechazos en `gold_daily_revenue` | `FULL OUTER JOIN` entre viajes válidos y rechazos por día: los días con solo rechazos (p. ej. viajes de 2008 en el archivo de 2023-01) aparecen con `total_trips = 0`, y los rechazos sin fecha válida, con `trip_date = NULL`. C13 exige que la suma diaria de rechazos = rechazos vigentes. | `LEFT JOIN` (versión anterior): perdía en silencio esos rechazos y el resumen diario no cuadraba con `quality_metrics_summary`. | — |
| `vendor_id` | Texto (fhvhv usa la licencia `HV000x`) | Entero: fhvhv no tiene `VendorID` numérico. | — |

## 4. Idempotencia por capa

| Capa | Mecanismo | Evidencia en la 2.ª ejecución |
|---|---|---|
| raw | Salta los archivos existentes; descarga atómica; SHA-256 | `SKIPPED_EXISTS`; control C8 |
| bronze | SHA-256 del archivo + `replaceWhere` de la partición | `OMITIDO_YA_INGERIDO` |
| silver | Huella de reglas + config + canónico; si no cambia, se omite | `OMITIDO_SIN_CAMBIOS` (`forzar_recalculo` para recalcular) |
| rechazos | Anti-join por (trip_id, ocurrencia, regla, columna, huella del archivo) | Sin filas nuevas |
| métricas | MERGE por servicio/año/mes | Las mismas filas |
| gold | MERGE por `trip_id` + `row_hash` | 0 insertados / 0 actualizados / 0 borrados |
| total | Foto por ejecución (`audit.run_snapshot`) | C9 `IDEMPOTENTE: true` |

## 5. Optimización Spark (son 9; el enunciado pide 5)

1. **Esquema controlado:** esquema esperado por servicio y lectura archivo por archivo, sin `mergeSchema` en la carga.
2. **Lectura selectiva:** `reconstruct()` proyecta solo las columnas esperadas (`ReadSchema` en el `explain`).
3. **Predicate pushdown:** `PushedFilters` en el `explain` sobre el Parquet de raw.
4. **Partition pruning:** todas las tablas grandes están particionadas por `service_type/year/month` y el MERGE lleva la partición en la condición (`PartitionFilters`).
5. **Archivos pequeños:** `OPTIMIZE … ZORDER BY (pickup_location_id, dropoff_location_id)`.
6. **Escritura particionada:** `PARTITIONED BY` en bronze, silver, rechazos y gold.
7. **Control de archivos de salida:** `repartition(n)` en el export Parquet.
8. **Sin `cache()` (serverless):** staging Delta `silver.trips_evaluated`, que lee bronze una vez por partición.
9. **`explain(mode="formatted")`** en los notebooks 01, 02 y 04.

## 6. Limitaciones

**Free Edition:**

- Solo cómputo serverless: no hay `cache()`, RDD ni `sparkContext`.
- 8 GB por notebook y cuota diaria.
- Internet restringido.
- No hay PostgreSQL, por eso la base consultable es Delta.

**Delta OSS / Unity Catalog:**

- La PK es informativa: la unicidad la garantiza el MERGE y la verifica el control C6.
- No hay transacciones que abarquen varias tablas: el orden de escritura y la conciliación evitan estados a medias.

**Prueba local:**

- La lógica completa se probó con Spark 3.5.3 sin Delta (Maven no estaba disponible), con los 9 `bad_data` reales y TLC sintético.
- **Se probaron en local:** inventario, clasificación, reconstrucción, reglas, conciliación, idempotencia, los 13 controles y los notebooks 01 a 06 de punta a punta, en 5 rondas (00_setup no, porque es todo DDL de Delta y UC).
- **No se probaron (son exclusivos de Delta/Databricks):** `replaceWhere`, MERGE (incluido `WHEN NOT MATCHED BY SOURCE`), `appendOnly`, `CHECK`, `GRANT`, `OPTIMIZE`, `DESCRIBE HISTORY` y el bloqueo con MERGE. **La primera ejecución de `00_setup` y de 01→06 en Databricks es la prueba real.**

**Cobertura del inventario:** los archivos TLC no se escanean completos en el inventario (costaría cuota). Si uno tiene páginas dañadas, el fallo aparece al cargar bronze y va a cuarentena con `failure_stage = BRONZE`.