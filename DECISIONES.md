# Decisiones

Acá está lo que encontré en los archivos (Tarea 1), los mapeos que usa silver y cada decisión que tomé sin que el enunciado la indicara. Cada decisión tiene un código (B para bronze, S para silver, G para gold, R para reportes, E para ejecución) y el mismo código aparece en los comentarios del código, así se puede ir de un lado al otro.

Todos los números salen de correr el pipeline sobre los archivos completos que bajé del portal el 3 de diciembre de 2026.

## 1. Exploración de los archivos (Tarea 1)

Para mirar los archivos usé `src/exploracion.py` (se corre con `python -m src.exploracion`). Lee 1000 filas de cada archivo para ver columnas y formatos y después cuenta todas las filas por partes. Algunas cosas, como la relación entre la duración y las fechas, las revisé después sobre el archivo entero, porque con 1000 filas no se ven.

### Recorridos

| Aspecto | 2016 | 2019 | 2024 |
|---|---|---|---|
| Archivo dentro del ZIP | `recorridos-realizados-2016.csv` | `trips_2019.csv` | `badata_ecobici_recorridos_realizados_2024.csv` |
| Separador | `,` | `,` | `,` |
| Codificación | UTF-8 | UTF-8 | UTF-8 con BOM |
| Columnas | 15: `periodo`, `genero_usuario`, `fecha_origen_recorrido`, `id_estacion_origen`, `nombre_estacion_origen`, `long_estacion_origen`, `lat_estacion_origen`, `domicilio_estacion_origen`, `duracion_recorrido`, `fecha_destino_recorrido`, `id_estacion_destino`, `nombre_estacion_destino`, `long_estacion_destino`, `lat_estacion_destino`, `domicilio_estacion_destino` | 18: una primera columna sin nombre (pandas la llama `Unnamed: 0`, es un número de fila), `Id_recorrido`, `duracion_recorrido`, `fecha_origen_recorrido`, `id_estacion_origen`, `nombre_estacion_origen`, `direccion_estacion_origen`, `long_estacion_origen`, `lat_estacion_origen`, `fecha_destino_recorrido`, `id_estacion_destino`, `nombre_estacion_destino`, `direccion_estacion_destino`, `long_estacion_destino`, `lat_estacion_destino`, `id_usuario`, `modelo_bicicleta`, `género` | 17: las mismas que 2019 sin la columna sin nombre, con `id_recorrido` en minúscula y `genero` sin tilde |
| Formato de fecha y hora | `2016-01-01 02:21:41` | igual | igual |
| ¿Trae duración? ¿En qué unidad? | Sí, como texto de timedelta: `0 days 00:16:29.000000000`. No coincide con fin menos inicio (ver S3) | Sí, en segundos y con coma de miles: `2,814` son 2814 segundos. Coincide con fin menos inicio en el 100 % de las filas | Sí, en segundos enteros. Coincide con fin menos inicio salvo en 8 filas |
| ¿Trae id de usuario? | No | Sí, con sufijo: `6243BAEcobici` | Sí, escrito como decimal: `992557.0` |
| Id de viaje | No trae | `9379BAEcobici` | `20428222` |
| Id de estación | El número público de la estación (ver S2) | Id interno con sufijo: `5BAEcobici` | Id interno: `513` |
| Nombre de estación | `Pacífico`, con tildes | `005 - Plaza Italia` | `308 - SAN MARTIN II` |
| Cantidad total de filas | 596.807 | 6.217.004 | 3.559.284 |
| Otras cosas que vi | 93.555 viajes sin fecha de fin (15,7 %). La cantidad de viajes por mes es muy despareja: abril tiene 2.884 y octubre 111.182 | Los datos arrancan el 9 de febrero. 1.760 viajes sin estación de destino. Las coordenadas de destino están corridas una columna | 3.379 viajes sin fecha de fin. Un viaje repetido dos veces, idéntico. 37.618 viajes de 0 segundos |

### Usuarios

| Aspecto | 2016 | 2019 | 2024 |
|---|---|---|---|
| Archivo | `usuarios-ecobici-2016.csv` | `usuarios_ecobici_2019.csv` | `usuarios_ecobici_2024.csv` |
| Separador | `,` | `,` | `,` |
| Codificación | UTF-8 | UTF-8 | UTF-8 con BOM |
| Columnas | `id_usuario`, `genero_usuario`, `edad_usuario`, `fecha_alta`, `hora_alta` | igual, pero el id se llama `ID_usuario` | igual que 2016 |
| Formato de fecha y hora | `23-07-16` y `6:26:09 PM`: día-mes-año con año de dos cifras y reloj de 12 horas | `2019-12-31` y `10:46:10` | igual que 2019 |
| Valores de género | `M` (21.697), `F` (17.784) | `MALE`, `FEMALE`, `OTHER`, vacío (857) | `MALE`, `FEMALE`, `OTHER` |
| Edad | de 16 a 88 | 765 filas dicen `NA`; el resto va de 0 a 935 | de 4 a 2021 |
| Rango de ids | 223.858 a 336.107 | 42 a 628.357 | 1.083.538 a 1.280.619 |
| Cantidad total de filas | 39.481 | 83.600 | 197.077 |

## 2. Mapeos de silver

Todo lo que cambia entre años está en diccionarios al principio de `src/silver.py` (`MAPEO_VIAJES`, `MAPEO_USUARIOS`, `FORMATO_FECHA_VIAJES`, `FORMATO_ALTA`, `MAPEO_GENERO`). Para sumar un año nuevo debería alcanzar con agregar una entrada en cada uno.

### Viajes

| Columna canónica | 2016 | 2019 | 2024 |
|---|---|---|---|
| `id_viaje` | lo genero (S1) | `Id_recorrido` | `id_recorrido` |
| `fecha_hora_inicio` | `fecha_origen_recorrido` | `fecha_origen_recorrido` | `fecha_origen_recorrido` |
| `fecha_hora_fin` | `fecha_destino_recorrido` | `fecha_destino_recorrido` | `fecha_destino_recorrido` |
| `duracion_seg` | la calculo con las fechas (S3) | `duracion_recorrido` | `duracion_recorrido` |
| `id_estacion_origen` | `id_estacion_origen`, traducido (S2) | `id_estacion_origen` | `id_estacion_origen` |
| `nombre_estacion_origen` | `nombre_estacion_origen` | `nombre_estacion_origen` | `nombre_estacion_origen` |
| `id_estacion_destino` | `id_estacion_destino`, traducido (S2) | `id_estacion_destino` | `id_estacion_destino` |
| `nombre_estacion_destino` | `nombre_estacion_destino` | `nombre_estacion_destino` | `nombre_estacion_destino` |
| `id_usuario` | no existe, queda nulo | `id_usuario` | `id_usuario` |
| `anio_fuente` | 2016 | 2019 | 2024 |

### Usuarios

| Columna canónica | 2016 | 2019 | 2024 |
|---|---|---|---|
| `id_usuario` | `id_usuario` | `ID_usuario` | `id_usuario` |
| `genero` | `genero_usuario` | `genero_usuario` | `genero_usuario` |
| `edad` | `edad_usuario` | `edad_usuario` | `edad_usuario` |
| `fecha_alta` | `fecha_alta` + `hora_alta`, formato `%d-%m-%y %I:%M:%S %p` | `fecha_alta` + `hora_alta`, formato `%Y-%m-%d %H:%M:%S` | igual que 2019 |

### Género

Antes de buscar en el diccionario saco espacios y paso a mayúsculas, así `Female` y ` female ` caen en el mismo lugar.

| Valor original | Silver |
|---|---|
| `F`, `FEMALE`, `FEMENINO`, `MUJER` | `F` |
| `M`, `MALE`, `MASCULINO`, `HOMBRE` | `M` |
| `OTHER`, `OTRO`, `X` | `OTRO` |
| vacío, nulo o cualquier otra cosa | `DESCONOCIDO` |

En los datos solo aparecen `M`, `F`, `MALE`, `FEMALE`, `OTHER` y vacío. Dejé las otras variantes del enunciado por si un año nuevo las trae.

## 3. Decisiones que no estaban en el enunciado

### Bronze

**B1. Leo con `keep_default_na=False`.** Con `dtype=str` solo, pandas igual convierte `""` y `"NA"` en nulos. En 2019 hay edades que dicen literalmente `NA`, y quería que bronze guarde el texto tal cual. Qué cuenta como nulo lo decide silver (S5).

**B2. Leo con `encoding="utf-8-sig"`.** Los dos archivos de 2024 empiezan con BOM. Sin esta opción la primera columna se llama `﻿id_recorrido` en vez de `id_recorrido`. El BOM es un detalle de la codificación del archivo, así que sacarlo no cambia ningún dato.

**B3. Elijo el CSV dentro del ZIP con `zipfile`.** Cada ZIP trae un solo CSV, pero con nombres distintos cada año. El código toma el único `.csv` que haya y, si encuentra más de uno, corta con un error en lugar de adivinar.

**B4. Escribo cada Parquet a un `.tmp` y recién al final lo renombro.** El renombre pisa el archivo anterior, así que correr dos veces deja un solo archivo con el mismo contenido. Además, si el proceso se corta a la mitad, el Parquet anterior queda entero. Es una versión casera de lo que hacen Delta Lake o Iceberg para que nadie lea una tabla a medio escribir (sección 3.6 del enunciado).

### Silver: viajes

**S1. Id de viaje para 2016: `2016-0000001`, `2016-0000002`, etc.** El archivo no trae id. Lo armo con el año y el número de fila en el archivo. Como el orden del archivo no cambia, el id sale igual en cada corrida. Antes de decidirlo verifiqué que 2016 no tiene filas repetidas, así que con esto no se me escapa ningún duplicado. El prefijo con el año evita choques con los ids de 2019 (van de 10 a 6,9 millones) y de 2024 (de 20 a 24,5 millones).

**S2. Traduzco los ids de estación de 2016.** Fue lo que más trabajo me dio. En 2016 el id es el número público de la estación, el mismo que en 2019 aparece adelante del nombre (`059 - Coronel Diaz`). Desde 2019 el id es otro, interno. El 11 de 2016 es Tribunales y el 11 de 2019 es otra estación. Si dejaba los ids como venían, gold le iba a poner a los viajes de 2016 nombres de estaciones que no tienen nada que ver.

Probé primero con el número que viene adelante del nombre en 2019/2024, porque parecía la solución directa. Solo coincidía en 60 de las 99 estaciones: con los años la Ciudad volvió a usar números viejos para estaciones nuevas. Entonces armé la traducción con nombre y ubicación (`mapear_estaciones_id_publico` en `silver.py`). Para cada estación de 2016 pruebo, en este orden:

1. Una estación de 2019/2024 con el mismo nombre normalizado a menos de 500 m. Caen acá 82 estaciones. Ejemplo: CORONEL DIAZ pasa de 59 a 216.
2. La estación de 2019/2024 con el mismo id, si está a menos de 500 m. Es la misma estación con otro nombre. Caen 12, por ejemplo ZOOLOGICO, que en 2019 ya se llama ECOPARQUE.
3. Si el id no lo usa ninguna estación posterior, lo dejo igual. No hubo ningún caso.
4. Si el id lo usa otra estación lejana, le doy un id nuevo: 16000 + id. Caen 5: GALERIAS PACIFICO (16034), PERON (16048), RIVAROLA (16068), SARANDI (16077) y VERA PENALOZA (16150). Elegí 16000 porque ningún id real llega a ese número y se lee fácil: 16048 es "la 48 de 2016".

Por qué pido también la distancia: hay una PERON en 2019 con el mismo nombre que la de 2016, pero está a 11 km. Por qué 500 m: calculé la distancia de cada candidata. Las que claramente son la misma están a 395 m o menos (MAIPU a 298 m, DOBLAS a 352 m, MORENO a 395 m) y la siguiente candidata está a 702 m (VERA PENALOZA contra RODRIGO BUENO). Puse el corte en el medio de ese salto. Las coordenadas de 2016 parecen corridas unos cuantos metros respecto de las de después, por eso no sirve un corte muy chico.

Si un nombre aparece con dos ids en los años posteriores (PLAZA SAN MARTIN es la 19 en 2019 y la 536 en 2024), prefiero el que coincide con el id de 2016.

Para las distancias uso solo las coordenadas de origen, porque las de destino de 2019 vienen corridas. La tabla completa se guarda en cada corrida en `data/silver/estaciones_2016_traduccion.csv`, con el criterio y la distancia de cada estación.

**S3. La duración de 2016 la calculo con las fechas.** Comparé el campo `duracion_recorrido` de 2016 con fin menos inicio del mismo viaje y no tienen relación: coinciden en el 0,04 % de los viajes y la correlación da 0,002. Los dos valores van de 10 minutos a 3 horas. Mi sospecha es que la fuente alteró los datos de 2016 para anonimizarlos, pero no lo pude confirmar. En 2019 la duración coincide exacto con las fechas. Usé las fechas porque el enunciado dice que se calcule cuando la duración viene "en otra unidad", y porque así `duracion_seg` es coherente con las fechas que usan las reglas 3 y 4. Para 2019 y 2024 uso el campo de la fuente. Consecuencia: los 93.555 viajes de 2016 sin fecha de fin quedan sin duración y van a cuarentena por `FECHA_INVALIDA`.

**S4. Además de lo que pide el enunciado, al normalizar nombres de estación hago tres cosas más.**
- Saco las tildes. En 2016 vienen con tilde (`Pacífico`) y en 2024 sin tilde. En 2016 mismo, la columna de nombre dice `Coronel Díaz` y la de domicilio `Coronel Diaz`.
- Saco el número de adelante (`005 - Plaza Italia` pasa a `PLAZA ITALIA`), y también los guiones sueltos al principio (`- Ciudad Universitaria II`, `-- CDO Chacarita -- (Temporal)`). Sin esto el mismo nombre nunca coincidía entre 2016 y los años siguientes, y la traducción de S2 no funcionaba. El número no se pierde de nada útil: la clave es el id.
- Paso a nulo los nombres que son marcadores del sistema y no nombres: `KP1808000368`, `ERRONEA`, `TEST TECNICO PDM`, `OFF BRAUDACCO` y los nombres que son solo un número (`175`, `234`). Los vi en 2019. El viaje no se descarta; solo queda sin nombre. Si no hacía esto, PUERTO MADERO - UCA aparecía en el top 10 de 2016 como `KP1808000368`, porque ese es el nombre "más reciente" de su id.

**S5. `""` y `"NA"` son nulos.** Lo aplico en silver, antes de convertir tipos.

**S6. La regla de duplicados mira los tres años juntos.** Recorro los ids en orden 2016, 2019, 2024 y en el orden de cada archivo, y marco como `DUPLICADO` cada id que ya apareció antes. Así detectaría también un id repetido entre años distintos. Como proceso por partes (E1), esto lo resuelvo en una primera pasada que lee solo la columna de id. Hubo un solo caso: el viaje 22425357 de 2024, que viene dos veces idéntico.

**S7. Las comas en la duración de 2019 son separador de miles.** `2,814` son 2814 segundos y no 2,8. Lo comprobé: sacando la coma, la duración coincide con fin menos inicio en las 6.217.004 filas.

**S8. Columnas que descarto en silver:** coordenadas, direcciones, modelo de bicicleta, `periodo`, la columna sin nombre de 2019 y el género que traen los archivos de viajes. No están en el esquema canónico. El género del usuario se toma de la tabla de usuarios. Todo sigue en bronze por si hace falta.

**S9. La cuarentena guarda la fila de bronze.** `viajes_cuarentena` tiene las columnas canónicas, `motivo` y `fila_bronze`, que es la posición del registro en el Parquet de bronze de su año. Lo agregué porque en un registro con `FECHA_INVALIDA` la fecha ya es `NaT` y no se ve qué decía el original. Con `fila_bronze` se puede ir a buscarlo.

**S10. Reglas que pensé y no agregué.** En 2024 quedan 34.239 viajes válidos de 0 segundos, con la misma hora de inicio y de fin. Parecen retiros cancelados, pero no violan ninguna regla del enunciado, así que los dejo. Sería la primera regla que agregaría (`DURACION_CERO`). En 2024 también hay 8 viajes donde la duración de la fuente difiere de fin menos inicio en más de un segundo; son tan pocos que no cambian nada y los dejo como vienen.

### Silver: usuarios

**S11. Edades fuera de 16 a 90 pasan a nulo.** Lo pide el enunciado. Fueron 140 edades (31 y 15 en 2019, 9 y 85 en 2024, por debajo y por encima del rango), más las 765 que en 2019 decían `NA`. El usuario no se rechaza, porque su género y su fecha de alta siguen sirviendo.

**S12. Ids de usuario repetidos entre años.** 5.231 ids aparecen en el archivo de 2016 y en el de 2019. Como dice el enunciado, me quedo con el de fecha de alta más reciente, que siempre es el de 2019. Revisando esos pares creo que no son la misma persona: el género coincide en el 39 % de los casos y las edades no tienen ninguna relación entre sí (correlación de -0,004). Además los ids de 2019 empiezan en 42, lo que hace pensar que el sistema nuevo volvió a numerar a los usuarios desde cero. Con estos datos no se puede resolver mejor, así que aplico la regla y lo dejo anotado.

**S13. También hay cuarentena para usuarios** (`silver/usuarios_cuarentena`). El enunciado la pide solo para viajes, pero quería poder conciliar igual: 320.158 usuarios en bronze = 314.927 válidos + 5.231 repetidos.

### Gold

**G1. `dim_fecha` es un calendario continuo** del 1 de enero de 2016 al 31 de diciembre de 2024 (3.288 días), con los años que no tienen viajes. Un día sin viajes también existe, y así un reporte por día puede mostrar ceros en lugar de saltear fechas.

**G2. Nombre de cada estación en `dim_estacion`.** Tomo el nombre del año más reciente en que la estación aparece con un nombre válido. Si ese año tiene más de uno, el que tiene más viajes, y si empatan, el primero en orden alfabético. Cuatro ids (1, 178, 300 y 350) solo aparecen con nombres marcadores (S4) y quedan como `SIN NOMBRE`. SARANDI (16077) no está en `dim_estacion`: sus 61 viajes de 2016 no tienen fecha de fin y quedaron todos en cuarentena. Hay 533 estaciones.

**G3. Viajes cuyo usuario no está en `dim_usuario`: 6.120.635 de 9.763.068 viajes con id de usuario (62,7 %).** Por año: 4.410.500 en 2019 (71 %) y 1.710.135 en 2024 (48 %). Aparte, los 503.252 viajes válidos de 2016 no traen usuario.

Mi explicación es que cada archivo de usuarios trae solo las altas de ese año. Alguien que se registró en 2017, 2018 o entre 2020 y 2023 viaja igual, pero no figura en ningún archivo. Lo pude comprobar en 2024: los ids de usuario parecen asignarse en orden, y todos los ids desconocidos de los viajes de 2024 son menores que 1.083.538, el primer id del archivo de altas de 2024. O sea, son usuarios que se registraron antes. No agregué filas "desconocido" en `dim_usuario`, porque el enunciado acepta que la clave quede sin par.

**G4. Rangos etarios:** 16-25, 26-35, 36-50 y 51+, con los bordes incluidos (25 va en 16-25). Edad nula da `DESCONOCIDO`.

**G5. Tipos en `fact_viajes`:** `fecha_key` como int32, `hora_inicio` como int8, ids de estación como Int64 igual que en silver, `duracion_min` como float redondeado a un decimal y `es_circular` como bool.

### Reportes

**R1. Año de cada viaje.** Los reportes 1, 2 y 4 toman el año de `dim_fecha` a través de `fecha_key`, o sea, el de la fecha de inicio. En estos datos coincide siempre con el año del archivo.

**R2. Reporte 2:** si dos estaciones empatan en cantidad de viajes, va primero la de id más chico, para que el ranking salga igual en todas las corridas. Agregué la columna `id_estacion`, porque hay nombres repetidos (PLAZA SAN MARTIN, por ejemplo) y sin el id no se distinguen.

**R3. Reporte 3:** uso inner join con `dim_usuario`, así que solo cuentan los 3.642.433 viajes cuyo usuario conocemos. Un viaje sin usuario no tiene edad ni género. Si lo contaba como `DESCONOCIDO`, ese grupo iba a mezclar usuarios que no cargaron la edad con viajes de los que no sabemos nada, como todos los de 2016.

**R4. Reporte 5:** respeta las columnas del enunciado. El detalle por motivo de rechazo lo guardo en un sexto CSV, `cuarentena_por_motivo.csv`, en formato largo (año, motivo, filas). El porcentaje dice cuánto se rechazó y el detalle dice por qué.

**R5. Porcentajes con dos decimales** en los reportes 4 y 5.

### Ejecución

**E1. Leo todo por partes de 500.000 filas.** Mi notebook tiene 8 GB de RAM y, con el sistema y el navegador abiertos, me quedaba menos de 1 GB libre. El CSV de 2019 leído entero como texto no entra. Por eso bronze lee el CSV con `chunksize`, silver y gold recorren los Parquet con `iter_batches` de pyarrow y los reportes suman conteos parciales. La única regla que necesita ver todo junto es la de duplicados (S6), y para esa leo solo la columna de id. La corrida completa tarda unos 4 minutos.

**E2. Cómo probé la idempotencia.** `python main.py --probar-idempotencia` corre el pipeline dos veces y compara un hash del contenido de cada tabla y de cada reporte. La única columna que dejo afuera es `_fecha_ingesta`, que por definición cambia en cada corrida. Las dos corridas dan el mismo resultado.
