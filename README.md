# Pipeline Ecobici: bronze, silver y gold

Trabajo práctico de Ciencia de Datos (Ingeniería en Sistemas de Información, UTN Villa María).
Alumno: Mateo Agustin Martinez, legajo 14195.

Es un pipeline en Python y pandas que toma los archivos de viajes y usuarios de Ecobici de 2016, 2019 y 2024, tal como los publica el portal de datos abiertos de la Ciudad, y los lleva por una arquitectura medallion hasta un modelo estrella y cinco reportes en CSV.

Las decisiones que tomé por mi cuenta, con su justificación, están en [DECISIONES.md](DECISIONES.md). Ahí también está la tabla de la Tarea 1 con las diferencias entre años.

## Cómo correrlo

Necesitás Python 3.11 o más nuevo (yo usé 3.13.7 en Windows 11).

```bash
python -m venv .venv
.venv\Scripts\activate          # en Linux o Mac: source .venv/bin/activate
pip install -r requirements.txt
python main.py
```

`python main.py` corre todo en orden (bronze, silver, gold y reportes) y va mostrando cuántas filas pasa por cada capa. En mi notebook tarda unos 4 minutos. Se puede correr las veces que quieras: cada corrida reemplaza los archivos de la anterior y el resultado es el mismo.

Para comprobar eso último:

```bash
python main.py --probar-idempotencia
```

Corre el pipeline dos veces y compara un hash del contenido de cada tabla y cada reporte.

Cada capa también se puede correr sola (`python -m src.silver`, por ejemplo), siempre que la anterior ya se haya corrido una vez.

## Datos

Los archivos no están en el repositorio porque pesan unos 600 MB. Hay que bajarlos del dataset [Bicicletas Públicas](https://data.buenosaires.gob.ar/dataset/bicicletas-publicas) y dejarlos en `data/raw/` sin descomprimir ni renombrar:

```
data/raw/
├── recorridos-realizados-2016.zip
├── recorridos-realizados-2019.zip
├── recorridos-realizados-2024.zip
├── usuarios-ecobici-2016.csv
├── usuarios_ecobici_2019.csv
└── usuarios_ecobici_2024.csv
```

Los nombres son los que usa el portal. Ojo que el de usuarios de 2016 va con guiones y los de 2019 y 2024 con guion bajo.

## Estructura

```
ecobici-pipeline/
├── data/
│   ├── raw/          archivos del portal, sin tocar
│   ├── bronze/       copia fiel en Parquet, todo como texto
│   ├── silver/       esquema único, tipos correctos y cuarentena
│   └── gold/         modelo estrella
│       └── reportes/ los CSV de la Tarea 5
├── src/
│   ├── bronze.py
│   ├── silver.py
│   ├── gold.py
│   ├── reportes.py
│   ├── utils.py        rutas y escritura segura de Parquet
│   └── exploracion.py  lo que usé para la Tarea 1 (no lo llama main.py)
├── main.py
├── DECISIONES.md
├── README.md
└── requirements.txt
```

## Qué hace cada capa

**Bronze** (`src/bronze.py`). Lee cada archivo directo desde el ZIP, todo como texto, y lo guarda en `data/bronze/{recorridos,usuarios}/anio=AAAA/data.parquet` con las columnas originales más `_archivo_origen`, `_fecha_ingesta` y `_anio`. No limpia nada. Al terminar verifica que la cantidad de filas sea la del archivo original y que las columnas sean las originales más las tres de metadatos.

**Silver** (`src/silver.py`). Lleva los tres años al esquema canónico del enunciado: renombra columnas según un mapeo por año, convierte tipos, normaliza nombres de estación y género, y aplica las cinco reglas de calidad. Lo que no pasa va a `viajes_cuarentena` con el motivo. Antes de terminar comprueba que bronze = silver + cuarentena en cada año, que `id_viaje` no se repita y que los tipos sean exactamente los del esquema.

Acá están los dos problemas más grandes que encontré. En 2016 el id de estación es el número público y desde 2019 es un id interno, así que el mismo número es otra estación según el año; tuve que traducir los ids de 2016 por nombre y ubicación. Y la duración que trae 2016 no coincide con las fechas del viaje, así que la calculo con las fechas. Los dos casos están explicados en DECISIONES.md (S2 y S3).

**Gold** (`src/gold.py`). Arma `fact_viajes`, `dim_fecha`, `dim_estacion` y `dim_usuario`. Verifica que `fact_viajes` tenga las mismas filas que silver y que toda fecha y toda estación de los hechos exista en su dimensión.

**Reportes** (`src/reportes.py`). Genera los cinco CSV de la Tarea 5 leyendo solo gold, salvo el de calidad, que cuenta filas de bronze, silver y cuarentena. Agregué un sexto, `cuarentena_por_motivo.csv`, con el desglose de los rechazos.

Como mi notebook tiene 8 GB de RAM, todo se procesa por partes de 500.000 filas (E1 en DECISIONES.md).

## Resultados

### Calidad

| Año | Bronze | Silver | Cuarentena | % |
|---|---|---|---|---|
| 2016 | 596.807 | 503.252 | 93.555 | 15,68 |
| 2019 | 6.217.004 | 6.207.851 | 9.153 | 0,15 |
| 2024 | 3.559.284 | 3.555.217 | 4.067 | 0,11 |

En 2016 todos los rechazos son viajes sin fecha de fin. En 2019 hay 7.393 viajes de más de 24 horas y 1.760 sin estación de destino. En 2024, 3.379 sin fecha de fin, 687 de más de 24 horas y un viaje duplicado. No se pierde ninguna fila: lo que no está en silver está en la cuarentena con su motivo.

### Lo que dicen los reportes

**Viajes por mes.** 2019 es el año con más viajes (6,2 millones), con el pico en julio y agosto, unos 856.000 por mes. Febrero de 2019 casi no tiene viajes porque el archivo empieza el 9 de febrero. En 2024 el máximo es octubre (373.372). Los meses de 2016 son muy disparejos (abril tiene 2.509 viajes válidos y octubre 91.458), y sospecho que el archivo publicado de ese año está incompleto, así que no compararía 2016 con los otros años en volumen.

**Top 10 de estaciones.** Sí cambian. En 2016 la primera es Parque Las Heras, seguida por Retiro y Pacífico. En 2019 y 2024 la primera es Constitución, con Pacífico segunda en los dos años. Pacífico, Plaza Italia y Congreso están en el top 10 de los tres años. En 2024 aparecen estaciones que no estaban antes, como Plaza de la Shoá (tercera) y Barrancas de Belgrano. Hay que tener en cuenta que en 2016 la red tenía 99 estaciones y en 2024 casi 400, así que la competencia por el top 10 es otra.

**Duración por rango etario y género.** En los cuatro rangos de edad, los viajes de hombres son los más cortos en promedio (entre 21,9 y 23,2 minutos), y los de mujeres y de género OTRO duran más (entre 23,4 y 26,5). El reporte solo incluye viajes de usuarios que están en `dim_usuario`, unos 3,6 millones (R3 en DECISIONES.md).

**Viajes circulares.** Entre el 10 % y el 13,5 % de los viajes terminan en la misma estación donde empezaron: 12,13 % en 2016, 10,2 % en 2019 y 13,48 % en 2024.

### Algunas limitaciones

- El 62,7 % de los viajes con id de usuario no tiene ese usuario en `dim_usuario`, porque los archivos de usuarios traen solo las altas de cada año (G3). Por eso el reporte 3 representa a los usuarios nuevos de 2016, 2019 y 2024, no a todos.
- La traducción de estaciones de 2016 depende de un corte de 500 m elegido mirando las distancias. Revisé los casos dudosos uno por uno, pero no puedo garantizar que todos estén bien. La tabla completa queda en `data/silver/estaciones_2016_traduccion.csv` para revisarla.
- Comparado con un lakehouse real, a esto le faltan la nube, un formato de tabla con transacciones como Delta Lake y un motor SQL. La escritura a un `.tmp` y el renombre al final (B4) cubren una parte de lo que daría Delta: que nadie lea una tabla a medio escribir.
