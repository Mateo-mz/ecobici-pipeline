"""Capa Gold: modelo estrella a partir de silver.

Tablas (todas en data/gold/<tabla>/data.parquet):
  - fact_viajes:  una fila por viaje válido de silver
  - dim_fecha:    una fila por día del período cubierto
  - dim_estacion: una fila por estación
  - dim_usuario:  una fila por usuario

Acá no hay limpieza. Si algo de esto necesitara corregir fechas o nombres,
el arreglo iría en silver.py.
"""
import pandas as pd

from src.utils import GOLD, SILVER, EscritorParquet, guardar_parquet, leer_por_partes

DIAS_SEMANA = ["lunes", "martes", "miércoles", "jueves", "viernes", "sábado", "domingo"]

# Rangos etarios del enunciado (G4). Los bordes son inclusivos: 25 cae en 16-25 y
# 26 en 26-35. Silver ya dejó en nulo las edades fuera de [16, 90].
RANGOS_ETARIOS = [(16, 25, "16-25"), (26, 35, "26-35"), (36, 50, "36-50"), (51, 200, "51+")]


def fecha_a_key(fechas: pd.Series) -> pd.Series:
    """2019-03-15 08:42:10 -> 20190315"""
    return (fechas.dt.year * 10_000 + fechas.dt.month * 100 + fechas.dt.day).astype("int32")


# --------------------------------------------------------------------------- hechos
def construir_fact_viajes() -> dict:
    """Arma fact_viajes leyendo silver por partes.

    De paso junta lo que necesitan las dimensiones (fechas mínima y máxima, y
    los nombres de estación por año), así silver se recorre una sola vez.
    """
    columnas = ["id_viaje", "fecha_hora_inicio", "duracion_seg", "id_estacion_origen",
                "nombre_estacion_origen", "id_estacion_destino", "nombre_estacion_destino",
                "id_usuario", "anio_fuente"]
    fecha_min, fecha_max = None, None
    estaciones = []  # conteos parciales de (id, nombre, anio)

    with EscritorParquet(GOLD / "fact_viajes" / "data.parquet") as escritor:
        for v in leer_por_partes(SILVER / "viajes" / "data.parquet", columnas):
            fact = pd.DataFrame({
                "id_viaje": v["id_viaje"].astype("string"),
                "fecha_key": fecha_a_key(v["fecha_hora_inicio"]),
                "hora_inicio": v["fecha_hora_inicio"].dt.hour.astype("int8"),
                "id_estacion_origen": v["id_estacion_origen"].astype("Int64"),
                "id_estacion_destino": v["id_estacion_destino"].astype("Int64"),
                "id_usuario": v["id_usuario"].astype("string"),
                "duracion_min": (v["duracion_seg"].astype("float64") / 60).round(1),
                "es_circular": (v["id_estacion_origen"] == v["id_estacion_destino"]).astype(bool),
            })
            escritor.escribir(fact)

            ini = v["fecha_hora_inicio"]
            fecha_min = ini.min() if fecha_min is None else min(fecha_min, ini.min())
            fecha_max = ini.max() if fecha_max is None else max(fecha_max, ini.max())
            for lado in ("origen", "destino"):
                parcial = (v[[f"id_estacion_{lado}", f"nombre_estacion_{lado}", "anio_fuente"]]
                           .set_axis(["id_estacion", "nombre_estacion", "anio"], axis=1)
                           .value_counts(dropna=False).rename("viajes").reset_index())
                estaciones.append(parcial)

    estaciones = (pd.concat(estaciones)
                  .groupby(["id_estacion", "nombre_estacion", "anio"], dropna=False)["viajes"]
                  .sum().reset_index())
    return {"filas": escritor.filas, "fecha_min": fecha_min, "fecha_max": fecha_max,
            "estaciones": estaciones}


# --------------------------------------------------------------------- dimensiones
def construir_dim_fecha(fecha_min, fecha_max) -> pd.DataFrame:
    """Calendario continuo del primer al último día con viajes (G1).

    Incluye los años sin datos (2017, 2018, 2020-2023). Un día sin viajes sigue
    siendo un día, y así un reporte por fecha puede mostrar ceros en vez de
    saltear fechas.
    """
    dias = pd.date_range(fecha_min.normalize(), fecha_max.normalize(), freq="D")
    return pd.DataFrame({
        "fecha_key": fecha_a_key(pd.Series(dias)),
        "fecha": dias.date,
        "anio": dias.year.astype("int16"),
        "mes": dias.month.astype("int8"),
        "dia": dias.day.astype("int8"),
        "dia_semana": [DIAS_SEMANA[d] for d in dias.day_of_week],
        "es_fin_de_semana": dias.day_of_week >= 5,
    })


def construir_dim_estacion(estaciones: pd.DataFrame) -> pd.DataFrame:
    """Una fila por id de estación (G2).

    nombre_estacion: el del año más reciente en que la estación aparece con un
    nombre. Si ese año tiene más de un nombre, el que más viajes tiene (y si
    empatan, el primero en orden alfabético, para que el resultado no dependa
    del orden de lectura).
    """
    anios = (estaciones.groupby("id_estacion")["anio"].agg(primer_anio="min", ultimo_anio="max"))

    con_nombre = estaciones.dropna(subset=["nombre_estacion"])
    con_nombre = con_nombre.groupby(["id_estacion", "anio", "nombre_estacion"])["viajes"].sum()
    con_nombre = con_nombre.reset_index().sort_values(
        ["id_estacion", "anio", "viajes", "nombre_estacion"],
        ascending=[True, False, False, True])
    nombres = con_nombre.drop_duplicates("id_estacion").set_index("id_estacion")["nombre_estacion"]

    dim = anios.join(nombres).reset_index()
    dim["nombre_estacion"] = dim["nombre_estacion"].fillna("SIN NOMBRE").astype("string")
    dim["id_estacion"] = dim["id_estacion"].astype("Int64")
    dim[["primer_anio", "ultimo_anio"]] = dim[["primer_anio", "ultimo_anio"]].astype("Int64")
    return dim[["id_estacion", "nombre_estacion", "primer_anio", "ultimo_anio"]]


def rango_etario(edad: pd.Series) -> pd.Series:
    rango = pd.Series("DESCONOCIDO", index=edad.index, dtype="string")
    for desde, hasta, etiqueta in RANGOS_ETARIOS:
        rango = rango.mask(edad.between(desde, hasta).fillna(False), etiqueta)
    return rango


def construir_dim_usuario() -> pd.DataFrame:
    u = pd.read_parquet(SILVER / "usuarios" / "data.parquet")
    return pd.DataFrame({
        "id_usuario": u["id_usuario"],
        "genero": u["genero"],
        "edad": u["edad"],
        "rango_etario": rango_etario(u["edad"]),
        "anio_alta": u["fecha_alta"].dt.year.astype("Int64"),
    })


# --------------------------------------------------------------------- verificación
def verificar_gold(filas_fact: int, dim_fecha, dim_estacion, dim_usuario) -> dict:
    """Los chequeos de "Cómo verificar que está bien" de la Tarea 4."""
    from pyarrow import parquet as pq
    filas_silver = pq.ParquetFile(SILVER / "viajes" / "data.parquet").metadata.num_rows
    assert filas_fact == filas_silver, f"fact_viajes {filas_fact} != silver {filas_silver}"

    claves_fecha = set(dim_fecha["fecha_key"])
    ids_estacion = set(dim_estacion["id_estacion"].dropna())
    ids_usuario = set(dim_usuario["id_usuario"])
    assert dim_usuario["id_usuario"].is_unique and dim_estacion["id_estacion"].is_unique

    sin_usuario, usuario_desconocido, con_usuario = 0, 0, 0
    columnas = ["fecha_key", "id_estacion_origen", "id_estacion_destino", "id_usuario"]
    for f in leer_por_partes(GOLD / "fact_viajes" / "data.parquet", columnas):
        assert f["fecha_key"].isin(claves_fecha).all(), "hay fecha_key sin fila en dim_fecha"
        for lado in ("origen", "destino"):
            assert f[f"id_estacion_{lado}"].isin(ids_estacion).all(), f"estación {lado} sin dim"
        tiene = f["id_usuario"].notna()
        sin_usuario += int((~tiene).sum())
        con_usuario += int(tiene.sum())
        usuario_desconocido += int((tiene & ~f["id_usuario"].isin(ids_usuario)).sum())

    return {"viajes_sin_id_usuario": sin_usuario, "viajes_con_id_usuario": con_usuario,
            "viajes_usuario_no_en_dim": usuario_desconocido}


def ejecutar() -> dict:
    datos = construir_fact_viajes()
    dim_fecha = construir_dim_fecha(datos["fecha_min"], datos["fecha_max"])
    dim_estacion = construir_dim_estacion(datos["estaciones"])
    dim_usuario = construir_dim_usuario()

    guardar_parquet(dim_fecha, GOLD / "dim_fecha" / "data.parquet")
    guardar_parquet(dim_estacion, GOLD / "dim_estacion" / "data.parquet")
    guardar_parquet(dim_usuario, GOLD / "dim_usuario" / "data.parquet")

    resumen = verificar_gold(datos["filas"], dim_fecha, dim_estacion, dim_usuario)
    print(f"  fact_viajes: {datos['filas']:,} | dim_fecha: {len(dim_fecha):,} | "
          f"dim_estacion: {len(dim_estacion):,} | dim_usuario: {len(dim_usuario):,}")
    print(f"  viajes con id_usuario que no está en dim_usuario: "
          f"{resumen['viajes_usuario_no_en_dim']:,} de {resumen['viajes_con_id_usuario']:,} "
          f"(además {resumen['viajes_sin_id_usuario']:,} viajes no traen usuario)")
    return resumen


if __name__ == "__main__":
    ejecutar()
