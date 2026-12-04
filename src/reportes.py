"""Tarea 5: reportes en CSV a partir de gold.

Los reportes 1 a 4 leen solo tablas de gold. El 5 (calidad) es la excepción
que marca el enunciado: cuenta filas de bronze, silver y cuarentena.

fact_viajes tiene más de 10 millones de filas, así que la recorro por partes,
agrego cada parte y después sumo los parciales. Para conteos y sumas da el
mismo resultado que hacerlo de una vez.
"""
import pandas as pd
import pyarrow.parquet as pq

from src.utils import ANIOS, BRONZE, GOLD, REPORTES, SILVER, leer_por_partes

FACT = GOLD / "fact_viajes" / "data.parquet"


def _anio_mes(dim_fecha: pd.DataFrame) -> pd.DataFrame:
    return dim_fecha[["fecha_key", "anio", "mes"]]


def viajes_por_mes(dim_fecha: pd.DataFrame) -> pd.DataFrame:
    parciales = [f.value_counts("fecha_key") for f in leer_por_partes(FACT, ["fecha_key"])]
    por_dia = pd.concat(parciales).groupby(level=0).sum().rename("cantidad_viajes").reset_index()
    rep = (por_dia.merge(_anio_mes(dim_fecha), on="fecha_key")
           .groupby(["anio", "mes"], as_index=False)["cantidad_viajes"].sum())
    return rep.sort_values(["anio", "mes"])


def top10_estaciones_por_anio(dim_fecha, dim_estacion) -> pd.DataFrame:
    """Ranking por viajes iniciados (R2). Si dos estaciones empatan, va primero la de
    id más chico, así el CSV sale igual en todas las corridas."""
    parciales = [f.value_counts(["fecha_key", "id_estacion_origen"])
                 for f in leer_por_partes(FACT, ["fecha_key", "id_estacion_origen"])]
    conteo = pd.concat(parciales).groupby(level=[0, 1]).sum().rename("cantidad_viajes").reset_index()
    conteo = (conteo.merge(_anio_mes(dim_fecha), on="fecha_key")
              .groupby(["anio", "id_estacion_origen"], as_index=False)["cantidad_viajes"].sum()
              .rename(columns={"id_estacion_origen": "id_estacion"}))

    conteo = conteo.sort_values(["anio", "cantidad_viajes", "id_estacion"],
                                ascending=[True, False, True])
    conteo["ranking"] = conteo.groupby("anio").cumcount() + 1
    top = conteo[conteo["ranking"] <= 10].merge(dim_estacion[["id_estacion", "nombre_estacion"]],
                                                on="id_estacion", how="left")
    return top[["anio", "ranking", "id_estacion", "nombre_estacion", "cantidad_viajes"]]


def duracion_por_rango_y_genero(dim_usuario) -> pd.DataFrame:
    """Solo entran los viajes cuyo usuario está en dim_usuario (inner join, R3).

    Un viaje sin usuario conocido no tiene edad ni género. Si lo sumaba como
    DESCONOCIDO, ese grupo mezclaría usuarios sin edad cargada con viajes de los
    que no sabemos nada (por ejemplo, todo 2016), y el promedio no diría nada.
    """
    usuarios = dim_usuario[["id_usuario", "rango_etario", "genero"]]
    parciales = []
    for f in leer_por_partes(FACT, ["id_usuario", "duracion_min"]):
        unido = f.dropna(subset=["id_usuario"]).merge(usuarios, on="id_usuario", how="inner")
        parciales.append(unido.groupby(["rango_etario", "genero"])["duracion_min"]
                         .agg(["count", "sum"]))
    total = pd.concat(parciales).groupby(level=[0, 1]).sum().reset_index()
    total["duracion_promedio_min"] = (total["sum"] / total["count"]).round(1)
    total = total.rename(columns={"count": "cantidad_viajes"})
    return total[["rango_etario", "genero", "cantidad_viajes", "duracion_promedio_min"]]


def viajes_circulares(dim_fecha) -> pd.DataFrame:
    parciales = [f.groupby("fecha_key")["es_circular"].agg(["count", "sum"])
                 for f in leer_por_partes(FACT, ["fecha_key", "es_circular"])]
    por_dia = pd.concat(parciales).groupby(level=0).sum().reset_index()
    rep = (por_dia.merge(_anio_mes(dim_fecha), on="fecha_key")
           .groupby("anio", as_index=False)[["count", "sum"]].sum()
           .rename(columns={"count": "total_viajes", "sum": "viajes_circulares"}))
    rep["porcentaje_circulares"] = (100 * rep["viajes_circulares"] / rep["total_viajes"]).round(2)
    return rep


def calidad_por_anio() -> tuple[pd.DataFrame, pd.DataFrame]:
    """Conciliación bronze = silver + cuarentena, por año de origen.

    Devuelve también el detalle por motivo de rechazo (R4), que guardo en un CSV
    aparte (cuarentena_por_motivo.csv): el porcentaje dice cuánto se rechazó,
    el detalle dice por qué.
    """
    def contar(ruta, columnas):
        return pd.concat(p.value_counts(columnas) for p in leer_por_partes(ruta, columnas)) \
                 .groupby(level=list(range(len(columnas)))).sum()

    silver = contar(SILVER / "viajes" / "data.parquet", ["anio_fuente"])
    cuarentena = contar(SILVER / "viajes_cuarentena" / "data.parquet", ["anio_fuente", "motivo"])
    por_anio_cuar = cuarentena.groupby(level=0).sum()

    filas = []
    for anio in ANIOS:
        bronze = pq.ParquetFile(BRONZE / "recorridos" / f"anio={anio}" / "data.parquet").metadata.num_rows
        s, c = int(silver.get(anio, 0)), int(por_anio_cuar.get(anio, 0))
        filas.append({"anio": anio, "filas_bronze": bronze, "filas_silver": s,
                      "filas_cuarentena": c,
                      "porcentaje_cuarentena": round(100 * c / bronze, 2)})
    detalle = cuarentena.rename("filas").reset_index().rename(columns={"anio_fuente": "anio"})
    return pd.DataFrame(filas), detalle.sort_values(["anio", "filas"], ascending=[True, False])


def ejecutar() -> None:
    REPORTES.mkdir(parents=True, exist_ok=True)
    dim_fecha = pd.read_parquet(GOLD / "dim_fecha" / "data.parquet")
    dim_estacion = pd.read_parquet(GOLD / "dim_estacion" / "data.parquet")
    dim_usuario = pd.read_parquet(GOLD / "dim_usuario" / "data.parquet")

    calidad, detalle = calidad_por_anio()
    reportes = {
        "viajes_por_mes.csv": viajes_por_mes(dim_fecha),
        "top10_estaciones_por_anio.csv": top10_estaciones_por_anio(dim_fecha, dim_estacion),
        "duracion_por_rango_y_genero.csv": duracion_por_rango_y_genero(dim_usuario),
        "viajes_circulares.csv": viajes_circulares(dim_fecha),
        "calidad_por_anio.csv": calidad,
        "cuarentena_por_motivo.csv": detalle,
    }
    for nombre, df in reportes.items():
        # Sobrescribe el CSV entero en cada corrida: idempotente.
        df.to_csv(REPORTES / nombre, index=False)
        print(f"  reportes/{nombre}: {len(df)} filas")


if __name__ == "__main__":
    ejecutar()
