"""Capa Bronze: copia fiel de los archivos crudos, en Parquet.

Reglas que sigo acá (sección 3.1 del enunciado):
  - todas las filas y todas las columnas, con los nombres originales;
  - todo como texto, sin limpiar ni convertir nada;
  - tres columnas de metadatos: _archivo_origen, _fecha_ingesta y _anio.

Salida: data/bronze/{recorridos,usuarios}/anio=AAAA/data.parquet
"""
from datetime import datetime
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from src.utils import (ANIOS, BRONZE, TAMANIO_CHUNK, EscritorParquet, abrir_crudo,
                       archivo_recorridos, archivo_usuarios)

COLUMNAS_META = ["_archivo_origen", "_fecha_ingesta", "_anio"]

# Cantidad de filas que conté en la Tarea 1 (ver DECISIONES.md). Si el portal
# vuelve a publicar un archivo con otra cantidad, el pipeline avisa.
FILAS_ESPERADAS = {
    ("recorridos", 2016): 596_807,
    ("recorridos", 2019): 6_217_004,
    ("recorridos", 2024): 3_559_284,
    ("usuarios", 2016): 39_481,
    ("usuarios", 2019): 83_600,
    ("usuarios", 2024): 197_077,
}


def ingestar_archivo(ruta: Path, anio: int, destino: Path) -> int:
    """Lee un archivo crudo por partes y lo guarda como Parquet. Devuelve las filas.

    Opciones de lectura y por qué:
      - dtype=str: nada se interpreta como número ni fecha.
      - keep_default_na=False (B1): sin esto pandas convierte "" y "NA" en nulos, y
        en 2019 hay edades que dicen literalmente "NA". En bronze quiero el
        texto tal cual; qué cuenta como nulo lo decide silver.
      - encoding="utf-8-sig" (B2): los archivos de 2024 empiezan con BOM. Si no lo
        saco, la primera columna se llama "\\ufeffid_recorrido" y no
        "id_recorrido". El BOM es parte de la codificación, no un dato.
      - chunksize (E1): el CSV de 2019 tiene 6,2 millones de filas y en mi máquina
        no entra entero en memoria como texto.
    """
    fecha_ingesta = datetime.now().isoformat(timespec="seconds")
    salida = destino / f"anio={anio}" / "data.parquet"

    with abrir_crudo(ruta) as (f, _):
        partes = pd.read_csv(f, dtype=str, keep_default_na=False, encoding="utf-8-sig",
                             chunksize=TAMANIO_CHUNK)
        escritor = None
        for parte in partes:
            parte["_archivo_origen"] = ruta.name
            parte["_fecha_ingesta"] = fecha_ingesta
            parte["_anio"] = str(anio)
            if escritor is None:
                # Esquema explícito: todas las columnas como texto. Lo fijo con la
                # primera parte para que las siguientes no puedan cambiarlo.
                esquema = pa.schema([(c, pa.string()) for c in parte.columns])
                escritor = EscritorParquet(salida, esquema)
            escritor.escribir(parte)
        filas = escritor.cerrar()
    return filas


def verificar_bronze(salida: Path, columnas_originales: list[str], filas_leidas: int,
                     clave: tuple) -> None:
    """Chequeos de la Tarea 2: filas iguales al original y columnas originales + 3."""
    meta = pq.ParquetFile(salida)
    filas_parquet = meta.metadata.num_rows
    columnas = meta.schema_arrow.names
    assert filas_parquet == filas_leidas, f"{salida}: {filas_parquet} != {filas_leidas}"
    assert columnas == columnas_originales + COLUMNAS_META, f"{salida}: columnas raras {columnas}"
    esperadas = FILAS_ESPERADAS.get(clave)
    if esperadas is not None and esperadas != filas_parquet:
        print(f"  AVISO: {clave} tiene {filas_parquet:,} filas y en la Tarea 1 conté {esperadas:,}."
              " ¿Cambió el archivo en el portal?")


def columnas_del_crudo(ruta: Path) -> list[str]:
    with abrir_crudo(ruta) as (f, _):
        return list(pd.read_csv(f, dtype=str, encoding="utf-8-sig", nrows=0).columns)


def ejecutar() -> dict:
    """Ingesta los 6 archivos. Devuelve {(tabla, anio): filas}."""
    conteos = {}
    for tabla, buscar in (("recorridos", archivo_recorridos), ("usuarios", archivo_usuarios)):
        for anio in ANIOS:
            ruta = buscar(anio)
            destino = BRONZE / tabla
            filas = ingestar_archivo(ruta, anio, destino)
            verificar_bronze(destino / f"anio={anio}" / "data.parquet",
                             columnas_del_crudo(ruta), filas, (tabla, anio))
            conteos[(tabla, anio)] = filas
            print(f"  bronze/{tabla}/anio={anio}: {filas:,} filas  <- {ruta.name}")
    return conteos


if __name__ == "__main__":
    ejecutar()
