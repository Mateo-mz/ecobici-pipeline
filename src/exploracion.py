"""Tarea 1: exploración de los archivos crudos.

No es parte del pipeline (main.py no lo llama). Lo usé para llenar la tabla de
DECISIONES.md antes de escribir silver. Se corre con:

    python -m src.exploracion

Para cada archivo muestra el nombre del CSV dentro del ZIP, el separador, la
codificación (si tiene BOM), las columnas, unas filas de ejemplo y la cantidad
total de filas. Lee solo 1000 filas para mirar, como pide el enunciado, y
después cuenta las filas completas por partes para no llenar la memoria.
"""
import csv
import io
import zipfile

import pandas as pd

from src.utils import ANIOS, RAW, abrir_crudo, archivo_recorridos, archivo_usuarios


def detectar_formato(muestra: bytes) -> tuple[str, bool]:
    """Devuelve (separador, tiene_bom) mirando los primeros bytes del archivo."""
    tiene_bom = muestra.startswith(b"\xef\xbb\xbf")
    texto = muestra.decode("utf-8-sig", errors="replace")
    separador = csv.Sniffer().sniff(texto.splitlines()[0], delimiters=",;").delimiter
    return separador, tiene_bom


def contar_filas(ruta) -> int:
    total = 0
    with abrir_crudo(ruta) as (f, _):
        for chunk in pd.read_csv(f, dtype=str, keep_default_na=False, chunksize=500_000,
                                 usecols=[0]):
            total += len(chunk)
    return total


def explorar(ruta) -> None:
    print("=" * 90)
    print(ruta.name)
    with abrir_crudo(ruta) as (f, nombre_interno):
        muestra = f.read(4096)
    separador, bom = detectar_formato(muestra)
    print(f"  archivo interno: {nombre_interno}")
    print(f"  separador: {separador!r}   BOM utf-8: {bom}")

    with abrir_crudo(ruta) as (f, _):
        df = pd.read_csv(f, dtype=str, keep_default_na=False, nrows=1000)
    print(f"  columnas ({len(df.columns)}): {list(df.columns)}")
    with pd.option_context("display.max_columns", None, "display.width", 250):
        print(df.head(3).T)
    print(f"  filas totales: {contar_filas(ruta):,}")


def main() -> None:
    for anio in ANIOS:
        explorar(archivo_recorridos(anio))
    for anio in ANIOS:
        explorar(archivo_usuarios(anio))


if __name__ == "__main__":
    main()
