"""Corre el pipeline completo: bronze -> silver -> gold -> reportes.

    python main.py                         # una corrida
    python main.py --probar-idempotencia   # dos corridas y compara los resultados

Cada capa lee solo lo que escribió la anterior, así que no hace falta correr
nada a mano antes.
"""
import hashlib
import sys
import time

import pandas as pd

from src import bronze, gold, reportes, silver
from src.utils import BRONZE, GOLD, RAW, REPORTES, SILVER, leer_por_partes


def correr_pipeline() -> None:
    if not any(RAW.glob("recorridos-realizados-*.zip")):
        sys.exit(f"No hay archivos en {RAW}. Ver README.md, sección 'Datos'.")

    inicio = time.time()
    for nombre, capa in (("BRONZE", bronze), ("SILVER", silver), ("GOLD", gold),
                         ("REPORTES", reportes)):
        t = time.time()
        print(f"\n== {nombre} ==")
        capa.ejecutar()
        print(f"  ({time.time() - t:.0f} s)")
    print(f"\nListo en {time.time() - inicio:.0f} s. Reportes en {REPORTES}")


def huella() -> dict:
    """Un hash del contenido de cada tabla y reporte.

    Dejo afuera _fecha_ingesta porque cambia en cada corrida a propósito: es
    la hora en que se cargó el dato.
    """
    resultado = {}
    for ruta in sorted([*BRONZE.rglob("*.parquet"), *SILVER.rglob("*.parquet"),
                        *GOLD.rglob("*.parquet")]):
        h = hashlib.sha256()
        filas = 0
        for parte in leer_por_partes(ruta):
            parte = parte.drop(columns=["_fecha_ingesta"], errors="ignore")
            h.update(pd.util.hash_pandas_object(parte, index=False).to_numpy().tobytes())
            filas += len(parte)
        resultado[str(ruta.relative_to(BRONZE.parent))] = (filas, h.hexdigest()[:16])
    for ruta in sorted(REPORTES.glob("*.csv")):
        resultado[str(ruta.relative_to(BRONZE.parent))] = hashlib.sha256(ruta.read_bytes()).hexdigest()[:16]
    return resultado


def probar_idempotencia() -> None:
    correr_pipeline()
    primera = huella()
    correr_pipeline()
    segunda = huella()
    distintos = [k for k in primera if primera[k] != segunda.get(k)]
    print("\n== IDEMPOTENCIA ==")
    for k, v in primera.items():
        print(f"  {'OK ' if k not in distintos else 'DIF'} {k}: {v}")
    if distintos or primera.keys() != segunda.keys():
        sys.exit("La segunda corrida dio resultados distintos.")
    print("  Las dos corridas dieron exactamente lo mismo.")


if __name__ == "__main__":
    if "--probar-idempotencia" in sys.argv:
        probar_idempotencia()
    else:
        correr_pipeline()
