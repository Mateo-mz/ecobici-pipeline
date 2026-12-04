"""Rutas y funciones que usan varias capas.

Lo separé para no repetir en cada script dónde está cada carpeta ni cómo se
escribe un Parquet de forma segura.
"""
import os
import zipfile
from contextlib import contextmanager
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

RAIZ = Path(__file__).resolve().parent.parent
DATA = RAIZ / "data"
RAW = DATA / "raw"
BRONZE = DATA / "bronze"
SILVER = DATA / "silver"
GOLD = DATA / "gold"
REPORTES = GOLD / "reportes"

ANIOS = [2016, 2019, 2024]

# Tamaño de cada parte al leer (E1). Mi notebook tiene 8 GB de RAM y el archivo de
# 2019 tiene más de 6 millones de filas: leído entero como texto no entra.
# Con 500.000 filas por parte el pico de memoria queda bastante por debajo de 2 GB.
TAMANIO_CHUNK = 500_000


def archivo_recorridos(anio: int) -> Path:
    return RAW / f"recorridos-realizados-{anio}.zip"


def archivo_usuarios(anio: int) -> Path:
    # El portal no usa el mismo nombre todos los años: 2016 va con guiones y
    # 2019/2024 con guiones bajos. Busco el que exista en vez de escribirlo a mano.
    for nombre in (f"usuarios-ecobici-{anio}.csv", f"usuarios_ecobici_{anio}.csv"):
        if (RAW / nombre).exists():
            return RAW / nombre
    raise FileNotFoundError(f"No encuentro el archivo de usuarios de {anio} en {RAW}")


@contextmanager
def abrir_crudo(ruta: Path):
    """Abre un archivo crudo en modo binario, esté o no dentro de un ZIP.

    Devuelve (archivo, nombre_del_csv). Si es un ZIP (B3) elige el único .csv que
    tenga adentro; si hubiera más de uno prefiero cortar con un error antes
    que elegir mal sin avisar.
    """
    if ruta.suffix.lower() == ".zip":
        with zipfile.ZipFile(ruta) as zf:
            csvs = [n for n in zf.namelist()
                    if n.lower().endswith(".csv") and not n.startswith("__MACOSX")]
            if len(csvs) != 1:
                raise ValueError(f"{ruta.name}: esperaba un solo CSV y encontré {csvs}")
            with zf.open(csvs[0]) as f:
                yield f, csvs[0]
    else:
        with open(ruta, "rb") as f:
            yield f, ruta.name


class EscritorParquet:
    """Escribe un Parquet por partes y recién al final lo pone en su lugar.

    Mientras escribe usa un archivo .tmp (B4); cuando termina lo renombra con
    os.replace, que pisa el archivo anterior. Así se logran dos cosas:
      - idempotencia: correr dos veces deja un solo archivo, nunca datos
        agregados al final de uno viejo;
      - si el proceso se corta a la mitad, el Parquet anterior sigue entero.
    """

    def __init__(self, destino: Path, schema: pa.Schema | None = None):
        self.destino = destino
        self.tmp = destino.with_name(destino.name + ".tmp")
        self.schema = schema
        self._writer = None
        self.filas = 0
        destino.parent.mkdir(parents=True, exist_ok=True)

    def escribir(self, df) -> None:
        tabla = pa.Table.from_pandas(df, schema=self.schema, preserve_index=False)
        if self._writer is None:
            self.schema = tabla.schema
            self._writer = pq.ParquetWriter(self.tmp, self.schema)
        self._writer.write_table(tabla)
        self.filas += len(df)

    def cerrar(self) -> int:
        if self._writer is None:
            raise RuntimeError(f"No se escribió ninguna fila en {self.destino}")
        self._writer.close()
        os.replace(self.tmp, self.destino)
        return self.filas

    def __enter__(self):
        return self

    def __exit__(self, tipo_error, *_):
        if tipo_error is None:
            self.cerrar()
        else:
            if self._writer is not None:
                self._writer.close()
            self.tmp.unlink(missing_ok=True)
        return False


def guardar_parquet(df, destino: Path) -> int:
    """Para tablas chicas que entran enteras en memoria."""
    with EscritorParquet(destino) as w:
        w.escribir(df)
    return w.filas


def leer_por_partes(ruta: Path, columnas=None, tamanio: int = TAMANIO_CHUNK):
    """Recorre un Parquet de a pedazos y devuelve DataFrames de pandas."""
    archivo = pq.ParquetFile(ruta)
    for lote in archivo.iter_batches(batch_size=tamanio, columns=columnas):
        yield lote.to_pandas()
