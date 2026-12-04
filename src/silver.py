"""Capa Silver: un solo esquema para los tres años, tipos correctos y cuarentena.

Orden del archivo:
  1. Esquemas canónicos (los da el enunciado).
  2. Todo lo que cambia entre años: mapeos de columnas, formatos de fecha, género.
  3. Funciones de limpieza chicas (ids, nombres, números).
  4. Estaciones de 2016: traducir su id al id que usan 2019 y 2024.
  5. Viajes: preparar, reglas de calidad y escritura por partes.
  6. Usuarios.
  7. ejecutar(): corre todo y verifica antes de dar la capa por terminada.

Las decisiones que no estaban en el enunciado están explicadas en DECISIONES.md
con un código (S1, S2...). En el código dejo el mismo código para ubicarlas.
"""
import re
import unicodedata

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from src.utils import ANIOS, BRONZE, SILVER, EscritorParquet, guardar_parquet, leer_por_partes

# =============================================================================
# 1. Esquemas canónicos
# =============================================================================
ESQUEMA_VIAJES = {
    "id_viaje": "string",
    "fecha_hora_inicio": "datetime64[ns]",
    "fecha_hora_fin": "datetime64[ns]",
    "duracion_seg": "Int64",
    "id_estacion_origen": "Int64",
    "nombre_estacion_origen": "string",
    "id_estacion_destino": "Int64",
    "nombre_estacion_destino": "string",
    "id_usuario": "string",
    "anio_fuente": "Int64",
}
ESQUEMA_USUARIOS = {
    "id_usuario": "string",
    "genero": "string",
    "edad": "Int64",
    "fecha_alta": "datetime64[ns]",
    "anio_fuente": "Int64",
}
# La cuarentena guarda las columnas canónicas, el motivo y la fila de bronze de
# donde salió el registro (S9), para poder ir a ver el dato original.
ESQUEMA_CUARENTENA = {**ESQUEMA_VIAJES, "motivo": "string", "fila_bronze": "Int64"}

# =============================================================================
# 2. Lo que cambia entre años (sale de la tabla de la Tarea 1)
# =============================================================================
# Fechas y estaciones se llaman igual los tres años.
_FECHAS_Y_ESTACIONES = {
    "fecha_origen_recorrido": "fecha_hora_inicio",
    "fecha_destino_recorrido": "fecha_hora_fin",
    "id_estacion_origen": "id_estacion_origen",
    "nombre_estacion_origen": "nombre_estacion_origen",
    "id_estacion_destino": "id_estacion_destino",
    "nombre_estacion_destino": "nombre_estacion_destino",
}
# 2016 no trae id de viaje (S1) ni id de usuario. Su duración tampoco la mapeo:
# no coincide con las fechas y la calculo (S3).
MAPEO_VIAJES = {
    2016: {**_FECHAS_Y_ESTACIONES},
    2019: {"Id_recorrido": "id_viaje", "duracion_recorrido": "duracion_seg",
           "id_usuario": "id_usuario", **_FECHAS_Y_ESTACIONES},
    2024: {"id_recorrido": "id_viaje", "duracion_recorrido": "duracion_seg",
           "id_usuario": "id_usuario", **_FECHAS_Y_ESTACIONES},
}
FORMATO_FECHA_VIAJES = {2016: "%Y-%m-%d %H:%M:%S", 2019: "%Y-%m-%d %H:%M:%S",
                        2024: "%Y-%m-%d %H:%M:%S"}

# Años cuyo id de estación es el número público y no el id interno (S2).
ANIOS_CON_ID_PUBLICO = [2016]

MAPEO_USUARIOS = {
    2016: {"id_usuario": "id_usuario", "genero_usuario": "genero", "edad_usuario": "edad",
           "fecha_alta": "fecha_alta", "hora_alta": "hora_alta"},
    2019: {"ID_usuario": "id_usuario", "genero_usuario": "genero", "edad_usuario": "edad",
           "fecha_alta": "fecha_alta", "hora_alta": "hora_alta"},
    2024: {"id_usuario": "id_usuario", "genero_usuario": "genero", "edad_usuario": "edad",
           "fecha_alta": "fecha_alta", "hora_alta": "hora_alta"},
}
# La fecha de alta viene en dos columnas. 2016 usa día-mes-año con año de dos
# cifras y hora de 12 horas con AM/PM ("23-07-16" + "6:26:09 PM").
FORMATO_ALTA = {2016: "%d-%m-%y %I:%M:%S %p", 2019: "%Y-%m-%d %H:%M:%S",
                2024: "%Y-%m-%d %H:%M:%S"}

# Antes de buscar en el diccionario paso el valor a mayúsculas y sin espacios.
# En los datos solo aparecen M, F, MALE, FEMALE, OTHER y vacío; las demás
# variantes son las del enunciado, por si un año nuevo las trae.
MAPEO_GENERO = {
    "F": "F", "FEMALE": "F", "FEMENINO": "F", "MUJER": "F",
    "M": "M", "MALE": "M", "MASCULINO": "M", "HOMBRE": "M",
    "OTHER": "OTRO", "OTRO": "OTRO", "X": "OTRO",
}

TEXTOS_NULOS = {"", "NA"}           # S5
EDAD_MINIMA, EDAD_MAXIMA = 16, 90   # fuera de rango -> nulo (S11)
DURACION_MAXIMA_SEG = 24 * 60 * 60

# Nombres de estación que en realidad son marcadores del sistema (S4).
NOMBRES_MARCADOR = {"ERRONEA", "TEST TECNICO PDM", "OFF BRAUDACCO"}
PATRON_MARCADOR = re.compile(r"^(KP\d+|\d+)$")  # "KP1808000368", "175"

# Distancia máxima para decir que una estación de 2016 y una de 2019/2024 son
# la misma (S2). Las candidatas buenas están a 395 m o menos y la siguiente ya
# está a 702 m; 500 m queda en el medio de ese salto.
DISTANCIA_MAXIMA_M = 500
# Las estaciones de 2016 que no existen después y cuyo id ya lo usa otra
# estación reciben 16000 + id (S2): "16048" se lee como "la 48 de 2016".
BASE_ID_SOLO_2016 = 16_000


# =============================================================================
# 3. Limpieza
# =============================================================================
def validar_esquema(df: pd.DataFrame, esquema: dict) -> None:
    """Corta el programa si las columnas o los tipos no son los del esquema."""
    if list(df.columns) != list(esquema):
        raise ValueError(f"Columnas distintas al esquema:\n  {list(df.columns)}\n  {list(esquema)}")
    distintos = {c: str(df[c].dtype) for c, t in esquema.items() if str(df[c].dtype) != t}
    if distintos:
        raise TypeError(f"Tipos distintos al esquema: {distintos}")


def a_nulo(s: pd.Series) -> pd.Series:
    """Texto vacío y "NA" pasan a nulo (S5). Devuelve dtype string."""
    s = s.astype("string").str.strip()
    return s.mask(s.isin(TEXTOS_NULOS))


def limpiar_id(s: pd.Series) -> pd.Series:
    """'6243BAEcobici' -> '6243'   '992557.0' -> '992557'   '' -> <NA>"""
    s = a_nulo(s).str.replace("BAEcobici", "", regex=False)
    return s.str.replace(r"\.0$", "", regex=True)


def a_entero(s: pd.Series) -> pd.Series:
    """Texto a Int64. Saca el sufijo BAEcobici y las comas de miles de 2019 (S7)
    ('2,814' son 2814 segundos: así coincide con fin - inicio en todas las filas)."""
    s = limpiar_id(s).str.replace(",", "", regex=False)
    return pd.to_numeric(s, errors="coerce").astype("Int64")


def a_fecha(s: pd.Series, formato: str) -> pd.Series:
    # errors="coerce": lo que no se puede leer queda NaT y la regla 1 lo manda
    # a cuarentena. pandas 3 devuelve microsegundos; el esquema pide [ns].
    return pd.to_datetime(a_nulo(s), format=formato, errors="coerce").astype("datetime64[ns]")


def sin_tildes(texto: str) -> str:
    return unicodedata.normalize("NFKD", texto).encode("ascii", "ignore").decode("ascii")


def normalizar_nombre_estacion(s: pd.Series) -> pd.Series:
    """'  005 - Plaza  Italia ' -> 'PLAZA ITALIA'   'Pacífico' -> 'PACIFICO'

    Lo que pide el enunciado (strip, mayúsculas, un solo espacio) más tres
    pasos que necesité para que el mismo lugar se llame igual en todos los
    años (S4): sacar tildes, sacar el número que 2019 y 2024 ponen adelante
    ("005 - ") y dejar en nulo los nombres que son marcadores del sistema.

    Como hay pocos nombres distintos y muchas filas, normalizo cada nombre una
    sola vez y después lo reparto con map. Es bastante más rápido.
    """
    s = a_nulo(s)
    unicos = s.dropna().unique()
    limpio = {}
    for original in unicos:
        n = sin_tildes(original).upper()  # S4
        n = re.sub(r"^\s*\d+\s*-\s*", "", n)   # "005 - PLAZA ITALIA"
        n = re.sub(r"^[\s-]+", "", n)          # "- CIUDAD UNIVERSITARIA II", "-- CDO CHACARITA"
        n = re.sub(r"\s+", " ", n).strip()
        if not n or n in NOMBRES_MARCADOR or PATRON_MARCADOR.match(n):
            n = pd.NA
        limpio[original] = n
    return s.map(limpio).astype("string")


# =============================================================================
# 4. Estaciones de 2016 (S2)
# =============================================================================
def _distancia_m(lat1, lon1, lat2, lon2):
    """Distancia en metros entre dos puntos (fórmula del haversine)."""
    lat1, lon1, lat2, lon2 = map(np.radians, (lat1, lon1, lat2, lon2))
    a = (np.sin((lat2 - lat1) / 2) ** 2
         + np.cos(lat1) * np.cos(lat2) * np.sin((lon2 - lon1) / 2) ** 2)
    return 6_371_000 * 2 * np.arcsin(np.sqrt(a))


def catalogo_estaciones(anio: int) -> pd.DataFrame:
    """Una fila por (id, nombre normalizado) con su ubicación, leída de bronze.

    Uso solo las coordenadas de origen: en 2019 las de destino vienen corridas
    una columna (la longitud tiene la latitud, y la latitud tiene "lat,lon").
    """
    columnas = ["id_estacion_origen", "nombre_estacion_origen",
                "lat_estacion_origen", "long_estacion_origen"]
    partes = []
    for df in leer_por_partes(BRONZE / "recorridos" / f"anio={anio}" / "data.parquet", columnas):
        partes.append(df.value_counts().rename("viajes").reset_index())
    cat = pd.concat(partes).groupby(columnas, as_index=False)["viajes"].sum()
    cat = pd.DataFrame({
        "id": a_entero(cat["id_estacion_origen"]),
        "nombre": normalizar_nombre_estacion(cat["nombre_estacion_origen"]),
        "lat": pd.to_numeric(cat["lat_estacion_origen"], errors="coerce"),
        "lon": pd.to_numeric(cat["long_estacion_origen"], errors="coerce"),
        "viajes": cat["viajes"],
    })
    cat = cat.dropna(subset=["id"])
    return (cat.groupby(["id", "nombre"], dropna=False)
            .agg(lat=("lat", "median"), lon=("lon", "median"), viajes=("viajes", "sum"))
            .reset_index().assign(anio=anio))


def mapear_estaciones_id_publico(anio: int) -> pd.DataFrame:
    """Traduce los ids de estación de `anio` (2016) a los ids de 2019/2024.

    En 2016 el id es el número público de la estación; desde 2019 es un id
    interno. El 11 de 2016 es Tribunales, pero el 11 de 2019 es otra estación.
    Para cada estación de 2016 pruebo, en este orden:
      1. una estación posterior con el mismo nombre a menos de 500 m;
      2. la estación posterior con el mismo id, si está a menos de 500 m
         (es la misma, pero le cambiaron el nombre: ZOOLOGICO -> ECOPARQUE);
      3. si el id no lo usa nadie después, lo dejo como está;
      4. si lo usa otra estación lejana, le doy un id nuevo: 16000 + id.
    """
    viejas = catalogo_estaciones(anio)
    otros = [a for a in ANIOS if a not in ANIOS_CON_ID_PUBLICO]
    nuevas = pd.concat([catalogo_estaciones(a) for a in otros])
    nuevas = (nuevas.groupby(["id", "nombre"], dropna=False)
              .agg(lat=("lat", "median"), lon=("lon", "median"), viajes=("viajes", "sum"))
              .reset_index())
    ids_usados = set(nuevas["id"])

    filas = []
    for v in viejas.itertuples():
        dist = _distancia_m(v.lat, v.lon, nuevas["lat"], nuevas["lon"])
        cerca = nuevas[dist <= DISTANCIA_MAXIMA_M].assign(dist=dist)

        mismo_nombre = cerca[cerca["nombre"] == v.nombre]
        mismo_id = cerca[cerca["id"] == v.id]
        if len(mismo_nombre):
            # Si el nombre aparece con más de un id (PLAZA SAN MARTIN es 19 en
            # 2019 y 536 en 2024) prefiero el que coincide con el id viejo y,
            # si ninguno coincide, el más cercano.
            mismo_nombre = mismo_nombre.assign(otro_id=mismo_nombre["id"] != v.id)
            elegida = mismo_nombre.sort_values(["otro_id", "dist"]).iloc[0]
            nuevo_id, criterio, dist_m = elegida["id"], "MISMO_NOMBRE", elegida["dist"]
        elif len(mismo_id):
            elegida = mismo_id.sort_values("dist").iloc[0]
            nuevo_id, criterio, dist_m = v.id, "MISMO_ID_RENOMBRADA", elegida["dist"]
        elif v.id not in ids_usados:
            nuevo_id, criterio, dist_m = v.id, "ID_LIBRE", np.nan
        else:
            nuevo_id, criterio, dist_m = BASE_ID_SOLO_2016 + v.id, "SOLO_2016", np.nan
        filas.append({"id_original": v.id, "nombre_original": v.nombre,
                      "id_silver": int(nuevo_id), "criterio": criterio,
                      "distancia_m": round(dist_m) if pd.notna(dist_m) else pd.NA})

    mapeo = pd.DataFrame(filas).sort_values("id_original")
    assert mapeo["id_original"].is_unique and mapeo["id_silver"].is_unique, \
        "la traducción de estaciones de 2016 juntó dos estaciones en un mismo id"
    return mapeo


# =============================================================================
# 5. Viajes
# =============================================================================
def preparar_viajes(df: pd.DataFrame, anio: int, primera_fila: int,
                    mapeo_estaciones: dict | None) -> pd.DataFrame:
    """Lleva una parte de bronze al esquema canónico (pasos 2 a 4 de la Tarea 3)."""
    mapeo = MAPEO_VIAJES[anio]
    df = df.rename(columns=mapeo)[list(mapeo.values())]
    formato = FORMATO_FECHA_VIAJES[anio]
    out = pd.DataFrame(index=df.index)

    out["id_viaje"] = ids_de_viaje(df, anio, primera_fila)
    out["fecha_hora_inicio"] = a_fecha(df["fecha_hora_inicio"], formato)
    out["fecha_hora_fin"] = a_fecha(df["fecha_hora_fin"], formato)

    if "duracion_seg" in df:
        out["duracion_seg"] = a_entero(df["duracion_seg"])
    else:  # S3
        segundos = (out["fecha_hora_fin"] - out["fecha_hora_inicio"]).dt.total_seconds()
        out["duracion_seg"] = segundos.round().astype("Int64")

    for lado in ("origen", "destino"):
        ids = a_entero(df[f"id_estacion_{lado}"])
        if mapeo_estaciones is not None:  # S2
            ids = ids.map(mapeo_estaciones).astype("Int64")
        out[f"id_estacion_{lado}"] = ids
        out[f"nombre_estacion_{lado}"] = normalizar_nombre_estacion(df[f"nombre_estacion_{lado}"])

    if "id_usuario" in df:
        out["id_usuario"] = limpiar_id(df["id_usuario"])
    else:
        out["id_usuario"] = pd.Series(pd.NA, index=df.index, dtype="string")
    out["anio_fuente"] = pd.Series(anio, index=df.index, dtype="Int64")

    out = out[list(ESQUEMA_VIAJES)]
    validar_esquema(out, ESQUEMA_VIAJES)
    return out


def ids_de_viaje(df: pd.DataFrame, anio: int, primera_fila: int) -> pd.Series:
    """2019 y 2024 traen id. 2016 no, así que lo armo con el año y el número de
    fila en el archivo (S1): '2016-0000001'. El orden del archivo es fijo, así
    que el id sale igual en cada corrida."""
    if "id_viaje" in df:
        return limpiar_id(df["id_viaje"])
    numeros = np.arange(primera_fila + 1, primera_fila + 1 + len(df))
    return pd.Series([f"{anio}-{n:07d}" for n in numeros], index=df.index, dtype="string")


def marcar_duplicados() -> dict:
    """Primera pasada: qué filas tienen un id_viaje que ya apareció antes.

    La regla 5 mira todo el conjunto, no una parte, así que no puedo
    resolverla parte por parte. Leo solo la columna de id de los tres años, en
    orden 2016 -> 2019 -> 2024, y marco con duplicated(keep="first") (S6).
    Devuelve {anio: array booleano con una posición por fila de bronze}.
    """
    ids, largos = [], {}
    for anio in ANIOS:
        ruta = BRONZE / "recorridos" / f"anio={anio}" / "data.parquet"
        columna_id = next((c for c, v in MAPEO_VIAJES[anio].items() if v == "id_viaje"), None)
        if columna_id is None:
            n = pq.ParquetFile(ruta).metadata.num_rows
            ids.append(ids_de_viaje(pd.DataFrame(index=range(n)), anio, 0))
        else:
            for parte in leer_por_partes(ruta, [columna_id]):
                ids.append(limpiar_id(parte[columna_id]))
        largos[anio] = sum(len(x) for x in ids) - sum(largos.values())

    todos = pd.concat(ids, ignore_index=True)
    # Un id nulo no es "repetido": eso lo controlaría otra regla.
    repetido = (todos.duplicated(keep="first") & todos.notna()).to_numpy()
    resultado, inicio = {}, 0
    for anio in ANIOS:
        resultado[anio] = repetido[inicio:inicio + largos[anio]]
        inicio += largos[anio]
    return resultado


def aplicar_calidad(df: pd.DataFrame, repetido: np.ndarray):
    """Devuelve (validos, cuarentena). Cada fila se queda con el primer motivo."""
    motivo = pd.Series(pd.NA, index=df.index, dtype="string")
    reglas = [
        ("FECHA_INVALIDA", df["fecha_hora_inicio"].isna() | df["fecha_hora_fin"].isna()),
        ("ESTACION_NULA", df["id_estacion_origen"].isna() | df["id_estacion_destino"].isna()),
        ("FIN_ANTERIOR_A_INICIO", df["fecha_hora_fin"] < df["fecha_hora_inicio"]),
        ("DURACION_MAYOR_24H", df["duracion_seg"] > DURACION_MAXIMA_SEG),
        ("DUPLICADO", pd.Series(repetido, index=df.index)),
    ]
    for nombre, condicion in reglas:
        motivo = motivo.mask(motivo.isna() & condicion.fillna(False).astype(bool), nombre)

    validos = df[motivo.isna()]
    cuarentena = df[motivo.notna()].assign(motivo=motivo[motivo.notna()])
    return validos, cuarentena


def procesar_viajes(mapeo_2016: pd.DataFrame) -> dict:
    """Segunda pasada: prepara, valida y escribe silver/viajes y la cuarentena."""
    repetidos = marcar_duplicados()
    traduccion = dict(zip(mapeo_2016["id_original"], mapeo_2016["id_silver"]))
    conteo = {}

    with EscritorParquet(SILVER / "viajes" / "data.parquet") as w_ok, \
         EscritorParquet(SILVER / "viajes_cuarentena" / "data.parquet") as w_cuar:
        for anio in ANIOS:
            ruta = BRONZE / "recorridos" / f"anio={anio}" / "data.parquet"
            columnas = list(MAPEO_VIAJES[anio])
            fila, ok, cuar = 0, 0, 0
            for parte in leer_por_partes(ruta, columnas):
                parte.index = pd.RangeIndex(fila, fila + len(parte))
                canon = preparar_viajes(parte, anio, fila,
                                        traduccion if anio in ANIOS_CON_ID_PUBLICO else None)
                validos, cuarentena = aplicar_calidad(canon, repetidos[anio][fila:fila + len(parte)])
                cuarentena = cuarentena.assign(
                    fila_bronze=pd.array(cuarentena.index, dtype="Int64"))
                validar_esquema(validos, ESQUEMA_VIAJES)
                validar_esquema(cuarentena, ESQUEMA_CUARENTENA)
                w_ok.escribir(validos)
                if len(cuarentena):
                    w_cuar.escribir(cuarentena)
                fila += len(parte)
                ok += len(validos)
                cuar += len(cuarentena)
            conteo[anio] = {"bronze": fila, "silver": ok, "cuarentena": cuar}
            print(f"  viajes {anio}: {fila:,} en bronze -> {ok:,} válidos + {cuar:,} en cuarentena")
    return conteo


# =============================================================================
# 6. Usuarios
# =============================================================================
def preparar_usuarios(anio: int) -> pd.DataFrame:
    df = pd.read_parquet(BRONZE / "usuarios" / f"anio={anio}" / "data.parquet")
    mapeo = MAPEO_USUARIOS[anio]
    df = df.rename(columns=mapeo)[list(mapeo.values())]

    genero = a_nulo(df["genero"]).str.upper().map(MAPEO_GENERO).fillna("DESCONOCIDO")
    edad = pd.to_numeric(a_nulo(df["edad"]), errors="coerce").astype("Int64")
    edad = edad.mask((edad < EDAD_MINIMA) | (edad > EDAD_MAXIMA))  # S11
    alta = a_nulo(df["fecha_alta"]) + " " + a_nulo(df["hora_alta"])

    out = pd.DataFrame({
        "id_usuario": limpiar_id(df["id_usuario"]),
        "genero": genero.astype("string"),
        "edad": edad,
        "fecha_alta": a_fecha(alta, FORMATO_ALTA[anio]),
        "anio_fuente": pd.Series(anio, index=df.index, dtype="Int64"),
    })
    validar_esquema(out, ESQUEMA_USUARIOS)
    return out


def calidad_usuarios(u: pd.DataFrame):
    """id_usuario no nulo y sin repetidos: si un id aparece más de una vez me
    quedo con la fecha_alta más reciente (S12). Lo que se descarta va a
    usuarios_cuarentena con su motivo, igual que en viajes."""
    motivo = pd.Series(pd.NA, index=u.index, dtype="string")
    motivo = motivo.mask(u["id_usuario"].isna(), "ID_NULO")

    # Ordeno de más nuevo a más viejo; con empate de fecha gana el archivo más
    # nuevo. Así el "primero" de cada id es el que se queda.
    orden = u.sort_values(["fecha_alta", "anio_fuente"], ascending=False,
                          na_position="last", kind="stable").index
    repetido = u.loc[orden, "id_usuario"].duplicated(keep="first") & u.loc[orden, "id_usuario"].notna()
    motivo = motivo.mask(motivo.isna() & repetido.reindex(u.index), "DUPLICADO")

    validos = u[motivo.isna()].sort_values(["anio_fuente", "id_usuario"]).reset_index(drop=True)
    cuarentena = u[motivo.notna()].assign(motivo=motivo[motivo.notna()]).reset_index(drop=True)
    return validos, cuarentena


def procesar_usuarios() -> dict:
    todos = pd.concat([preparar_usuarios(a) for a in ANIOS], ignore_index=True)
    validos, cuarentena = calidad_usuarios(todos)
    validar_esquema(validos, ESQUEMA_USUARIOS)
    guardar_parquet(validos, SILVER / "usuarios" / "data.parquet")
    guardar_parquet(cuarentena, SILVER / "usuarios_cuarentena" / "data.parquet")
    assert len(todos) == len(validos) + len(cuarentena)
    assert validos["id_usuario"].is_unique
    print(f"  usuarios: {len(todos):,} en bronze -> {len(validos):,} válidos + "
          f"{len(cuarentena):,} en cuarentena")
    return {"bronze": len(todos), "silver": len(validos), "cuarentena": len(cuarentena)}


# =============================================================================
# 7. Ejecutar y verificar
# =============================================================================
def verificar_silver(conteo: dict) -> None:
    """Paso 6 de la Tarea 3: conciliación, unicidad y esquema de lo guardado."""
    for anio, c in conteo.items():
        assert c["bronze"] == c["silver"] + c["cuarentena"], f"se perdieron filas en {anio}"

    ruta = SILVER / "viajes" / "data.parquet"
    ids = pd.concat(p["id_viaje"] for p in leer_por_partes(ruta, ["id_viaje"]))
    assert ids.is_unique, "id_viaje repetido en silver/viajes"

    muestra = next(leer_por_partes(ruta, tamanio=1000))
    validar_esquema(muestra, ESQUEMA_VIAJES)
    print(f"  verificado: conciliación por año, id_viaje único ({len(ids):,}) y esquema")


def ejecutar() -> dict:
    mapeo_2016 = mapear_estaciones_id_publico(2016)
    SILVER.mkdir(parents=True, exist_ok=True)
    mapeo_2016.to_csv(SILVER / "estaciones_2016_traduccion.csv", index=False)
    print("  estaciones 2016:", mapeo_2016["criterio"].value_counts().to_dict())

    conteo = procesar_viajes(mapeo_2016)
    verificar_silver(conteo)
    usuarios = procesar_usuarios()
    return {"viajes": conteo, "usuarios": usuarios}


if __name__ == "__main__":
    ejecutar()
