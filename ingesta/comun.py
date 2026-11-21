"""Funciones compartidas por las ingestas: HTTP, Parquet y registro CSV."""

import argparse
import csv
import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import requests
from dotenv import load_dotenv

# Las rutas no dependen de dónde se ejecute el comando (importante con cron).
# Para desplegarlo, se necesita la carpeta ingesta completa, no solo el coordinador.
SCRIPT_DIR = Path(__file__).resolve().parent
BASE_DIR = SCRIPT_DIR.parent
load_dotenv(BASE_DIR / ".env")
load_dotenv(SCRIPT_DIR / ".env")
DATA_DIR = BASE_DIR / "data" / "raw"

GEOPORTAL = "https://geoportal.valencia.es/server/rest/services/OPENDATA"
log = logging.getLogger("recollector")


def get_con_reintentos(url, params=None, headers=None, reintentos=3):
    """Reintenta errores de conexión, tiempos de espera, HTTP 429 y 5xx."""
    for intento in range(reintentos):
        try:
            respuesta = requests.get(url, params=params, headers=headers, timeout=60)
            # Los errores 4xx permanentes (p. ej. clave inválida) no se reintentan.
            if respuesta.status_code != 429 and respuesta.status_code < 500:
                respuesta.raise_for_status()
                return respuesta
            respuesta.raise_for_status()
        except (requests.ConnectionError, requests.Timeout):
            if intento == reintentos - 1:
                raise
        except requests.HTTPError as error:
            estado = error.response.status_code
            if (estado != 429 and estado < 500) or intento == reintentos - 1:
                raise
        # Pausa creciente: 10 segundos antes del segundo intento y 20 del tercero.
        time.sleep(10 * (intento + 1))


def descargar_capa(capa):
    """Descarga todas las páginas de una capa ArcGIS, sin limpiar sus valores."""
    url = f"{GEOPORTAL}/{capa}/query"
    params = {
        "where": "1=1",       # Sin filtro: todos los registros.
        "outFields": "*",     # Todos los atributos originales.
        "f": "json",          # JSON de ArcGIS: atributos en 'attributes'.
        "outSR": 4326,        # Coordenadas WGS84, expresadas en grados.
        "resultRecordCount": 1000,
        "resultOffset": 0,    # Posición desde la que comienza cada página.
    }
    registros = []
    while True:
        datos = get_con_reintentos(url, params=params).json()
        # ArcGIS puede devolver un error JSON aunque el HTTP sea 200.
        if not isinstance(datos, dict) or "features" not in datos:
            raise ValueError(f"Respuesta ArcGIS inesperada: {datos}")
        pagina = datos["features"]
        for feature in pagina:
            registro = dict(feature["attributes"])
            geometria = feature.get("geometry")
            if geometria:
                # También conservamos las líneas de tramos/estado sin modificar
                # los atributos; el JSON evita esquemas anidados incompatibles.
                registro["geometria_json"] = json.dumps(geometria)
                if "x" in geometria and "y" in geometria:
                    registro["longitud"] = geometria["x"]
                    registro["latitud"] = geometria["y"]
            registros.append(registro)
        if not datos.get("exceededTransferLimit"):
            return registros
        if not pagina:
            raise ValueError("ArcGIS indica más páginas, pero devuelve una vacía")
        params["resultOffset"] += len(pagina)


def guardar_parquet(registros, ruta, nombre, captura):
    """Guarda una foto con compresión Snappy en una partición diaria UTC."""
    if not registros:
        raise ValueError("La fuente no ha devuelto registros; no se guarda una captura vacía")
    # Unimos las claves porque algunos sensores omiten campos sin lectura.
    columnas = dict.fromkeys(clave for registro in registros for clave in registro)
    filas = [{clave: registro.get(clave) for clave in columnas} for registro in registros]
    tabla = pa.Table.from_pylist(filas)
    tabla = tabla.append_column(
        "captura_utc",
        pa.array([captura] * tabla.num_rows, type=pa.timestamp("us", tz="UTC")),
    )
    carpeta = DATA_DIR / ruta / f"fecha={captura:%Y-%m-%d}"
    carpeta.mkdir(parents=True, exist_ok=True)
    # Los microsegundos evitan sobrescribir dos capturas del mismo segundo.
    destino = carpeta / f"{nombre}_{captura:%Y%m%dT%H%M%S%fZ}.parquet"
    temporal = destino.with_suffix(".parquet.tmp")
    try:
        pq.write_table(tabla, temporal, compression="snappy")
        temporal.replace(destino)  # Solo publicamos el Parquet cuando está completo.
    finally:
        temporal.unlink(missing_ok=True)
    return destino


def registrar(captura, fuente, ok, filas, error=""):
    """Añade un resultado por fuente; ok=1 significa éxito y ok=0, fallo."""
    fichero = DATA_DIR / "_registro" / "ejecuciones.csv"
    fichero.parent.mkdir(parents=True, exist_ok=True)
    nuevo = not fichero.exists() or fichero.stat().st_size == 0
    with fichero.open("a", newline="", encoding="utf-8") as archivo:
        writer = csv.writer(archivo)
        if nuevo:
            writer.writerow(["captura_utc", "fuente", "ok", "filas", "error"])
        writer.writerow([captura.isoformat(), fuente, int(ok), filas, error[:300]])


def recoger(nombre, descargar, ruta):
    """Un fallo en esta fuente no interrumpe la recogida de las demás."""
    captura = datetime.now(timezone.utc)
    try:
        registros = descargar()
        destino = guardar_parquet(registros, ruta, nombre, captura)
    except Exception as error:
        # También protegemos el registro: un disco sin permisos no debe impedir
        # que se intente recoger el resto de fuentes.
        try:
            registrar(captura, nombre, False, 0, str(error))
        except Exception:
            log.exception("No se pudo registrar el fallo de %s", nombre)
        log.exception("Fallo en %s", nombre)
        return False
    try:
        registrar(captura, nombre, True, len(registros))
    except Exception:
        log.exception("Captura guardada, pero no se pudo registrar %s", nombre)
        return False
    log.info("%s: %d filas -> %s", nombre, len(registros), destino)
    return True


def ejecutar_fuentes(fuentes, argv=None):
    """CLI común. Cada fuente asocia una función de descarga con su ruta raw."""
    parser = argparse.ArgumentParser(description="Captura fuentes de P4 en Parquet")
    parser.add_argument("fuentes", nargs="+", choices=list(fuentes),
                        help="Fuentes que se recogerán en esta ejecución")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    correcto = True
    for nombre in args.fuentes:
        # No usamos all() sobre un generador: pararía tras el primer fallo.
        descargar, ruta = fuentes[nombre]
        if not recoger(nombre, descargar, ruta):
            correcto = False
    return 0 if correcto else 1  # cron puede detectar si hubo algún fallo.
