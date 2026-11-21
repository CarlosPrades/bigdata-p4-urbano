"""Carga única del histórico horario de aire 2016–2022 (apartado 8 de P4).

Uso: .venv/bin/python ingesta/historico_aire.py [--forzar]
No corrige fechas, horas ni medidas: únicamente normaliza nombres de columnas.
"""

import argparse
import logging
import re
import unicodedata

import pyarrow as pa
import pyarrow.parquet as pq

if __package__:
    from .comun import DATA_DIR, get_con_reintentos
else:
    from comun import DATA_DIR, get_con_reintentos

CKAN_URL = "https://opendata.vlci.valencia.es/api/3/action/datastore_search"
# Recursos verificados en las fichas del portal de datos abiertos de Valencia.
RECURSOS = {
    "2016_2021": "4be7248b-9597-4017-89af-82a9b6e2382f",
    "2021_2022": "19b5a1a7-5888-4d3e-b69b-3c1436d64e6e",
}
log = logging.getLogger("historico_aire")


def normalizar_columna(nombre):
    # NFKD separa las tildes; ASCII las elimina. PM2.5 se convierte en pm2_5.
    texto = unicodedata.normalize("NFKD", nombre).encode("ascii", "ignore").decode()
    # Conservamos el guion bajo de '_id' para no confundirlo con la columna 'Id'.
    return re.sub(r"[^a-z0-9_]+", "_", texto.strip().lower())


def descargar_historico(origen, recurso, forzar=False):
    destino = DATA_DIR / "calidad_aire" / "historico" / f"origen={origen}" / "historico.parquet"
    if destino.exists() and not forzar:
        log.info("%s ya existe; se omite (usa --forzar para repetir)", origen)
        return destino

    params = {"resource_id": recurso, "limit": 1000, "offset": 0, "sort": "_id asc"}
    temporal = destino.with_suffix(".parquet.tmp")
    writer = None
    try:
        while True:
            datos = get_con_reintentos(CKAN_URL, params=params).json()
            if not datos.get("success"):
                raise ValueError(f"Error CKAN para {origen}: {datos.get('error')}")
            resultado = datos["result"]
            registros = resultado["records"]
            if not registros:
                raise ValueError(f"Página vacía antes de completar el histórico {origen}")

            if writer is None:
                columnas = {campo["id"]: normalizar_columna(campo["id"])
                            for campo in resultado["fields"]}
                if len(set(columnas.values())) != len(columnas) or "" in columnas.values():
                    raise ValueError("La normalización produce columnas vacías o duplicadas")
                # Esquema explícito: incluso las columnas totalmente nulas son texto.
                esquema = pa.schema([(nombre, pa.string()) for nombre in columnas.values()])
                destino.parent.mkdir(parents=True, exist_ok=True)
                writer = pq.ParquetWriter(temporal, esquema, compression="snappy")

            # No usamos strip(), conversiones numéricas ni análisis de fechas.
            # Los nulos siguen siendo nulos; los demás valores se guardan como texto.
            filas = [
                {nuevo: None if registro.get(viejo) is None else str(registro[viejo])
                 for viejo, nuevo in columnas.items()}
                for registro in registros
            ]
            writer.write_table(pa.Table.from_pylist(filas, schema=esquema))
            params["offset"] += len(registros)
            if params["offset"] >= resultado["total"]:
                break

        writer.close()
        writer = None
        # Solo sustituimos el archivo anterior tras completar todas las páginas.
        temporal.replace(destino)
    finally:
        if writer is not None:
            writer.close()
        temporal.unlink(missing_ok=True)

    log.info("%s: %d filas -> %s", origen, params["offset"], destino)
    return destino


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--forzar", action="store_true", help="Descargar aunque ya exista el Parquet")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    correcto = True
    for origen, recurso in RECURSOS.items():
        try:
            descargar_historico(origen, recurso, args.forzar)
        except Exception:
            log.exception("Fallo en el histórico %s", origen)
            correcto = False
    return 0 if correcto else 1


if __name__ == "__main__":
    raise SystemExit(main())
