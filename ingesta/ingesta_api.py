"""Entrada AEMET adaptada al apartado 5 de P4.

Uso: .venv/bin/python ingesta/ingesta_api.py
Guarda observaciones recientes de la estación 8416, sin fechas fijas,
en data/raw/meteo/aemet/fecha=AAAA-MM-DD/, y registra el resultado en CSV.
"""

import sys

# Reutilizamos la descarga en dos pasos de ingesta_meteo y las funciones de
# comun: clave desde .env, reintentos, captura_utc, Parquet y registro de errores.
# Ambos modos funcionan: ejecutar este archivo o python -m ingesta.ingesta_api.
if __package__:
    from .comun import ejecutar_fuentes
    from .ingesta_meteo import FUENTES
else:
    from comun import ejecutar_fuentes
    from ingesta_meteo import FUENTES


def main():
    # Este punto de entrada solo recoge AEMET, no la capa meteo municipal.
    return ejecutar_fuentes({"aemet": FUENTES["aemet"]}, sys.argv[1:] or ["aemet"])


if __name__ == "__main__":
    # Devuelve 0 si la captura y su registro funcionan, o 1 si hay un fallo.
    raise SystemExit(main())
