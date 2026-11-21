"""Coordina las tres ingestas, manteniendo sus fallos independientes.

Uso: .venv/bin/python ingesta/recollector/recollector.py espiras aire aemet
"""

import sys
from pathlib import Path

# Permite ejecutar este archivo desde cualquier directorio, también desde cron.
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from ingesta.comun import ejecutar_fuentes
from ingesta.ingesta_calidad_aire import FUENTES as AIRE
from ingesta.ingesta_meteo import FUENTES as METEO
from ingesta.ingesta_trafico import FUENTES as TRAFICO


if __name__ == "__main__":
    # Unimos las fuentes disponibles sin duplicar las funciones de descarga.
    raise SystemExit(ejecutar_fuentes({**TRAFICO, **AIRE, **METEO}))
