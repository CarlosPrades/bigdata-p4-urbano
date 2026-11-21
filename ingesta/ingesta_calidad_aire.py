"""Aire actual. Uso: .venv/bin/python ingesta/ingesta_calidad_aire.py."""

import sys
from functools import partial

if __package__:
    from .comun import descargar_capa, ejecutar_fuentes
else:
    from comun import descargar_capa, ejecutar_fuentes

# Esta fuente ofrece la foto actual. El histórico tiene su propio script.
FUENTES = {
    "aire": (partial(descargar_capa, "MedioAmbiente/MapServer/156"), "calidad_aire/estaciones"),
}


if __name__ == "__main__":
    raise SystemExit(ejecutar_fuentes(FUENTES, sys.argv[1:] or ["aire"]))
