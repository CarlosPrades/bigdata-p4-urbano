"""Tráfico. Uso: .venv/bin/python ingesta/ingesta_trafico.py [espiras tramos estado]."""

import sys
from functools import partial

# Ambos modos funcionan: ejecutar el archivo o usar python -m ingesta.ingesta_trafico.
if __package__:
    from .comun import descargar_capa, ejecutar_fuentes
else:
    from comun import descargar_capa, ejecutar_fuentes

# partial deja fijada la capa: la descarga se realiza al llamar a la función,
# nunca al importar este archivo desde el recolector.
FUENTES = {
    "espiras": (partial(descargar_capa, "Trafico/MapServer/208"), "trafico/espiras"),
    "tramos": (partial(descargar_capa, "Trafico/MapServer/188"), "trafico/tramos"),
    "estado": (partial(descargar_capa, "Trafico/MapServer/192"), "trafico/estado"),
}


if __name__ == "__main__":
    # Sin argumentos solo recogemos espiras; las otras capas se piden por nombre.
    raise SystemExit(ejecutar_fuentes(FUENTES, sys.argv[1:] or ["espiras"]))
