"""Meteorología. Uso: .venv/bin/python ingesta/ingesta_meteo.py [aemet meteo]."""

import json
import os
import sys
from functools import partial

if __package__:
    from .comun import descargar_capa, ejecutar_fuentes, get_con_reintentos
else:
    from comun import descargar_capa, ejecutar_fuentes, get_con_reintentos

# Observaciones recientes de la estación 8416, como pide el apartado 5.
AEMET_URL = "https://opendata.aemet.es/opendata/api/observacion/convencional/datos/estacion/8416"


def descargar_aemet():
    """Primero obtenemos la URL temporal y después descargamos los datos."""
    clave = os.getenv("AEMET_API_KEY") or os.getenv("API_KEY")
    if not clave:
        raise ValueError("Configura AEMET_API_KEY (o API_KEY) en .env")
    # La clave viaja en una cabecera para no incluirla en la URL de los errores.
    peticion = get_con_reintentos(AEMET_URL, headers={"api_key": clave}).json()
    if not isinstance(peticion, dict) or peticion.get("estado") != 200:
        raise ValueError("AEMET no ha aceptado la solicitud de observaciones")
    url_datos = peticion.get("datos")
    if not isinstance(url_datos, str) or not url_datos.startswith("https://"):
        raise ValueError("AEMET no ha proporcionado una URL HTTPS de datos")
    respuesta = get_con_reintentos(url_datos)
    # Respetamos la codificación de texto declarada por AEMET.
    registros = json.loads(respuesta.text)
    if not isinstance(registros, list) or not all(isinstance(r, dict) for r in registros):
        raise ValueError("AEMET no ha devuelto una lista de observaciones")
    return registros


FUENTES = {
    "aemet": (descargar_aemet, "meteo/aemet"),
    "meteo": (partial(descargar_capa, "MedioAmbiente/MapServer/157"), "meteo/municipal"),
}


if __name__ == "__main__":
    # Sin argumentos recogemos AEMET; 'meteo' selecciona la capa municipal.
    raise SystemExit(ejecutar_fuentes(FUENTES, sys.argv[1:] or ["aemet"]))
