# Proyecto 4 · Big Data urbano (Valencia)

> Proyecto del módulo Big Data aplicado. Integración de datos urbanos abiertos de Valencia para su procesamiento y posterior análisis predictivo.

## Descripción y objetivo

Pipeline completo de ingeniería de datos (batch + streaming) sobre datos abiertos de tráfico, calidad del aire y meteorología de Valencia. Los datos se cruzan con Spark y el proyecto termina con dos modelos predictivos: uno principal de NO₂ horario y uno secundario de intensidad de tráfico.

Este es el alcance objetivo del proyecto. **Actualmente hay un recolector Python de tráfico, aire y meteorología con salida Parquet, registro CSV e ingestas independientes, además del histórico de aire 2016–2022 descargado.** El flujo Apache NiFi captura tráfico en JSON. La programación con `cron`, el streaming, MongoDB, Spark y los modelos predictivos siguen pendientes.

La documentación de este bloque sigue la [práctica P4 — Datos abiertos urbanos y ampliación NiFi](https://luisgarciabonifaz.github.io/BigData/bloque-01-ingesta-batch/08-practica-p4-datos-abiertos/). La ampliación con NiFi **no sustituye** al recolector Python principal solicitado en el ejercicio.

## Arquitectura

```mermaid
graph LR
    A["AEMET OpenData"] --> B["Ingesta Python (batch)"]
    B --> C["Data Lake local: data/raw"]
    D["Geoportal: tráfico, capa 208"] --> N["Apache NiFi: captura JSON"]
    N --> C
    P["Tráfico, aire y meteorología"] --> E["Recolector Python multifuente: Parquet y registro CSV"]
    E --> C
    K["CKAN: histórico de aire 2016–2022"] --> L["Carga única Python: Parquet de texto"]
    L --> C
    P -.-> F["Pendiente: streaming y MongoDB"]
    C -.-> G["Pendiente: Spark (batch)"]
    F -.-> G
    G --> H["Datos preparados: data/curated"]
    H --> I["IA: NO₂ horario e intensidad de tráfico"]
    I --> J["Visualización y evaluación"]
```

*Las ingestas Python actuales y del histórico guardan Parquet; NiFi guarda JSON. Las entradas discontinuas indican etapas pendientes; las transformaciones posteriores y los modelos siguen siendo el diseño objetivo.*

## Fuentes de datos

| Fuente | URL / origen | Formato | Frecuencia de actualización | Licencia / condiciones de uso | Última ingesta |
| --- | --- | --- | --- | --- | --- |
| AEMET OpenData | [Observaciones de la estación 8416](https://opendata.aemet.es/opendata/api/observacion/convencional/datos/estacion/8416) | JSON mediante dos peticiones REST, con API key; salida Parquet | Observaciones horarias recientes (~24 h) | Citar a AEMET y consultar sus condiciones de uso | `2026-11-21`: 13 observaciones |
| Tráfico de Valencia | [Consulta de puntos de medida, capa 208](https://geoportal.valencia.es/server/rest/services/OPENDATA/Trafico/MapServer/208/query?where=1%3D1&outFields=*&f=geojson) · [Ficha ArcGIS y campos](https://geoportal.valencia.es/server/rest/services/OPENDATA/Trafico/MapServer/208?f=pjson) | ArcGIS JSON en Python, GeoJSON en NiFi; sin API key | Cada hora para espiras, según el enunciado; captura NiFi configurada cada hora | Revisar las condiciones del Geoportal y citar al Ayuntamiento de Valencia; licencia concreta pendiente de documentar | Python `2026-11-21`: 1.209 filas; NiFi `2026-11-13`: 1.209 por captura |
| Calidad del aire | [Consulta de estaciones, capa 156](https://geoportal.valencia.es/server/rest/services/OPENDATA/MedioAmbiente/MapServer/156/query?where=1%3D1&outFields=*&f=geojson) · [Ficha ArcGIS y campos](https://geoportal.valencia.es/server/rest/services/OPENDATA/MedioAmbiente/MapServer/156?f=pjson) | ArcGIS JSON; sin API key; salida Parquet | Horaria en origen, según el enunciado | Revisar las condiciones del Geoportal y citar al Ayuntamiento de Valencia; licencia concreta pendiente de documentar | `2026-11-21`: 11 filas |
| Histórico de aire | CKAN: recursos `4be7248b-9597-4017-89af-82a9b6e2382f` (2016–2021) y `19b5a1a7-5888-4d3e-b69b-3c1436d64e6e` (2021–2022), mediante [datastore_search](https://opendata.vlci.valencia.es/api/3/action/datastore_search) | JSON paginado; sin API key; Parquet con columnas de texto | Carga única | Consultar las condiciones de las fichas CKAN y citar al Ayuntamiento | Descargado: 449.026 y 201.480 filas |

**Alcance de la muestra local:** el JSON fechado el `2026-10-14` es una predicción municipal anterior, no una captura del endpoint actual. Las nuevas ingestas AEMET consultan observaciones recientes de la estación `8416`, sin fechas fijas. La alineación temporal y espacial con aire y tráfico queda para el ETL.

### Campos y disponibilidad de histórico

- **Tráfico:** cada `Feature` contiene `id`, `geometry` y `properties`. Se han observado `idpm` (punto de medida), `ih` (intensidad horaria), `fecha_actualizacion`, `hora_actualizacion` y campos de auditoría. Las coordenadas están en `geometry.coordinates`. NiFi conserva los valores originales; el tratamiento de nulos y del centinela `ih = -1` queda para el ETL.
- **Calidad del aire:** la captura propia contiene los atributos originales de las estaciones; el enunciado identifica `nombre`, `no2`, `pm10`, `pm25`, `so2`, `o3`, `co` y `fecha_carg`, entre otros. El histórico horario 2016–2022 se descarga por separado, conservando valores como texto y normalizando solo nombres de columnas.
- **Meteorología:** el script usa el patrón AEMET de dos peticiones: la primera devuelve una URL en `datos` y la segunda descarga las observaciones. Requiere una API key personal. No debe confundirse la observación de la estación con la predicción municipal de Valencia (`46250`).

El Geoportal proporciona la foto actual de tráfico y aire; no se ha implementado una descarga de histórico de tráfico. Ese histórico se construye acumulando capturas y los intervalos perdidos no se recuperan consultando la foto actual.

## Estructura del repositorio

| Carpeta / archivo | Contenido y estado |
| --- | --- |
| `ingesta/ingesta_api.py` | Entrada compatible para recoger AEMET reutilizando la ingesta meteorológica |
| `ingesta/ingesta_trafico.py` | Espiras por defecto; también permite seleccionar tramos y estado |
| `ingesta/ingesta_calidad_aire.py` | Captura actual de las estaciones de aire |
| `ingesta/ingesta_meteo.py` | AEMET por defecto; también permite seleccionar la capa meteo municipal |
| `ingesta/comun.py` | Reintentos HTTP, paginación ArcGIS, Parquet, registro CSV y ejecución independiente |
| `ingesta/recollector/recollector.py` | Coordinador de las fuentes seleccionadas |
| `ingesta/historico_aire.py` | Histórico CKAN paginado, columnas de texto y opción `--forzar` |
| `docker-compose.yml` | Apache NiFi 1.28.1, configuración persistente y montaje de la carpeta de salida |
| `nifi/flujo-espiras.json` | Definición exportada del flujo NiFi, con cinco procesadores y servicio TLS, sin contraseñas |
| `nifi/README.md` | Notas adicionales para reutilizar la definición y configurar su truststore |
| `etl/` | Carpeta local vacía, reservada para las transformaciones y cruces con Spark |
| `dashboard/` | Carpeta local vacía, reservada para visualizaciones y resultados |
| `data/raw/` | Capturas e histórico locales en Parquet, JSON de NiFi y `_registro/ejecuciones.csv`; datos excluidos de Git |
| `data/raw/nifi/` | JSON locales de tráfico, uno por punto de medida y captura; excluidos de Git |
| `data/staged/` | Zona de datos intermedios, actualmente con `.gitkeep` |
| `data/curated/` | Zona de datos preparados para análisis, actualmente con `.gitkeep` |
| `docs/evidencias/` | Captura entregada del flujo NiFi, enlazada en la bitácora |
| `.env.example` | Plantilla con `API_KEY=your_api_key_here`, sin una clave real |
| `.gitignore` | Exclusiones de datos, credenciales, entornos Python, notebooks y volúmenes locales |
| `.venv/` | Entorno Python local, no versionado |
| `README.md` | Documentación de la arquitectura, ejecución y seguimiento |

**Nota:** Git no versiona carpetas vacías. `etl/` y `dashboard/` no aparecerán en un clon hasta que contengan archivos o `.gitkeep`. El proyecto no incluye todavía un archivo de dependencias. Para desplegar el recolector hay que copiar la carpeta `ingesta/` completa y configurar `.env`; no necesita Docker ni Spark.

## Cómo desplegar el entorno

### Requisitos

- Python 3 con los módulos `venv` y `pip` disponibles.
- Docker Engine con Docker Compose, o Docker Desktop con integración WSL, para la ampliación NiFi.
- Conexión a Internet y una clave válida de AEMET OpenData.
- Ejecutar los comandos desde la raíz de este proyecto.

### Preparar Python y la configuración

En Linux o macOS, si no se dispone de un entorno virtual:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install requests pyarrow python-dotenv
```

Estas son las dependencias externas utilizadas por el script actual. Sus versiones todavía no están fijadas en un archivo de dependencias.

Si no existe `.env`, crear una copia de la plantilla:

```bash
cp -n .env.example .env
```

Editar `.env` y sustituir el valor de ejemplo por la clave personal de AEMET:

```dotenv
API_KEY=tu_clave_personal_de_aemet
```

La clave se carga desde `.env` mediante `python-dotenv`; no debe escribirse en el script, publicarse en Git ni aparecer en capturas.

### Ejecutar la ingesta

Para recoger tráfico, aire y AEMET en una sola ejecución:

```bash
python ingesta/recollector/recollector.py espiras aire aemet
```

Cada ingesta puede ejecutarse por separado:

```bash
python ingesta/ingesta_trafico.py
python ingesta/ingesta_calidad_aire.py
python ingesta/ingesta_meteo.py
# Alternativa compatible para recoger solo AEMET:
python ingesta/ingesta_api.py
```

Las capturas se guardan en `data/raw/<fuente>/fecha=AAAA-MM-DD/`, con nombres UTC únicos, columna `captura_utc` y compresión Snappy. Cada fuente registra éxito o error en `data/raw/_registro/ejecuciones.csv`; si falla una, se intentan las demás. `AEMET_API_KEY` también se admite como alternativa a `API_KEY`. Las fuentes adicionales `tramos`, `estado` y `meteo` están implementadas, pero pendientes de prueba real.

Para la carga única del histórico:

```bash
python ingesta/historico_aire.py
# Solo para repetir la descarga aunque los archivos ya existan:
python ingesta/historico_aire.py --forzar
```

Los archivos se guardan en `data/raw/calidad_aire/historico/origen=2016_2021/historico.parquet` y `origen=2021_2022/historico.parquet`. Se han comprobado 449.026 y 201.480 filas, respectivamente, con todas las columnas de texto. Los valores nulos se conservan; no se corrigen fechas ni medidas.

No es necesario desplegar MongoDB o Spark para ejecutar esta primera ingesta; esas etapas todavía no están implementadas.

### Desplegar NiFi

El servicio utiliza `USERNAME` y `PASSWORD` del entorno o del `.env` para las credenciales de NiFi. Son variables distintas de `API_KEY`; `.env.example` todavía solo contiene la plantilla de AEMET. Configurar una contraseña de al menos 12 caracteres y no publicar el `.env`.

```bash
mkdir -p data/raw/nifi
docker compose config --quiet
docker compose up -d nifi
```

Acceder a **https://localhost:8443/nifi/**, usando explícitamente HTTPS. El certificado local de la interfaz es autofirmado; no debe confundirse con el certificado del Geoportal utilizado en la descarga.

El volumen `nifi-data` conserva la configuración del flujo. El montaje `./data/raw/nifi:/opt/nifi/nifi-current/data/raw/nifi` permite ver los JSON desde el proyecto. En una instancia nueva hay que importar la [definición del flujo](nifi/flujo-espiras.json) y preparar el truststore del Geoportal como se indica en las [notas de NiFi](nifi/README.md). No se debe volver a importar sobre la instancia ya configurada, para no duplicar el flujo.

Para una prueba, arrancar primero los procesadores posteriores a InvokeHTTP y ejecutar **Run Once** en InvokeHTTP. Para la captura periódica, arrancar también InvokeHTTP; su intervalo configurado es `1 hour`.

```bash
ls -lh data/raw/nifi/ | head
find data/raw/nifi -maxdepth 1 -type f -name 'trafico_*.json' | wc -l
```

## Bitácora de prácticas

### Bloque 0 · Entorno

- **Objetivo:** preparar el repositorio, el entorno Python y una configuración local sin publicar credenciales.
- **Pasos realizados:** incorporación de `.env.example`, `.gitignore`, script de ingesta y directorios de datos con `.gitkeep`.
- **Problemas encontrados y solución:** los datos descargados y el entorno virtual no deben versionarse; el `.gitignore` actual los excluye y conserva los `.gitkeep` de las zonas de datos.
- **Resultado:** estructura preparada para ejecutar la ingesta con una clave de AEMET local.

### Bloque 1 · Práctica P4: datos abiertos urbanos

#### Recolector Python e histórico de aire

- **Objetivo:** capturar tráfico, aire y observaciones AEMET en Parquet y cargar el histórico horario de aire.
- **Pasos realizados:** separación en tres ingestas con funciones comunes, paginación, reintentos, marca UTC, registro CSV y carga CKAN con opción `--forzar`.
- **Problemas encontrados y solución:** se sustituye la consulta AEMET de fechas fijas y estación `8416Y` por observaciones recientes de `8416`; se evitan sobrescrituras y se conservan intactos los valores del histórico.
- **Resultado:** captura real del `2026-11-21` con 1.209 filas de espiras, 11 de aire y 13 de AEMET, todas con `ok=1`; dos históricos descargados y comprobados. Pruebas simuladas correctas de fallos independientes, paginación y `--forzar`. La programación con cron sigue pendiente.

#### Ampliación NiFi: captura de espiras

- **Objetivo:** consultar la capa 208 de tráfico, extraer sus registros y guardar una captura local para comparar el enfoque visual con Python.
- **Pasos realizados:** despliegue de NiFi 1.28.1, creación y conexión de procesadores, configuración de la consulta GET y del servicio TLS, montaje de la carpeta de salida y exportación del flujo a JSON.

```mermaid
graph LR
    A["InvokeHTTP: GET capa 208"] -->|Response| B["EvaluateJsonPath: $.features"]
    B -->|matched| C["SplitJson: $[*]"]
    C -->|split| D["UpdateAttribute: nombre único con fecha UTC"]
    D -->|success| E["PutFile: data/raw/nifi"]
```

| Procesador | Configuración aplicada |
| --- | --- |
| InvokeHTTP | GET a la URL GeoJSON de la capa 208; `Timer driven`, intervalo `1 hour`; servicio `Geoportal ACCV TLS` |
| EvaluateJsonPath | `Destination = flowfile-content`, `Return Type = json`, propiedad `features = $.features` |
| SplitJson | `JsonPath Expression = $[*]`; un FlowFile por punto de medida |
| UpdateAttribute | `filename = trafico_${now():format('yyyyMMdd_HHmmss_SSS','UTC')}_${uuid}.json` |
| PutFile | Directorio `/opt/nifi/nifi-current/data/raw/nifi`, creación de directorios activada y resolución de conflictos `fail` |

Se añade UpdateAttribute a los cuatro procesadores propuestos por el enunciado para garantizar nombres únicos con fecha y hora UTC. Las relaciones sin uso se terminan automáticamente, incluidas las de error; esta simplificación es válida para la prueba, pero en producción deben existir salidas de registro o reintento.

**Resultado comprobado el 13 de noviembre de 2026:** la prueba del flujo completo generó **1.209 JSON** en una captura. En la comprobación posterior había **2.418 ficheros locales**, repartidos en dos capturas de 1.209 registros, con marcas de nombre de las 20:57 y 20:59 UTC. Se validó que un fichero contiene un objeto `Feature` con `id`, `geometry` y `properties`. Estos datos son locales y están excluidos de Git; no equivalen a un día de recogida programada.

La definición está disponible en [`nifi/flujo-espiras.json`](nifi/flujo-espiras.json), exportada con **Download flow definition**, con cinco procesadores, cuatro conexiones y el servicio TLS. No incluye contraseñas ni el archivo del truststore. Para observar el recorrido de un registro, usar las colas, los contadores y **Data Provenance**. La [captura entregada del flujo NiFi](docs/evidencias/flujo-nifi.png) muestra los cinco procesadores arrancados; los contadores de los últimos cinco minutos están a cero, por lo que la imagen no acredita por sí sola el volumen procesado.

#### Comparación entre Python y NiFi

Comparación cualitativa entre el recolector Python multifuente y el flujo NiFi de tráfico. Ambos se han probado con espiras; no se han medido tiempos de desarrollo ni rendimiento comparativo.

| Aspecto | Recolector Python / script actual | Flujo NiFi |
| --- | --- | --- |
| Tiempo de desarrollo | No cronometrado; peticiones, validación y escritura implementadas en módulos reutilizables | No cronometrado; configuración visual de cinco procesadores, Docker y confianza TLS |
| Facilidad para depurar un fallo | Excepciones, mensajes de terminal, registro CSV persistente y pruebas con respuestas simuladas | Avisos por procesador, logs y Data Provenance; permitieron identificar el fallo de certificado de InvokeHTTP |
| Visibilidad del estado en ejecución | Mensajes de progreso; no hay panel ni contadores por etapa | Contadores de entradas/salidas, colas y estado de cada procesador en la interfaz |
| Facilidad de versionado en Git | Código de texto con diferencias legibles; configuración privada separada en `.env` | Definición JSON exportable, aunque más extensa y con identificadores; las contraseñas se reconfiguran al importar |
| Recursos necesarios en el servidor | Python, `requests`, `python-dotenv` y `pyarrow`; sin Docker ni Spark | Docker y una JVM para NiFi; mantiene una interfaz y repositorios de ejecución; no se ha medido RAM o CPU para compararlos |

Python es la solución principal: guarda un Parquet por fuente y captura, con registro CSV. NiFi demuestra la alternativa visual y guarda un JSON por punto de tráfico y captura con nombre único.

#### Programación y justificación

- **NiFi:** intervalo de una hora para las espiras, coherente con la actualización horaria descrita en la práctica. Se aplica únicamente mientras InvokeHTTP y el resto del flujo están arrancados y la máquina permanece encendida; no se ejecuta mediante `cron`.
- **Python:** el recolector, Parquet y registro CSV ya están implementados. Sigue pendiente justificar y configurar las frecuencias por fuente en `cron` y aportar una captura del programador o evidencia de un día de recogida programada.
- **Disponibilidad:** el histórico de tráfico exige una máquina siempre encendida; las dos capturas manuales no acreditan continuidad ni permiten medir huecos de un día completo.

#### Estado de los entregables de P4

| Requisito | Estado verificable |
| --- | --- |
| Explorar y documentar tráfico, aire y meteorología | Capturas reales de espiras, aire y AEMET; condiciones de uso del Geoportal pendientes de completar |
| Recolector Python independiente con fuentes y fallos independientes | Implementado en `ingesta/recollector/recollector.py`, con tres ingestas y funciones comunes |
| Capturas Parquet por fecha y registro CSV de ejecuciones | Comprobadas para espiras, aire y AEMET el `2026-11-21` |
| Programación con `cron` y evidencia de al menos un día o captura del programador | Pendiente de aportar |
| Histórico de aire 2016–2022, columnas normalizadas y opción `--forzar` | Implementado en `ingesta/historico_aire.py`; ambos Parquet descargados y comprobados |
| Diagrama, bitácora, incidencias y comparación Python/NiFi | Documentados en este README |
| Flujo NiFi funcional y exportación JSON | Prueba local correcta; exportación preparada en `nifi/flujo-espiras.json` |
| Captura del flujo NiFi en ejecución | Incorporada en [`docs/evidencias/flujo-nifi.png`](docs/evidencias/flujo-nifi.png) |
| Código, Compose y exportación incorporados a Git | Se versionan código, configuración y evidencia NiFi; datos descargados y credenciales excluidos |

### Siguientes bloques · Integración, Spark e IA

- **Objetivo:** incorporar tráfico y calidad del aire, preparar los datos y entrenar los modelos de NO₂ e intensidad de tráfico.
- **Pasos realizados:** ingestas Python de tráfico, aire y AEMET, histórico de aire y flujo NiFi; faltan las transformaciones y claves de unión espaciales y temporales.
- **Problemas encontrados y solución:** pendiente de alinear las marcas temporales y resolver las fechas inconsistentes del histórico durante el ETL.
- **Resultado:** streaming, MongoDB, ETL, modelos y visualización pendientes de implementación y evaluación.

## Decisiones técnicas

| Decisión | Alternativa considerada | Motivo |
| --- | --- | --- |
| API REST de AEMET con `requests` | Descarga manual de ficheros | Permite repetir la consulta y controlar errores desde el script |
| Clave en `.env` y plantilla `.env.example` | Clave escrita en el código | Separa la configuración privada del código versionado |
| Conservar valores originales en Parquet y JSON NiFi en `data/raw/` | Limpiar los datos durante la ingesta | Facilita reprocesar el origen; la limpieza queda para el ETL |
| Comenzar por una ingesta batch | Implementar batch y streaming simultáneamente | Permite validar una primera fuente antes de ampliar el flujo |
| Spark y zonas `staged` / `curated` como diseño objetivo | Mezclar datos originales y transformados | Separa las etapas de preparación; su implementación está pendiente |
| NiFi como ampliación, no sustituto del recolector | Resolver toda la práctica únicamente con NiFi | Permite comparar enfoques respetando la solución Python principal del enunciado |
| Nombres UTC con UUID en NiFi | Reutilizar el mismo nombre para todos los fragmentos | Evita colisiones entre puntos de medida y entre capturas |
| Truststore específico para el Geoportal | Desactivar la validación del certificado HTTPS | Permite confiar en ACCV y mantener la validación TLS de la descarga |

## Incidencias resueltas

| Incidencia | Solución / estado |
| --- | --- |
| Faltaba documentar la estructura del repositorio | Se añade la tabla de carpetas y archivos con su estado actual |
| El nodo `Spark (batch)` podía provocar errores de Mermaid | Se entrecomillan los textos de los nodos del diagrama |
| La consulta a AEMET requiere una descarga adicional | El script obtiene la URL `datos` y realiza una segunda petición para recuperar el JSON |
| Era necesario separar las credenciales del código | El script lee `API_KEY` de `.env` y el repositorio ofrece una plantilla sin clave real |
| El puerto publicado no coincidía con el de NiFi | Se unifica el mapeo a `8443:8443`; con `8444:8443` también apareció el rechazo de `localhost:8444` como Host no autorizado |
| El navegador cerraba la conexión usando HTTP | Se utiliza explícitamente `https://localhost:8443/nifi/` |
| El YAML de Compose tenía volúmenes en el bloque incorrecto | Se corrige la indentación, se conserva `volumes: nifi-data:` al final y se valida con `docker compose config --quiet` |
| Los ficheros solo se guardarían dentro del contenedor | Se añade el montaje de `./data/raw/nifi` en la ruta usada por PutFile |
| InvokeHTTP fallaba con `SSLHandshakeException: PKIX path building failed` | Se importa la raíz ACCVRAIZ1 de una fuente de confianza en `conf/geoportal-truststore.p12` y se asocia el servicio `Geoportal ACCV TLS`; se valida una descarga sin desactivar HTTPS |
| Los fragmentos necesitaban nombres únicos y marca temporal | UpdateAttribute asigna fecha UTC y UUID antes de PutFile |

**Pendientes:** configurar cron y aportar evidencia, probar las fuentes adicionales `tramos`, `estado` y `meteo`, completar las condiciones de uso y fijar versiones de dependencias. El JSON antiguo de predicción municipal presenta caracteres mal decodificados; no debe confundirse con las nuevas observaciones AEMET. La limpieza y alineación de los datos quedan para el ETL.

Además de los entregables de P4 pendientes, el flujo NiFi debe mejorar la gestión de errores y comprobar el límite de registros del servidor: realiza una sola consulta y todavía no implementa paginación. La fecha de captura se conserva en el nombre de fichero, pero no se añade una columna `captura_utc` ni se convierte a Parquet.
