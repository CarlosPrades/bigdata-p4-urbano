# Proyecto 4 · Big Data urbano (Valencia)

> Proyecto del módulo Big Data aplicado. Integración de datos urbanos abiertos de Valencia para su procesamiento y posterior análisis predictivo.

## Descripción y objetivo

Pipeline completo de ingeniería de datos (batch + streaming) sobre datos abiertos de tráfico, calidad del aire y meteorología de Valencia. Los datos se cruzan con Spark y el proyecto termina con dos modelos predictivos: uno principal de NO₂ horario y uno secundario de intensidad de tráfico.

Este es el alcance objetivo del proyecto. **Actualmente hay una primera ingesta batch de AEMET en Python y un flujo funcional de Apache NiFi para capturar los puntos de medida de tráfico de Valencia (capa 208).** Ambos guardan JSON en `data/raw/`. El recolector Python multifuente exigido por la práctica P4, el guardado en Parquet, el histórico de calidad del aire y su programación con `cron` siguen pendientes, al igual que el streaming, MongoDB, Spark y los modelos predictivos.

La documentación de este bloque sigue la [práctica P4 — Datos abiertos urbanos y ampliación NiFi](https://luisgarciabonifaz.github.io/BigData/bloque-01-ingesta-batch/08-practica-p4-datos-abiertos/). La ampliación con NiFi **no sustituye** al recolector Python principal solicitado en el ejercicio.

## Arquitectura

```mermaid
graph LR
    A["AEMET OpenData"] --> B["Ingesta Python (batch)"]
    B --> C["Data Lake local: data/raw"]
    D["Geoportal: tráfico, capa 208"] --> N["Apache NiFi: captura JSON"]
    N --> C
    P["Tráfico, aire y meteorología"] -.-> E["Pendiente: recolector Python multifuente"]
    E -.-> C
    P -.-> F["Pendiente: streaming y MongoDB"]
    C -.-> G["Pendiente: Spark (batch)"]
    F -.-> G
    G --> H["Datos preparados: data/curated"]
    H --> I["IA: NO₂ horario e intensidad de tráfico"]
    I --> J["Visualización y evaluación"]
```

*Los recorridos AEMET → Python → JSON y tráfico → NiFi → JSON están implementados. Las entradas discontinuas indican etapas pendientes; las transformaciones posteriores y los modelos siguen siendo el diseño objetivo.*

## Fuentes de datos

| Fuente | URL / origen | Formato | Frecuencia de actualización | Licencia / condiciones de uso | Última ingesta |
| --- | --- | --- | --- | --- | --- |
| AEMET OpenData | [API de AEMET](https://opendata.aemet.es/), estación `8416Y` en el script actual | JSON obtenido mediante API REST | Consulta manual de valores climatológicos diarios | Consultar las condiciones de AEMET y citar la procedencia de la información | Existe una descarga local fechada el `2026-10-14`; no acredita la ejecución del endpoint actual |
| Tráfico de Valencia | [Consulta de puntos de medida, capa 208](https://geoportal.valencia.es/server/rest/services/OPENDATA/Trafico/MapServer/208/query?where=1%3D1&outFields=*&f=geojson) · [Ficha ArcGIS y campos](https://geoportal.valencia.es/server/rest/services/OPENDATA/Trafico/MapServer/208?f=pjson) | GeoJSON, array `features`; sin API key | Cada hora para espiras, según el enunciado; captura NiFi configurada cada hora | Revisar las condiciones del Geoportal y citar al Ayuntamiento de Valencia; licencia concreta pendiente de documentar | Prueba del `2026-11-13`: 1.209 registros por captura |
| Calidad del aire | [Consulta de estaciones, capa 156](https://geoportal.valencia.es/server/rest/services/OPENDATA/MedioAmbiente/MapServer/156/query?where=1%3D1&outFields=*&f=geojson) · [Ficha ArcGIS y campos](https://geoportal.valencia.es/server/rest/services/OPENDATA/MedioAmbiente/MapServer/156?f=pjson) | GeoJSON; sin API key | Horaria en origen, según el enunciado | Revisar las condiciones del Geoportal y citar al Ayuntamiento de Valencia; licencia concreta pendiente de documentar | Fuente identificada; ingesta pendiente |

**Alcance de la muestra local:** el JSON fechado el `2026-10-14` contiene una predicción municipal de Valencia. El script actual consulta valores climatológicos diarios de una estación; por tanto, la muestra no corresponde al endpoint actual. Los datos diarios tampoco bastan por sí solos para entrenar un modelo horario de NO₂: habrá que seleccionar y alinear fuentes con la resolución temporal adecuada.

### Campos y disponibilidad de histórico

- **Tráfico:** cada `Feature` contiene `id`, `geometry` y `properties`. Se han observado `idpm` (punto de medida), `ih` (intensidad horaria), `fecha_actualizacion`, `hora_actualizacion` y campos de auditoría. Las coordenadas están en `geometry.coordinates`. NiFi conserva los valores originales; el tratamiento de nulos y del centinela `ih = -1` queda para el ETL.
- **Calidad del aire:** el enunciado identifica `nombre`, `no2`, `pm10`, `pm25`, `so2`, `o3`, `co` y `fecha_carg`, entre otros. Su esquema aún debe verificarse mediante una descarga propia. El histórico horario 2016–2022 requiere una ingesta independiente de los dos recursos indicados en la práctica.
- **Meteorología:** el script usa el patrón AEMET de dos peticiones: la primera devuelve una URL en `datos` y la segunda descarga el conjunto. Requiere una API key personal. No debe confundirse el endpoint climatológico de la estación con la predicción municipal de Valencia (`46250`).

El Geoportal proporciona la foto actual de tráfico y aire; no se ha implementado una descarga de histórico de tráfico. Ese histórico se construye acumulando capturas y los intervalos perdidos no se recuperan consultando la foto actual.

## Estructura del repositorio

| Carpeta / archivo | Contenido y estado |
| --- | --- |
| `ingesta/ingesta_api.py` | Consulta AEMET, valida su respuesta, descarga los datos y los guarda como JSON |
| `docker-compose.yml` | Apache NiFi 1.28.1, configuración persistente y montaje de la carpeta de salida |
| `nifi/flujo-espiras.json` | Definición exportada del flujo NiFi, con cinco procesadores y servicio TLS, sin contraseñas |
| `nifi/README.md` | Notas adicionales para reutilizar la definición y configurar su truststore |
| `etl/` | Carpeta local vacía, reservada para las transformaciones y cruces con Spark |
| `dashboard/` | Carpeta local vacía, reservada para visualizaciones y resultados |
| `data/raw/` | Descargas originales locales; `.gitkeep` versionado y JSON excluidos de Git |
| `data/raw/nifi/` | JSON locales de tráfico, uno por punto de medida y captura; excluidos de Git |
| `data/staged/` | Zona de datos intermedios, actualmente con `.gitkeep` |
| `data/curated/` | Zona de datos preparados para análisis, actualmente con `.gitkeep` |
| `.env.example` | Plantilla con `API_KEY=your_api_key_here`, sin una clave real |
| `.gitignore` | Exclusiones de datos, credenciales, entornos Python, notebooks y volúmenes locales |
| `.venv/` | Entorno Python local, no versionado |
| `README.md` | Documentación de la arquitectura, ejecución y seguimiento |

**Nota:** Git no versiona carpetas vacías. `etl/` y `dashboard/` no aparecerán en un clon hasta que contengan archivos o `.gitkeep`. El proyecto no incluye todavía un archivo de dependencias. Las carpetas `recolector/` y `logs/` y el script `ingesta/historico_aire.py` solicitados en la práctica todavía no están implementados.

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
python -m pip install requests python-dotenv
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

Antes de ejecutar, revisar `API_URL` en `ingesta/ingesta_api.py`: actualmente consulta la estación `8416Y` entre `2026-10-15` y `2026-10-29`. El intervalo está fijado en el código y debe ajustarse a fechas ya disponibles en AEMET; no se actualiza automáticamente.

```bash
python ingesta/ingesta_api.py
```

El script realiza dos peticiones: primero solicita a AEMET la URL temporal de los datos y después descarga su contenido. Si la operación termina correctamente, muestra `Ingesta completada correctamente.` y crea:

```text
data/raw/dataset_AAAA-MM-DD.json
```

La fecha del nombre corresponde al día de ejecución, no al período meteorológico consultado. **Una nueva ejecución el mismo día sobrescribe ese archivo.** Conviene comprobar que el JSON contiene los datos esperados: el script valida la respuesta inicial, pero todavía no comprueba el esquema del conjunto descargado.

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

#### Primera ingesta Python de AEMET

- **Objetivo:** descargar información meteorológica mediante API y conservar el resultado original en JSON.
- **Pasos realizados:** carga de `API_KEY` desde `.env`, petición al endpoint, validación del estado y de la URL de descarga, segunda petición y guardado en UTF-8 dentro de `data/raw/`.
- **Problemas encontrados y solución:** el script contempla la ausencia de clave, errores HTTP, respuestas iniciales inesperadas y ausencia de URL de datos, mostrando un mensaje de error. La descarga necesita la segunda petición a la URL facilitada por AEMET.
- **Resultado:** script de ingesta disponible y muestra JSON local de una consulta anterior. Está pendiente verificar una descarga del endpoint climatológico actual con un intervalo válido.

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

La definición está disponible en [`nifi/flujo-espiras.json`](nifi/flujo-espiras.json), exportada con **Download flow definition**, con cinco procesadores, cuatro conexiones y el servicio TLS. No incluye contraseñas ni el archivo del truststore. Para observar el recorrido de un registro, usar las colas, los contadores y **Data Provenance**. Falta incorporar al repositorio la captura de pantalla del flujo en ejecución solicitada como evidencia.

#### Comparación entre Python y NiFi

Comparación cualitativa basada en el script AEMET disponible y el flujo NiFi construido. **Todavía no hay un recolector Python equivalente de tráfico**, por lo que no se presenta una comparación de rendimiento sobre la misma fuente ni tiempos de desarrollo no medidos.

| Aspecto | Recolector Python / script actual | Flujo NiFi |
| --- | --- | --- |
| Tiempo de desarrollo | No cronometrado; requiere programar las peticiones, validación y escritura; falta el recolector multifuente | No cronometrado; configuración visual de cinco procesadores, Docker y confianza TLS |
| Facilidad para depurar un fallo | Excepciones y mensajes de terminal; permite añadir pruebas y logs, pero no hay registro persistente de ejecuciones | Avisos por procesador, logs y Data Provenance; permitieron identificar el fallo de certificado de InvokeHTTP |
| Visibilidad del estado en ejecución | Mensajes de progreso; no hay panel ni contadores por etapa | Contadores de entradas/salidas, colas y estado de cada procesador en la interfaz |
| Facilidad de versionado en Git | Código de texto con diferencias legibles; configuración privada separada en `.env` | Definición JSON exportable, aunque más extensa y con identificadores; las contraseñas se reconfiguran al importar |
| Recursos necesarios en el servidor | Python, `requests` y `python-dotenv` para el script actual; la solución Parquet necesitará `pyarrow` | Docker y una JVM para NiFi; mantiene una interfaz y repositorios de ejecución; no se ha medido RAM o CPU para compararlos |

Python seguirá siendo la solución principal de la práctica; NiFi demuestra la alternativa visual. El script actual guarda un JSON AEMET por día y puede sobrescribirlo, mientras que NiFi guarda un fichero por punto de tráfico y captura con nombre único. Ninguno de esos resultados demuestra todavía el recolector multifuente con Parquet requerido.

#### Programación y justificación

- **NiFi:** intervalo de una hora para las espiras, coherente con la actualización horaria descrita en la práctica. Se aplica únicamente mientras InvokeHTTP y el resto del flujo están arrancados y la máquina permanece encendida; no se ejecuta mediante `cron`.
- **Python:** no se ha incorporado una evidencia de `crontab` ni de un día de recogida programada. Antes de programarlo hay que implementar el recolector independiente, el guardado en Parquet por fecha y el registro de cada fuente en `ejecuciones.csv`, incluso cuando falle una de ellas. Las frecuencias de las demás fuentes siguen pendientes de justificar y configurar.
- **Disponibilidad:** el histórico de tráfico exige una máquina siempre encendida; las dos capturas manuales no acreditan continuidad ni permiten medir huecos de un día completo.

#### Estado de los entregables de P4

| Requisito | Estado verificable |
| --- | --- |
| Explorar y documentar tráfico, aire y meteorología | Parcial: tráfico consultado, AEMET inicial documentado y aire identificado; faltan validaciones y condiciones de uso |
| Recolector Python independiente con fuentes y fallos independientes | Pendiente; solo existe `ingesta/ingesta_api.py` para AEMET |
| Capturas Parquet por fecha y registro CSV de ejecuciones | Pendiente; las salidas actuales son JSON |
| Programación con `cron` y evidencia de al menos un día o captura del programador | Pendiente de aportar |
| Histórico de aire 2016–2022, columnas normalizadas y opción `--forzar` | Pendiente; no existe `ingesta/historico_aire.py` |
| Diagrama, bitácora, incidencias y comparación Python/NiFi | Documentados en este README |
| Flujo NiFi funcional y exportación JSON | Prueba local correcta; exportación preparada en `nifi/flujo-espiras.json` |
| Captura del flujo NiFi en ejecución | Pendiente de guardar como evidencia en el repositorio |
| Código, Compose y exportación incorporados a Git | Revisar y confirmar los cambios antes de entregar; generar archivos no equivale a hacer un commit |

### Siguientes bloques · Integración, Spark e IA

- **Objetivo:** incorporar tráfico y calidad del aire, preparar los datos y entrenar los modelos de NO₂ e intensidad de tráfico.
- **Pasos realizados:** fuente de tráfico probada con NiFi y fuente de aire identificada; faltan su integración en Python y la definición de claves de unión espaciales y temporales.
- **Problemas encontrados y solución:** pendiente de resolver la diferencia entre la resolución diaria de la consulta actual y el objetivo horario del modelo principal.
- **Resultado:** streaming, MongoDB, ETL, modelos y visualización pendientes de implementación y evaluación.

## Decisiones técnicas

| Decisión | Alternativa considerada | Motivo |
| --- | --- | --- |
| API REST de AEMET con `requests` | Descarga manual de ficheros | Permite repetir la consulta y controlar errores desde el script |
| Clave en `.env` y plantilla `.env.example` | Clave escrita en el código | Separa la configuración privada del código versionado |
| Conservar el JSON original en `data/raw/` | Transformar los datos sin conservar el origen | Facilita revisar y reprocesar la respuesta original |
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

**Pendientes:** parametrizar las fechas de consulta, validar el esquema descargado, evitar sobrescrituras si se necesitan varias capturas diarias y fijar versiones de dependencias. La muestra local también presenta caracteres de Valencia mal decodificados; deberá revisarse la codificación antes de utilizarla en análisis. Estas tareas no se dan por resueltas con la actualización del README.

Además de los entregables de P4 pendientes, el flujo NiFi debe mejorar la gestión de errores y comprobar el límite de registros del servidor: realiza una sola consulta y todavía no implementa paginación. La fecha de captura se conserva en el nombre de fichero, pero no se añade una columna `captura_utc` ni se convierte a Parquet.
