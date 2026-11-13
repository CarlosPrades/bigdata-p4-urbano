# Flujo NiFi: captura de espiras

`flujo-espiras.json` es la definición exportada con **Download flow definition**
de Apache NiFi 1.28.1 para la ampliación del apartado 9 de la práctica P4.

```text
InvokeHTTP → EvaluateJsonPath → SplitJson → UpdateAttribute → PutFile
```

Consulta la capa 208 de tráfico del Geoportal de Valencia, extrae `$.features`
y guarda un JSON por punto de medida, con fecha UTC e identificador único.
InvokeHTTP está configurado para ejecutarse cada hora al arrancarlo.

## Reutilizar la definición

Importa `flujo-espiras.json` al crear un Process Group en NiFi. No es necesario
importarlo de nuevo en la instancia actual: el flujo ya existe y funciona.

- La exportación incluye el servicio `Geoportal ACCV TLS`, pero no sus contraseñas.
- En otra instancia, prepara un truststore PKCS12 con la raíz ACCVRAIZ1 de una
  fuente de confianza, en `/opt/nifi/nifi-current/conf/geoportal-truststore.p12`.
- Configura su contraseña en el servicio TLS y habilítalo antes de arrancar el flujo.
- Comparte `./data/raw/nifi` del proyecto con
  `/opt/nifi/nifi-current/data/raw/nifi` del contenedor, como en `docker-compose.yml`.
- Las relaciones de error se terminan automáticamente en esta práctica; para
  producción deben conectarse a registro de errores o reintentos.

La exportación no contiene el truststore, credenciales de acceso ni datos descargados.
