# WaterManagement – Gestión centralizada del riego de parques y jardines

Práctica de Sistemas Distribuidos (SD 26/27) · Grupo 03 · Release 2 (seguridad y API REST)

## Objetivo

Realizar un sistema que simula la gestión de una red de estaciones de riego (en adelante también **"Watering Station"** o **WS**) distribuidas por los parques y jardines de una ciudad, y su uso tanto por el ayuntamiento/gestor de la red como por los operarios de mantenimiento que activan y supervisan el riego sobre el terreno.

El sistema tendrá un registro seguro de las estaciones, una API REST, un panel web independiente, alertas de clima, cifrado de las comunicaciones y auditoría.

## Documentación

- **[Guía de despliegue (DESPLIEGUE.md)](DESPLIEGUE.md):** cómo se despliega el escenario (Railway + 2 PCs de laboratorio con Docker), qué secretos hacen falta, cómo se añaden más estaciones y operarios y cómo se comprueba que funciona.
- **[Prompts de IA (prompts/prompts.md)](prompts/prompts.md):** prompts utilizados durante el desarrollo.
- **[Nombres.txt](Nombres.txt):** integrantes del grupo.

## Arquitectura

```
 PC LAB 1                         Railway (Cloud)                        PC LAB 2
┌──────────────┐        ┌────────────────────────────────┐        ┌──────────────────────────┐
│ WM_FO (1)    │        │ WM_Central + BD SQLite         │◄──TLS──│ WM_WS (1) Monitor+Engine │
│ WM_FO (2)    │◄──────►│ Kafka                          │◄──────►│ WM_WS (2) Monitor+Engine │
│ + FO extra   │ Kafka  │ WM_Registry (HTTPS)            │◄─HTTPS─│ + WS extra               │
│ WM_W (clima) │──HTTPS►│ API_Central (REST)             │        └──────────────────────────┘
└──────────────┘        │ Front (Node.js)                │
                        └───────────────┬────────────────┘
                                        │ HTTPS (dominio del Front)
                                 ┌──────┴───────┐
                                 │  Navegador   │  Panel web
                                 └──────────────┘
```

- **WM_Central:** decide si se autoriza cada riego y es la única que abre la base de datos SQLite. Autentica a las WS por un socket TLS, les da una clave de cifrado única y lleva la auditoría. Ofrece una interfaz de datos interna (red privada de Railway) que usan WM_Registry y API_Central.
- **WM_Registry:** API REST sobre HTTPS para dar de alta, consultar y dar de baja estaciones. Exige una clave de API (`X-Api-Key`) y entrega a cada WS un token que caduca.
- **API_Central:** API REST pública con el estado del sistema (estaciones, riegos, operadores, auditoría) y las órdenes de la Central. La usan el Front, WM_W y cualquier cliente como Postman. Si se cae, el riego sigue funcionando.
- **Front:** panel web en Node.js + Express que solo habla con API_Central. Muestra cada WS con su ID, ubicación, agua suministrada, estado con sus colores, clima, token y clave, y permite iniciar o parar riegos, poner fuera de servicio, activar y revocar claves de una, varias o todas las WS.
- **WM_W:** consulta OpenWeather cada 4 s para la ciudad de cada WS. Si el tiempo es malo, avisa a la Central, que pone la WS fuera de servicio (después de terminar el riego en curso).
- **WM_WS:** cada estación son dos programas. El **Monitor** se da de alta en WM_Registry, se autentica en la Central con su token, le manda un latido cifrado cada 2 s y vigila la salud del Engine cada segundo. El **Engine** riega (electroválvula y caudalímetro simulados) y habla con la Central por Kafka con mensajes cifrados.
- **WM_FO:** el operario pide riegos (a mano o desde un fichero), ve las estaciones disponibles y recibe por Kafka el progreso de su riego.

**Seguridad:** TLS con certificados propios en el socket Monitor ↔ Central y en el Registry, token caducable guardado en la BD como hash SHA-256, cifrado simétrico **Fernet** con una clave distinta por WS en todos los mensajes WS → Central (socket) y Central ↔ Engine (Kafka), revocación de claves desde el panel, registro de auditoría con fecha, IP, autor, acción y descripción.

## Estructura del repositorio

```
WM_Central/       WM_CENTRAL.py, Dockerfile, requirements.txt, certs/central_cert.pem
WM_Registry/      WM_Registry.py, Dockerfile, requirements.txt, certs/registry_cert.pem
WM_API_Central/   API_Central.py, Dockerfile, requirements.txt
WM_Front/         front.js, package.json, Dockerfile, public/ (index.html, panel.css, panel.js)
WM_W/             WM_W.py, Dockerfile, requirements.txt
WM_FO/            WM_FO.py, Dockerfile, requirements.txt, servicios/ (ficheros de riegos)
WM_WS/WM_M/       WM_WS_M.py (Monitor), Dockerfile, requirements.txt, certs/ (certificados públicos de Central y Registry)
WM_WS/WM_E/       WM_WS_E.py (Engine), Dockerfile, requirements.txt
prompts/          prompts.md
docker-compose.fo.yml   Operarios y WM_W (PC LAB 1)
docker-compose.ws.yml   Estaciones (PC LAB 2)
docker-compose.yml      Todo en un solo PC con Kafka local (solo para pruebas)
.env                    Configuración (direcciones de Railway e IDs)
secretos.env.example    Plantilla de los secretos (secretos.env se copiara de alguna forma segura)
desplegar.ps1           Despliega un PC entero del laboratorio (Windows)
nuevaWS.ps1             Añade una estación más sin parar las demás
nuevoFO.ps1             Añade un operario más sin parar los demás
DESPLIEGUE.md           Guía de despliegue
README.md               Este fichero
Nombres.txt             Integrantes
```

## Ejecución rápida

Con la parte Cloud (Railway) desplegada, en cada PC del laboratorio (Windows, con Docker Desktop abierto y red por cable):

```powershell
git clone https://github.com/leonardorodad1/UA_SD.git
cd UA_SD
# copiar los secretos: secretos.env en la raíz (PC LAB 2) y WM_W\apikey.txt (PC LAB 1)

# PC LAB 1 (operarios y WM_W)
powershell -ExecutionPolicy Bypass -File .\desplegar.ps1 -Modo fo

# PC LAB 2 (estaciones)
powershell -ExecutionPolicy Bypass -File .\desplegar.ps1 -Modo ws
```

El script abre una ventana por cada módulo con su menú. Para salir de una sin parar el módulo: Ctrl+P y después Ctrl+Q. La primera vez, en la ventana de cada Monitor: opción 1 (alta en WM_Registry) y opción 3 (autenticarse en la Central).

El panel se abre en el navegador: **https://front-production-944fc0f6.up.railway.app**

Para añadir instancias con todo funcionando, sin recompilar:

```powershell
powershell -ExecutionPolicy Bypass -File .\nuevaWS.ps1 WS-08                 # PC LAB 2
powershell -ExecutionPolicy Bypass -File .\nuevoFO.ps1 OP-20                 # PC LAB 1, con menú
powershell -ExecutionPolicy Bypass -File .\nuevoFO.ps1 OP-20 servicios.txt   # PC LAB 1, leyendo un fichero
```

Todas las opciones (`-Estaciones`, `-Operarios`, `-Parar`…), los servicios de Railway, la API REST y las pruebas están en [DESPLIEGUE.md](DESPLIEGUE.md).

## Tecnologías

Python 3 · Sockets y TLS (`ssl`) · HTTPS y API REST · Apache Kafka (`confluent-kafka`) · SQLite · Fernet (`cryptography`) · Node.js y Express · OpenWeather · Docker y Docker Compose · Railway · GitHub · HTML/CSS/JS.