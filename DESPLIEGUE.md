# WaterManagement – Guía de despliegue

Esta guía explica cómo se despliega el escenario de la práctica y cómo se comprueba que funciona. Es la misma que seguimos el día de la corrección.

Todo se despliega con **Docker**, desde **PowerShell** y sin abrir ningún IDE ni compilar nada: se clona el repositorio, se copian los secretos y se lanza un script.

## 1. Escenario

```
 PC LAB 1                         Railway (Cloud)                        PC LAB 2
┌──────────────┐        ┌────────────────────────────────┐        ┌──────────────────────────┐
│ WM_FO (fo1)  │        │ WM_Central + SQLite (volumen)  │◄──TLS──│ WM_WS 1 (Monitor+Engine) │
│ WM_FO (fo2)  │◄──────►│ Kafka                          │◄──────►│ WM_WS 2 (Monitor+Engine) │
│ + FO extra   │ Kafka  │ WM_Registry (HTTPS)            │◄─HTTPS─│ + WS extra               │
│ WM_W (clima) │──HTTPS►│ API_Central (REST)             │        └──────────────────────────┘
└──────────────┘        │ Front (Node.js)                │
                        └───────────────┬────────────────┘
                                        │ HTTPS (dominio del Front)
                                 ┌──────┴───────┐
                                 │  Navegador   │  Panel web
                                 └──────────────┘
```

- **Cloud (Railway):** cinco servicios.
  - **WM_Central** (servicio `UA_SD`) con la base de datos SQLite en un volumen montado en `/data`.
  - **Kafka.**
  - **WM_Registry:** alta y baja de estaciones por HTTPS, con token caducable.
  - **API_Central:** API REST pública con el estado del sistema.
  - **Front:** el panel web, en Node.js.

  Todos se vuelven a desplegar solos al hacer push a `master` (CI/CD: VS Code → GitHub → Railway).
- **PC LAB 1:** los operarios de campo (`fo1`, `fo2` y los que se añadan) y **WM_W**, que consulta el clima en OpenWeather.
- **PC LAB 2:** las estaciones de riego (`ws1`, `ws2` y las que se añadan), cada una con su Monitor y su Engine.
- **Navegador:** el panel se abre con el dominio público del Front, sin instalar nada.
- Los dos PCs del laboratorio **no se hablan entre sí**: todo pasa por Railway.

Cómo se habla cada módulo:

| De → a | Canal | Seguridad |
|---|---|---|
| Monitor → WM_Registry | HTTPS (TCP Proxy de Railway) | TLS con el certificado del Registry + clave `X-Api-Key` |
| Monitor → WM_Central | Socket TCP (TCP Proxy) | TLS con el certificado de la Central + token; después, mensajes cifrados con la clave Fernet de la WS |
| Monitor → Engine | Socket local (misma WS) | Por aquí el Monitor le pasa al Engine su clave |
| Central ↔ Engine | Kafka (`wm.ordenes`, `wm.caudal`) | Mensajes cifrados con la clave Fernet de la WS |
| FO ↔ Central | Kafka (`wm.peticiones`, `wm.respuestas`) | Sin cifrar (el enunciado no lo pide) |
| WM_W, Front y Postman → API_Central | HTTPS (dominio de Railway) | HTTPS de Railway |
| WM_Registry y API_Central → WM_Central | HTTP por la red privada de Railway (`watermanagment.railway.internal:8080`) | No sale a Internet, el Registry además manda `CENTRAL_API_KEY` |

## 2. Ficheros que intervienen en el despliegue

```
WM_Central/             Central (Dockerfile, requirements.txt, WM_CENTRAL.py, certs/central_cert.pem)
WM_Registry/            Registry (Dockerfile, requirements.txt, WM_Registry.py, certs/registry_cert.pem)
WM_API_Central/         API REST (Dockerfile, requirements.txt, API_Central.py)
WM_Front/               Panel web en Node.js (Dockerfile, package.json, front.js, public/)
WM_W/                   Clima (Dockerfile, requirements.txt, WM_W.py) + apikey.txt (NO está en GitHub)
WM_FO/                  Operario (Dockerfile, requirements.txt, WM_FO.py, servicios/)
WM_WS/WM_M/             Monitor (Dockerfile, requirements.txt, WM_WS_M.py, certs/ con los dos certificados públicos)
WM_WS/WM_E/             Engine (Dockerfile, requirements.txt, WM_WS_E.py)
docker-compose.fo.yml   PC de operarios: fo1, fo2 y wm_w
docker-compose.ws.yml   PC de estaciones: ws1-monitor, ws1-engine, ws2-monitor, ws2-engine
docker-compose.yml      Todo en un solo PC con un Kafka local (solo para pruebas en casa)
.env                    Direcciones de Railway e IDs de las WS y operarios
secretos.env.example    Plantilla de secretos.env (las claves compartidas)
desplegar.ps1           Despliega un PC entero (estaciones u operarios)
nuevaWS.ps1             Añade UNA estación más sin tocar las demás
nuevoFO.ps1             Añade UN operario más sin tocar los demás
```

### Secretos: lo que NO está en GitHub

Están en el `.gitignore` y se pasan por privado (USB o mensaje):

| Fichero | Contenido | Dónde hace falta |
|---|---|---|
| `secretos.env` (en la raíz) | `REGISTRY_API_KEY` (la que pide el Registry a sus clientes) y `CENTRAL_API_KEY` (la que pide la Central al Registry) | **PC LAB 2** (los Monitor la necesitan para darse de alta) y Railway |
| `WM_W/apikey.txt` | API key de OpenWeather | **PC LAB 1** (WM_W) |
| `WM_Central/certs/central_key.pem` | Clave privada del certificado de la Central | Solo Railway (variable `CENTRAL_KEY_PEM`) y pruebas en local |
| `WM_Registry/certs/registry_key.pem` | Clave privada del certificado del Registry | Solo Railway (variable `REGISTRY_KEY_PEM`) y pruebas en local |
| `credenciales_<ID>.json` | Token de cada WS (lo crea el Monitor al darse de alta) | Se queda en el volumen `credenciales_ws` del PC LAB 2 |

Los certificados públicos (`*_cert.pem`) sí están en GitHub: el Monitor los usa para comprobar que habla con **nuestra** Central y **nuestro** Registry (evita un ataque MITM).

## 3. Parámetros de cada módulo

Ningún dato está fijo en el código: todo se pasa por argumentos o por variables de entorno. En Docker, los compose y los scripts los rellenan con los valores del `.env` y de `secretos.env`.

| Módulo | Argumentos | Variables de entorno |
|---|---|---|
| WM_Central | `<Puerto_socket_TLS> <IP_Kafka> <Puerto_Kafka> [Puerto_API_interna]` (sin el último, 8080) | `CENTRAL_API_KEY`, `CENTRAL_KEY_PEM` (o `CENTRAL_CERT`/`CENTRAL_KEY`), `WM_DB_PATH`, `WM_AUDIT_PATH` |
| WM_Registry | `<Puerto_HTTPS> <URL_WM_Central>` | `REGISTRY_API_KEY`, `CENTRAL_API_KEY`, `REGISTRY_KEY_PEM`, `DURACION_TOKEN` (segundos; por defecto 3600) |
| API_Central | `<Puerto> <URL_WM_Central>` | `PORT` (si existe, manda sobre el argumento) |
| Front | — | `PORT` (por defecto 3000), `API_CENTRAL` (URL de API_Central, **sin barra final**) |
| WM_W | `<URL_API_Central>` | — (lee la API key de `apikey.txt`) |
| WM_WS_M (Monitor) | `<Puerto para el Engine> <IP Central> <Puerto Central> <ID_WS> <URL_Registry>` | `REGISTRY_API_KEY`, `IP_EQUIPO`, `CENTRAL_CERT`, `REGISTRY_CERT` |
| WM_WS_E (Engine) | `<IP_Kafka> <Puerto_Kafka> <IP Monitor> <Puerto Monitor>` | — (la clave se la pasa su Monitor) |
| WM_FO | `<IP_Kafka> <Puerto_Kafka> <ID_Operador> [fichero]` | `IP_EQUIPO` |

`IP_EQUIPO` es la IP real del PC del laboratorio. Los scripts la calculan solos y se usa para que la auditoría de la Central diga desde qué equipo se conecta cada WS y cada FO.

### Fichero `.env`

```
IP_KAFKA=turntable.proxy.rlwy.net                                       # TCP Proxy de Kafka
PUERTO_KAFKA=42333
IP_CENTRAL=centerbeam.proxy.rlwy.net                                    # TCP Proxy de WM_Central (socket TLS)
PUERTO_CENTRAL=45361
WS1_ID=WS-01
WS2_ID=WS-02
OP1_ID=OP-01
OP2_ID=OP-02
URL_REGISTRY=https://turntable.proxy.rlwy.net:15907                     # TCP Proxy de WM_Registry
URL_API_CENTRAL=https://api-central-production-d63b995e.up.railway.app  # dominio de API_Central
IP_EQUIPO=                                                              # vacía: la calcula el script
```

En el `.env` solo hay direcciones e IDs, ningún secreto, así que puede estar en GitHub.

Los IDs de las estaciones tienen que ser **únicos en todo el sistema**: no puede haber dos instancias con el mismo ID, ni en el mismo PC ni en PCs distintos.

## 4. Requisitos del PC del laboratorio (Windows)

- **Docker Desktop** instalado y abierto.
- **Git**, para clonar el repositorio desde PowerShell.
- **Secretos copiados:** `secretos.env` en la raíz del repo (PC LAB 2) y `WM_W\apikey.txt` (PC LAB 1). Si se crean a mano en PowerShell, con `Set-Content -Encoding ascii`, porque un fichero en UTF-16 no se lee bien.
- **No** hace falta Python, Node ni entornos virtuales: cada contenedor lleva su propio Python o Node y sus librerías, que se instalan al construir la imagen.

## 5. Parte Cloud (Railway), que llega ya desplegada

Cada servicio está conectado al repositorio de GitHub (rama `master`), con su carpeta como *Root Directory* para que Railway use su Dockerfile. En Railway, el *Custom Start Command* es el comando **completo** (`python fichero.py argumentos`).

| Servicio | Root Directory | Custom Start Command | Variables | Entrada pública |
|---|---|---|---|---|
| **Kafka** | plantilla `apache/kafka` (KRaft) | — | Dos listeners: interno `kafka.railway.internal:9092` y externo 9094 | TCP Proxy `turntable.proxy.rlwy.net:42333` → 9094 |
| **UA_SD** (WM_Central + SQLite) | `WM_Central` | `python /app/WM_CENTRAL.py 5000 kafka.railway.internal 9092` | `CENTRAL_KEY_PEM`, `CENTRAL_API_KEY` · volumen en `/data` | TCP Proxy `centerbeam.proxy.rlwy.net:45361` → 5000. La API interna (8080) **no** es pública: solo por la red privada `watermanagment.railway.internal:8080` |
| **Registry** | `WM_Registry` | `python WM_Registry.py 6443 http://watermanagment.railway.internal:8080` | `REGISTRY_KEY_PEM`, `REGISTRY_API_KEY`, `CENTRAL_API_KEY`, `DURACION_TOKEN` | TCP Proxy `turntable.proxy.rlwy.net:15907` → 6443 |
| **Api-central** | `WM_API_Central` | `python API_Central.py 8000 http://watermanagment.railway.internal:8080` | `PORT=8000` | Dominio `https://api-central-production-d63b995e.up.railway.app` → 8000 |
| **Front** | `WM_Front` | (ninguno: usa el `CMD` del Dockerfile) | `PORT=3000`, `API_CENTRAL=https://api-central-production-d63b995e.up.railway.app` | Dominio `https://front-production-944fc0f6.up.railway.app` → 3000 (**URL del panel**) |

Por qué cada entrada:
- **Registry por TCP Proxy y no por dominio:** el dominio de Railway pone su propio certificado, y el Monitor ya no podría comprobar el certificado del Registry.
- **Central por TCP Proxy:** el socket de los Monitor no es HTTP; el TLS lo hace la propia Central.
- **API_Central y Front por dominio:** son HTTP normal y Railway les pone HTTPS.
- **Registry y API_Central llegan a la Central por la red privada:** es más rápido, no sale a Internet y la API interna de la Central no queda abierta al público.
- **Las claves privadas van en variables** (`CENTRAL_KEY_PEM`, `REGISTRY_KEY_PEM`), pegadas enteras con las líneas `-----BEGIN PRIVATE KEY-----` y `-----END PRIVATE KEY-----`. Nunca dentro de la imagen ni en GitHub.

Para volver a desplegar se hace push a `master`. No se usa *Redeploy* sobre un despliegue antiguo, porque reconstruye el código viejo. **El día de la corrección no se hace push**: Railway reiniciaría los servicios en mitad de una prueba.

## 6. Despliegue en el laboratorio

### 6.1 Preparar cada PC (los dos)

1. Abrir **Docker Desktop** y esperar a que esté listo.
2. Abrir **PowerShell**, clonar el repositorio y entrar en la carpeta:

   ```powershell
   cd $env:USERPROFILE\Desktop
   git clone https://github.com/leonardorodad1/UA_SD.git
   cd UA_SD
   ```
3. Copiar los secretos:
   - **PC LAB 2:** `secretos.env` en la raíz del repo (junto a `.env`).
   - **PC LAB 1:** `apikey.txt` dentro de `WM_W\`.
4. Revisar el `.env` (direcciones de Railway e IDs de ese PC).
5. Abrir el panel en el navegador (`https://front-production-944fc0f6.up.railway.app`) y dejarlo a la vista.

### 6.2 Lanzar el script `desplegar.ps1`

**PC LAB 2 (estaciones):**
```powershell
powershell -ExecutionPolicy Bypass -File .\desplegar.ps1 -Modo ws
```

**PC LAB 1 (operarios y WM_W):**
```powershell
powershell -ExecutionPolicy Bypass -File .\desplegar.ps1 -Modo fo
```

Al terminar, el script **abre una ventana de PowerShell por cada módulo**: cada Monitor y cada Engine en el PC LAB 2, y cada FO y WM_W en el PC LAB 1. En cada ventana se ve primero lo último que escribió el módulo y después queda conectado el teclado, así que se puede usar su menú directamente.

**La primera vez, cada WS tiene que darse de alta.** En la ventana de su Monitor:
1. Opción **1** (darse de alta en WM_Registry) y escribir la ciudad (por ejemplo `Alicante`). El Monitor recibe su token y lo guarda en `credenciales_<ID>.json`.
2. Opción **3** (autenticarse en WM_Central). Sale `Clave de cifrado recibida y enviada al Engine` y la WS pasa a verde en el panel.

Las credenciales se guardan en el volumen `credenciales_ws`. Las siguientes veces, el Monitor encuentra sus credenciales al arrancar y se autentica solo, mientras el token no haya caducado (`DURACION_TOKEN`).

Opciones del script:

| Opción | Qué hace |
|---|---|
| `-Modo ws` / `-Modo fo` | PC de estaciones o PC de operarios (obligatoria) |
| `-Estaciones WS-03,WS-04,...` | Además de ws1 y ws2, arranca esas estaciones (tienen que estar ya dadas de alta) |
| `-Operarios OP-11,OP-12=servicios.txt,...` | Además de fo1 y fo2, lanza esos operarios, cada uno en su ventana. Con `=fichero` leen ese fichero solos, sin tocar nada |
| `-Pull` | Hace `git pull` antes de desplegar |
| `-NoCache` | Reconstruye las imágenes desde cero |
| `-Parar` | Solo para y borra los contenedores de ese PC (también los extra) |

Ejemplo del escenario en el que se añaden estaciones y operarios aparte de los que se crean siempre por defecto:
```powershell
# PC LAB 2
powershell -ExecutionPolicy Bypass -File .\desplegar.ps1 -Modo ws -Estaciones WS-03,WS-04,WS-05,WS-06,WS-07

# PC LAB 1
powershell -ExecutionPolicy Bypass -File .\desplegar.ps1 -Modo fo -Operarios OP-11=servicios.txt,OP-12=servicios.txt,OP-13=servicios.txt,OP-14=servicios.txt
```

Qué hace el script, por orden:
1. Comprueba que Docker responde.
2. Comprueba los secretos: `secretos.env` con `REGISTRY_API_KEY` (PC LAB 2) o `WM_W\apikey.txt` no vacío (PC LAB 1). Después calcula la IP del PC (`IP_EQUIPO`) para la auditoría.
3. Comprueba con `Test-NetConnection` que el PC llega a Kafka, a la Central y al Registry (PC LAB 2) o a API_Central (PC LAB 1) en Railway. Si no llega, se para y avisa.
4. Muestra el `.env` para revisarlo.
5. Si se le pasa `-Pull`, hace `git pull`, y muestra la versión que se despliega.
6. Para y borra los contenedores anteriores de ese PC.
7. Construye las imágenes **de una en una**. Las dos WS (y los dos FO) comparten imagen y, si se construyen a la vez, Docker da el error `image already exists`.
8. Arranca los contenedores del compose.
9. Arranca las estaciones u operarios extra. En cada estación extra espera a que su Monitor reciba la clave de cifrado antes de lanzar su Engine. Si una WS no está dada de alta, avisa y dice que se añada con `nuevaWS.ps1`.
10. Abre una ventana por módulo.
11. Muestra el estado de todos los contenedores.

> **Importante:** `desplegar.ps1` borra todo lo de ese PC antes de arrancar (paso 6). Con el sistema funcionando **no se vuelve a lanzar**, porque cortaría los riegos en marcha. Para añadir instancias se usan `nuevaWS.ps1` y `nuevoFO.ps1` (apartado 6.3). Las credenciales de las WS **no** se borran: están en el volumen.

**Equivalente manual, sin script:**
```powershell
# PC de estaciones
docker compose -f docker-compose.ws.yml build ws1-monitor
docker compose -f docker-compose.ws.yml build ws1-engine
docker compose -f docker-compose.ws.yml up -d

# PC de operarios
docker compose -f docker-compose.fo.yml build fo1
docker compose -f docker-compose.fo.yml build wm_w
docker compose -f docker-compose.fo.yml up -d
```

### 6.3 Añadir una instancia más con todo funcionando

Las imágenes ya están construidas, así que se añaden instancias sin recompilar y sin parar las demás.

**Una estación nueva (PC LAB 2).** Ejemplo, estación WS-08:
```powershell
powershell -ExecutionPolicy Bypass -File .\nuevaWS.ps1 WS-08
```
1. El script lanza el Monitor (`ws08-monitor`) y lo abre en una ventana propia, mostrando lo que ya ha escrito.
2. Si la WS es nueva, en esa ventana: opción **1** (alta en WM_Registry), la ciudad, y después opción **3** (autenticarse). Si ya estaba dada de alta, se autentica sola con sus credenciales.
3. En cuanto el Monitor recibe la clave de cifrado (espera hasta 120 s), el script lanza el Engine (`ws08-engine`) conectado a su Monitor y lo abre también en su propia ventana. Mientras el Engine no está conectado, la WS aparece en rojo (Leak); cuando se conecta, pasa a verde.
4. Desde la ventana del Engine se usa su menú (Enter = fuga, `r` = riego, `f` = finalizar).

**Un operario nuevo (PC LAB 1):**
```powershell
powershell -ExecutionPolicy Bypass -File .\nuevoFO.ps1 OP-20                  # con menú
powershell -ExecutionPolicy Bypass -File .\nuevoFO.ps1 OP-20 servicios.txt    # lee el fichero solo
```
El fichero se busca en `WM_FO/servicios/`.

Por dentro, los dos scripts leen las direcciones del `.env`, calculan la IP del PC y usan `docker compose run` sobre un servicio que ya existe (`ws1-monitor`, `ws1-engine` o `fo2`) cambiándole los argumentos. Así la nueva instancia usa la misma imagen, los mismos secretos y el mismo volumen de credenciales, entra en la misma red del compose, y el Engine encuentra a su Monitor por el nombre del contenedor.

### 6.4 Todo en un solo PC (solo para pruebas en casa)

`docker-compose.yml` levanta el escenario completo en un PC con un Kafka local: Kafka, Central, Registry, API_Central, Front, WM_W, una WS (`ws01-monitor` + `ws01-engine`) y un FO (`fo01`). Necesita `secretos.env`, las dos claves privadas (`central_key.pem` y `registry_key.pem`, que se montan como volumen de solo lectura) y `WM_W/apikey.txt`.

```powershell
docker compose up -d --build
```
El panel queda en `http://localhost:3000` y API_Central en `http://localhost:8000`.

## 7. Manejo de los módulos

| Qué | Comando |
|---|---|
| Ver todos los contenedores | `docker ps -a` |
| Ver lo que hace un módulo sin entrar | `docker logs -f --tail 20 ws1-engine` |
| Entrar al menú de un módulo | `docker attach fo1` (o `ws1-monitor`, `wm_w`, `ws08-engine`…) |
| Salir sin pararlo | Ctrl+P y después Ctrl+Q (**nunca** Ctrl+C, que lo cierra) |
| Simular un crash (módulo del compose) | `docker compose -f docker-compose.ws.yml kill ws1-monitor` (o `…fo.yml kill fo1`, `kill wm_w`) |
| Levantarlo otra vez | `docker compose -f docker-compose.ws.yml up -d ws1-monitor` y `docker attach ws1-monitor` |
| Simular un crash (instancia extra) | `docker kill ws08-engine` |
| Levantarla otra vez | `docker start -ai ws08-engine` |
| Apagar un PC | `powershell -ExecutionPolicy Bypass -File .\desplegar.ps1 -Modo ws -Parar` (o `-Modo fo`) |
| Tirar un servicio de Railway | Servicio → *Deployments* → en el activo **⋮ → Remove** (la BD y las variables se conservan) |
| Volver a levantarlo | En ese mismo despliegue, **⋮ → Redeploy** |

Para simular caídas se usa `kill`: para el contenedor de golpe pero lo conserva, así el Engine encuentra su `riego_en_curso.json` al volver y manda lo que había regado. `down` borra el contenedor y ese fichero.

Los operarios lanzados con `nuevoFO.ps1` o con `-Operarios` se borran al pararlos (`--rm`). Para recuperarlos se lanza otra vez el mismo ID (`.\nuevoFO.ps1 OP-11`): como el grupo de Kafka es fijo por operario, recibe el resultado de su riego.

### Menú del Monitor (WM_WS_M)
1. Darse de alta en WM_Registry (pide la ciudad; recibe el token).
2. Darse de baja en WM_Registry.
3. Autenticarse en WM_Central (recibe la clave de cifrado y se la pasa al Engine).
4. Ver estado de la estación.
5. Simular cambio de clave en la estación (prueba de "mensajes no comprensibles"; pulsarla otra vez la restaura).
6. Salir.

### Teclas del Engine (menú de la WS)
- **Enter:** alterna OK / KO (simula una fuga).
- **`r` + Enter:** pide un riego desde la propia estación.
- **`f` + Enter:** termina el riego en curso.

### Menú del FO
1. Solicitar riego (estación y segundos).
2. Leer servicios de un fichero (por ejemplo `servicios/servicios.txt`, una línea por riego: `WS-01#10`).
3. Ver estaciones disponibles.
4. Salir.

### Menú de WM_W
1. Ver el clima de las estaciones.
2. Cambiar la ciudad de una estación (cambia su ubicación en la Central).
3. Salir.

### Panel web (Front)
Marcar una o varias estaciones (o *Select all*) y usar la barra de órdenes: *Start watering* (con los segundos), *Put out of service*, *Activate*, *Stop watering* y *Reset keys* (revoca la clave de cifrado: la WS pasa a Out of Service hasta que su Monitor se autentica otra vez con la opción 3).

### API REST (Postman o navegador)
- **WM_Registry** (`https://turntable.proxy.rlwy.net:15907`): `PUT`, `GET` y `DELETE /estaciones/<ID>`, con la cabecera `X-Api-Key: <REGISTRY_API_KEY>`. El alta lleva el cuerpo JSON `{"ubicacion": "Elche"}`. En Postman hay que desactivar *Settings → SSL certificate verification*, porque el certificado es nuestro (autofirmado).
- **API_Central** (`https://api-central-production-d63b995e.up.railway.app`): `GET /api/estado`, `/api/estaciones`, `/api/estaciones/<ID>`, `/api/riegos`, `/api/operadores`, `/api/auditoria`; `POST /api/ordenes` (`{"accion": "START", "ws": "WS-01", "tiempo": 10}`; acciones START, BLOCK, ACTIVATE, STOP y REVOKE).

### Qué reiniciar según lo que cambie

| Si cambia | Qué se hace |
|---|---|
| `WM_FO.py` o `WM_W.py` | Volver a lanzar `desplegar.ps1 -Modo fo` en el PC 1 |
| `WM_WS_M.py` o `WM_WS_E.py` | Volver a lanzar `desplegar.ps1 -Modo ws` en el PC 2 |
| `WM_CENTRAL.py`, `WM_Registry.py`, `API_Central.py` o el Front | Commit y push a `master`: Railway redespliega el servicio |
| El `.env`, `secretos.env` o `apikey.txt` | Volver a lanzar el script del PC afectado (no hace falta `-NoCache`) |
| Una variable de Railway | Railway redespliega ese servicio al guardar la variable |
