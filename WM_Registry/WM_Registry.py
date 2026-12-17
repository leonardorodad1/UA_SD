#Se encarga de permitir alta, baja y consulta de las WS por API REST sobre HTTPS
#el Monitor o aplicacion externa se dara de alta y recibe
#un token caducable, despues lo usará para autenticarse en WM_Central
#el Registry no tiene BD propia, guarda las altas en la BD de la Central a traves de API_Central
#No hacemos que tenga bd propia para no tener que sincronizar las 2 bases 
#
import os
import sys
import ssl
import json
import time
import socket
import secrets
import threading
import requests

#constantes
FORMAT="utf-8"
#certificado y clave privada del Registry
CERT_REGISTRY=os.environ.get("REGISTRY_CERT", "certs/registry_cert.pem")
KEY_REGISTRY=os.environ.get("REGISTRY_KEY", "certs/registry_key.pem")
#clave que tienen que mandar los clientes (Monitor, App externas) en la cabecera X-Api-Key
REGISTRY_API_KEY=os.environ.get("REGISTRY_API_KEY", "")
#clave que mandamos nosotros a API_Central para que acepte las altas y bajas
CENTRAL_API_KEY=os.environ.get("CENTRAL_API_KEY", "")
DURACION_TOKEN=int(os.environ.get("DURACION_TOKEN", "3600")) #segundos que vale un token 
ESPERA=10 #segundos maximos esperando a API_Central

#Lee peticion completa
#luego la separa en metodo ruta cabeceras y cuerpo
#asi distingumos metodos
def leerPeticionHTTP(conn):
    datos=conn.recv(4096)
    while b"\r\n\r\n" not in datos: #todavia no han llegado todas las cabeceras
        trozo=conn.recv(4096)
        if not trozo:
            return None
        datos+=trozo
    cabecera, cuerpo = datos.split(b"\r\n\r\n", 1)
    lineas=cabecera.decode(FORMAT).split("\r\n")
    primera=lineas[0].split(" ")
    if len(primera) < 2:
        return None
    metodo=primera[0]
    ruta=primera[1].split("?")[0]
    cabeceras={}
    for linea in lineas[1:]:
        if ":" in linea:
            nombre, valor = linea.split(":", 1)
            cabeceras[nombre.strip().lower()] = valor.strip()
    longitud=int(cabeceras.get("content-length", "0"))
    while len(cuerpo) < longitud:
        trozo=conn.recv(4096)
        if not trozo:
            break
        cuerpo+=trozo
    return metodo, ruta, cabeceras, cuerpo.decode(FORMAT)


def responderHTTP(conn, codigo, datos):
    cuerpo=json.dumps(datos, ensure_ascii=False).encode(FORMAT)
    cabecera=f"HTTP/1.1 {codigo}\r\nContent-Type: application/json; charset=utf-8\r\n"
    cabecera+=f"Content-Length: {len(cuerpo)}\r\nConnection: close\r\n\r\n"
    conn.sendall(cabecera.encode(FORMAT)+cuerpo)


#Resuelve la peticion de alta de WS
def alta(conn, id_ws, cuerpo,ip):
    #leemos ubicacion del cuerpo json
    datos=json.loads(cuerpo)
    ubicacion=str(datos.get("ubicacion", "")).strip()
    if ubicacion=="":
        responderHTTP(conn, "400 Bad Request", {"error": "Falta la ubicacion"})
        return
    #generamos token y su caducidad
    token=secrets.token_hex(16) #32 caracteres aleatorios imposibles de adivinar
    caduca=time.time()+DURACION_TOKEN
    
    try:
        #hacemos que lo guarde la central
        respuesta=requests.put(f"{URL_API}/api/estaciones/{id_ws}", headers={"X-Api-Key": CENTRAL_API_KEY, "X-Real-IP": ip},
                               json={"ubicacion": ubicacion, "token": token, "caduca": caduca}, timeout=ESPERA)
        #dependiendo de lo que responda la central 
        #registramos la WS o devolvemos error al cliente
    except requests.RequestException:
        print(f"[REGISTRY] Alta de {id_ws} fallida: WM_Central no disponible")
        responderHTTP(conn, "503 Service Unavailable", {"error": "WM_Central no disponible, intentalo mas tarde"})
        return
    if respuesta.status_code!=200:
        print(f"[REGISTRY] Alta de {id_ws} rechazada por la Central: {respuesta.text}")
        responderHTTP(conn, f"{respuesta.status_code} {respuesta.reason}", {"error": respuesta.text})
        return
    print(f"[REGISTRY] {respuesta.text}. Token valido hasta {time.strftime('%d/%m/%Y %H:%M', time.localtime(caduca))}")
    responderHTTP(conn, "200 OK", {"id": id_ws, "ubicacion": ubicacion, "token": token, "caduca": caduca, "mensaje": respuesta.text})

#le pide a la central ->DELETE /estaciones/<id>: baja
#funcion que se encarga de borrar la estacion, 
#asi borramos tb el token
def baja(conn, id_ws,ip):
    try:
        #le pedimos a la central que borre la estacion
        respuesta=requests.delete(f"{URL_API}/api/estaciones/{id_ws}", headers={"X-Api-Key": CENTRAL_API_KEY, "X-Real-IP": ip}, timeout=ESPERA)
    except requests.RequestException:
        #si central no responde -> 503
        responderHTTP(conn, "503 Service Unavailable", {"error": "WM_Central no disponible, intentalo mas tarde"})
        return
    #dependiendo de lo que responda la central -> 200 o 404
    print(f"[REGISTRY] Baja de {id_ws}: {respuesta.text}")
    if respuesta.status_code==200:
        responderHTTP(conn, "200 OK", {"id": id_ws, "mensaje": respuesta.text})
    else:
        responderHTTP(conn, f"{respuesta.status_code} {respuesta.reason}", {"error": respuesta.text})

#le pedimos a central->GET /estaciones/<id>: consulta (sin datos secretos)
#funcion que se encarga de consultar a la central por la estacion pasada
#No devuelve token, la credencial solo se entrega una vez
def consulta(conn, id_ws):
    try:
        respuesta=requests.get(f"{URL_API}/api/estaciones/{id_ws}", timeout=ESPERA)
    except requests.RequestException:
        responderHTTP(conn, "503 Service Unavailable", {"error": "WM_Central no disponible, intentalo mas tarde"})
        return
    if respuesta.status_code!=200:
        responderHTTP(conn, "404 Not Found", {"error": f"La estacion {id_ws} no esta registrada"})
        return
    estacion=respuesta.json()
    responderHTTP(conn, "200 OK", {"id": estacion["id"], "ubicacion": estacion["ubicacion"], "registrada": estacion.get("registrada", False),
                                   "token_caduca": estacion.get("token_caduca"), "estado": estacion["estado"]})

#funcion que se encarga de atender a un cliente (Monitor o aplicacion externa)
#cada cliente se atiende en su propio hilo
def atenderCliente(conn, addr):
    try:
        conn.settimeout(10)#timeout para que no se quede colgado 
        conn=contexto_tls.wrap_socket(conn, server_side=True) #HTTPS para hacer socket seguro
        #asi a partir de ahora todo va con TLS
        peticion=leerPeticionHTTP(conn)
        if peticion is None:
            return
        metodo, ruta, cabeceras, cuerpo = peticion
        partes=ruta.strip("/").split("/") #"/estaciones/WS-01" pasa a ["estaciones", "WS-01"]
        #IP real del cliente
        #el Monitor la manda en X-Real-IP (en Railway addr[0] es la del proxy)
        ip=cabeceras.get("x-real-ip", addr[0])
        print(f"[REGISTRY] {metodo} {ruta} desde {ip}")
        #cualquier aplicacion externa tiene que autenticarse con la clave de API
        
        #si la clave falta o no coincide error
        if REGISTRY_API_KEY=="" or not secrets.compare_digest(cabeceras.get("x-api-key", ""), REGISTRY_API_KEY):
            responderHTTP(conn, "401 Unauthorized", {"error": "Clave de API incorrecta o ausente (cabecera X-Api-Key)"})
        elif len(partes)!=2 or partes[0]!="estaciones" or partes[1]=="":
            responderHTTP(conn, "404 Not Found", {"error": "Ruta no encontrada. Usa /estaciones/<ID>"})
        #si es valida la clave de API, atendemos la peticion segun el metodo
        elif metodo=="PUT":
            alta(conn, partes[1], cuerpo,ip)
        elif metodo=="DELETE":
            baja(conn, partes[1], ip)
        elif metodo=="GET":
            consulta(conn, partes[1])
        #cualquier otro metodo error
        else:
            responderHTTP(conn, "405 Method Not Allowed", {"error": "Metodos: GET, PUT, DELETE"})
    except (ValueError, AttributeError):
        responderHTTP(conn, "400 Bad Request", {"error": "Peticion mal formada"})
    except ssl.SSLError as e:
        print(f"[REGISTRY] Conexion TLS rechazada de {addr[0]}: {e.reason}")
    except OSError as e:
        print(f"[REGISTRY] Error con {addr[0]}: {e}")
    finally:
        conn.close()

######################### MAIN ##########################

if len(sys.argv)==3:
    PUERTO=int(sys.argv[1])
    URL_API=sys.argv[2].rstrip("/") #direccion de API_Central
    
    #en railway la clave privada llega como variable de entorno 
    #la escribimos en su fichero
    if os.environ.get("REGISTRY_KEY_PEM", "")!="":
        fichero=open(KEY_REGISTRY, "w")
        fichero.write(os.environ["REGISTRY_KEY_PEM"])
        fichero.close()
    
    contexto_tls=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)#preparamos tls de servidor
    try:
        contexto_tls.load_cert_chain(CERT_REGISTRY, KEY_REGISTRY)#cargamos ceritifcar y clave
    #si no los encuentra error
    except (OSError, ssl.SSLError) as e:
        print(f"No puedo cargar el certificado del Registry ({CERT_REGISTRY}, {KEY_REGISTRY}): {e}")
        sys.exit(1)
        
    #Si no hay claves se avisa q no se aceptara nada
    if REGISTRY_API_KEY=="" or CENTRAL_API_KEY=="":
        print("AVISO: faltan REGISTRY_API_KEY o CENTRAL_API_KEY. No se aceptaran altas")

    servidor=socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    servidor.bind(("0.0.0.0", PUERTO))
    servidor.listen()
    print(f"[REGISTRY] HTTPS a la escucha en el puerto {PUERTO}. API_Central en {URL_API}")
    #hacemos que sea concurrente y que haya un hilo por cliente
    while True:
        conn, addr=servidor.accept()
        threading.Thread(target=atenderCliente, args=(conn, addr), daemon=True).start()
else:
    print("Argumentos incorrectos. Prueba: python3 WM_Registry.py <Puerto> <URL_API_Central>   (ej: 6443 http://localhost:8080)")

