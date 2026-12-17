import socket
import sys
import time#para poder preguntar al engine su estado
import os
import ssl
import json
import threading
import urllib.request
import urllib.error
from cryptography.fernet import Fernet #cifrado simetrico con la clave que nos da la Central

#ARGUMENTOS 
# Puerto del servidor de sockets que ofrece a WM_WS_E
# IP y puerto del WM_Central
# ID de la WS: Identificador único con que esa WS está dada de alta en la red.
# URL de WM_Registry (https://...)

#Constantes 
HEADER = 64
FORMAT = 'utf-8'
TIMEOUT_CENTRAL = 3  # segundos máximos esperando a la central
ESPERA_REGISTRY = 10 # segundos máximos esperando al registry
INTERVALO_LATIDO = 2 #cada 2 s avisamos a la central de que seguimos vivos
#certificados publicos de la Central y del Registry
#solo nos funcionara con quien presente estos
CERT_CENTRAL = os.environ.get("CENTRAL_CERT", "certs/central_cert.pem")
CERT_REGISTRY = os.environ.get("REGISTRY_CERT", "certs/registry_cert.pem")
token = None #credencial que nos da Registry
caduca = 0 #cuando caduca el token
clave = None #clave fernet que nos da la Central al autenticarnos
clave_falsa = None #para la prueba de cambiar la clave solo en la estacion 
autenticada = False #True mientras tengamos una clave valida
conn_engine = None
candado_engine = threading.Lock() #el hilo vigilar y el menu hablan con el Engine, esto hace que no se mezclen los mensajes

def send(objeto_socket,msg):
    message = msg.encode(FORMAT)
    msg_length = len(message)
    send_length = str(msg_length).encode(FORMAT)
    send_length += b' ' * (HEADER - len(send_length))
    objeto_socket.send(send_length)
    objeto_socket.send(message)
    
def receive(objeto_socket):
    msg_length=objeto_socket.recv(HEADER).decode(FORMAT)
    if msg_length=="":
        return "" #si engine cierra
    msg_length=int(msg_length)
    return objeto_socket.recv(msg_length).decode(FORMAT)

#Abre un socket TLS con la central, envía msg 
#devuelve la respuesta, None si no se puede
def enviar_a_central(msg):
   
    central = None
    try:
        crudo = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        crudo.settimeout(TIMEOUT_CENTRAL)
        central = contexto_central.wrap_socket(crudo) #socket seguro: verifica el certificado de la Central
        central.connect(ADDR)
        send(central, msg)
        respuesta = central.recv(2048).decode(FORMAT)
        if respuesta == "":
            return None  # la central cerró sin contestar
        return respuesta
    except ssl.SSLCertVerificationError:
        print("\n[MONITOR] El certificado de WM_Central NO es valido. No enviamos nada (posible ataque MITM)")
        return None
    except (OSError, ValueError):
        # OSError cubre ConnectionRefusedError, ConnectionResetError, timeout, errores TLS...
        return None
    finally:
        if central is not None:
            central.close()

#peticion HTTPS al Registry. 
#Devuelve (codigo, datos) o (None, None) si no responde
def peticion_registry(metodo, datos):
    cuerpo = json.dumps(datos).encode(FORMAT) if datos is not None else None
    peticion = urllib.request.Request(f"{URL_REGISTRY}/estaciones/{ID_WS}", data=cuerpo, method=metodo,
                                                                            headers={"X-Api-Key": REGISTRY_API_KEY, "Content-Type": "application/json",
                                               "X-Real-IP": IP_EQUIPO}) #nuestra IP real para la auditoria
    try:
        respuesta = urllib.request.urlopen(peticion, context=contexto_registry, timeout=ESPERA_REGISTRY)
        resultado = (respuesta.status, json.loads(respuesta.read().decode(FORMAT)))
        respuesta.close()
        return resultado
    except urllib.error.HTTPError as e:
        #el Registry ha contestado, pero con un error (401, 404, 503...)
        texto = e.read().decode(FORMAT)
        try:
            return e.code, json.loads(texto)
        except ValueError:
            return e.code, {"error": texto}
    except (urllib.error.URLError, OSError, ValueError):
        return None, None

#clave con la que ciframos 
#la falsa si estamos haciendo la prueba, si no la de la Central
def clave_en_uso():
    if clave_falsa is not None:
        return clave_falsa
    return clave

#todo lo que mandamos a la Central va cifrado
#formato CIFRADO#ID#<mensaje cifrado con Fernet>
#el ID va en claro para que la Central sepa con que clave descifrar

def mensaje_cifrado(texto):
    #con encrypt devolvemos un texto en base64
    cifrado = Fernet(clave_en_uso()).encrypt(texto.encode(FORMAT)).decode(FORMAT)
    return f"CIFRADO#{ID_WS}#{cifrado}"

def guardar_credenciales():
    fichero = open(FICHERO_CREDENCIALES, "w")
    json.dump({"token": token, "caduca": caduca}, fichero)
    fichero.close()

def cargar_credenciales():
    global token, caduca
    if os.path.exists(FICHERO_CREDENCIALES):
        fichero = open(FICHERO_CREDENCIALES)
        datos = json.load(fichero)
        fichero.close()
        token = datos["token"]
        caduca = datos["caduca"]
        
#le pasamos al Engine la clave con la que tiene que cifrar si CLAVE# vacia = se queda sin clave
def enviar_clave_engine():
    if conn_engine is None:
        return #si no esta conectado se la mandamos cuando conecte (hilo vigilar)
    texto = clave_en_uso() if autenticada else None
    try:
        with candado_engine:
            send(conn_engine, f"CLAVE#{texto if texto is not None else ''}")
    except OSError:
        pass #si el Engine se ha caido, el hilo vigilar lo detecta
    
######### opciones del menu #########

def dar_alta():
    global token, caduca
    ubicacion = input("Ubicación (ciudad): ").strip()
    if ubicacion == "" or not all(c.isalpha() or c in " ,-" for c in ubicacion):
        print("Ubicación no válida")
        return
    codigo, datos = peticion_registry("PUT", {"ubicacion": ubicacion})
    if codigo is None:
        print("WM_Registry no responde")
    elif codigo == 200:
        token = datos["token"]
        caduca = datos["caduca"]
        guardar_credenciales()
        print(f"{datos['mensaje']}. Token recibido, válido hasta {time.strftime('%d/%m/%Y %H:%M', time.localtime(caduca))}")
        print("Ahora autentícate en la Central (opción 3)")
    else:
        print(f"WM_Registry rechaza el alta ({codigo}): {datos.get('error')}")

def dar_baja():
    global token, clave, autenticada
    if input(f"¿Seguro que quieres dar de baja {ID_WS}? (Y/N): ").strip().upper() != "Y":
        return
    codigo, datos = peticion_registry("DELETE", None)
    if codigo is None:
        print("WM_Registry no responde")
    elif codigo == 200:
        token = None
        clave = None
        autenticada = False
        if os.path.exists(FICHERO_CREDENCIALES):
            os.remove(FICHERO_CREDENCIALES)
        enviar_clave_engine() #el Engine se queda sin clave
        print(f"{datos['mensaje']}. La estación ya no puede prestar servicio")
    else:
        print(f"WM_Registry rechaza la baja ({codigo}): {datos.get('error')}")

#AUT#ID#TOKEN#IP por el socket TLS. Si va bien la Central nos da la clave de cifrado
def autenticar(mostrar=True):
    global clave, autenticada,clave_falsa
    if token is None:
        print("No tienes credenciales: date de alta primero en WM_Registry (opción 1)")
        return False
    respuesta = enviar_a_central(f"AUT#{ID_WS}#{token}#{IP_EQUIPO}")
    if respuesta is None:
        print("Imposible conectar con WM_Central")
        return False
    partes = respuesta.split("#")
    if len(partes) == 4 and partes[0] == "STATUS" and partes[1] == "OK":
        clave = partes[2]
        clave_falsa = None #si estabamos con la prueba, volvemos a la clave buena
        autenticada = True
        enviar_clave_engine()
        if mostrar:
            print(f"{partes[3]}. Clave de cifrado recibida y enviada al Engine")
        return True
    autenticada = False #token caducado, incorrecto o WS dada de baja: dejamos de mandar latidos
    print(f"La Central deniega la autenticación: {partes[-1]}")
    return False

def ver_estado():
    print(f"   Estación: {ID_WS}")
    if token is None:
        print("   Registro: no registrada en WM_Registry")
    else:
        print(f"   Registro: token {token[:6]}… válido hasta {time.strftime('%d/%m/%Y %H:%M', time.localtime(caduca))}" + (" (CADUCADO)" if caduca < time.time() else ""))
    print(f"   Autenticada en la Central: {'sí' if autenticada else 'no'}")
    print(f"   Engine: {'conectado' if conn_engine is not None else 'sin conectar'}")
    
    if clave_falsa is not None:
        print("   PRUEBA: usando una clave de cifrado distinta de la de la Central")

#prueba de la guia
#cambiar la clave en la estacion y volver a ponerla bien
def simular_clave():
    global clave_falsa
    if not autenticada:
        print("Primero autentícate en la Central (opción 3)")
        return
    if clave_falsa is None:
        clave_falsa = Fernet.generate_key().decode(FORMAT) #una clave valida pero distinta de la de la Central
        print("Clave cambiada SOLO en la estación(WM_M Y WM_E). La Central no entenderá nuestros mensajes")
    else:
        clave_falsa = None
        print("Clave restaurada. La comunicación con la Central se recupera")
    enviar_clave_engine()#el Engine usa la misma clave que el Monitor
    
######### hilo de vigilancia #########

def vigilar():
    global conn_engine, autenticada, clave
    estado_real = "OK"; estado_notificado = "OK"; salud_anterior = None
    central_caida = False
    no_comprensible = False #para avisar una sola vez de que la Central no nos entiende
    ultimo_envio_latido = 0
    while True:
        #si no hay engine conectado probamos a aceptar uno nuevo
        if conn_engine is None:
            try:
                nuevo, addr_engine = servidor.accept()
                nuevo.settimeout(1)
                conn_engine = nuevo
                send(conn_engine, f"ID#{ID_WS}")#volver a enviar la id en caso de que se reconecte
                print(f"\n[MONITOR] Engine conectado desde {addr_engine}")
                if autenticada:
                    enviar_clave_engine()
                    
            except (OSError, ValueError):
                conn_engine = None

        if conn_engine is None:
            salud = "KO"
        else:
            try:
                with candado_engine:
                    send(conn_engine, "CONEXION")
                    salud = receive(conn_engine)
            except (OSError, ValueError):
                salud = ""
            if salud == "": #engine ha cerrado conexion: lo descartamos y aceptaremos su vuelta
                salud = "KO"
                try:
                    conn_engine.close()
                except OSError:
                    pass
                conn_engine = None
        if salud != salud_anterior: #solo imprimimos los cambios, para no tapar el menu
            print(f"\n[MONITOR] Engine responde: {salud}")
            salud_anterior = salud
        estado_real = "OK" if salud == "OK" else "KO"

        if autenticada and time.time()-ultimo_envio_latido >= INTERVALO_LATIDO:
            ultimo_envio_latido = time.time()
            #ciframos mensaje
            resp = enviar_a_central(mensaje_cifrado(f"LATIDO#{ID_WS}"))
            if resp is None:
                if not central_caida:
                    print("\n[MONITOR] Imposible conectar con WM_Central. Reintentando...")
                central_caida = True
            elif resp == "STATUS#ERROR#SIN_CLAVE":
                #la Central no tiene clave para nosotros 
                #hay que autenticarse otra vez
                autenticada = False
                enviar_clave_engine() #el Engine tambien se queda sin clave
                clave = None
                print(f"\n[MONITOR] La Central no tiene clave de cifrado para {ID_WS}. Estación sin servicio")
                print("[MONITOR] Autentícate de nuevo para obtener una clave (opción 3)")
            elif resp == "STATUS#ERROR#NO_COMPRENSIBLE":
                if not no_comprensible:
                    print("\n[MONITOR] Mensajes con WM_Central no comprensibles (las claves no coinciden)")
                no_comprensible = True
            elif resp == "STATUS#ERROR#DISCONNECTED":
                #la Central se ha reiniciado o nos dio por caidos: nos autenticamos otra vez con el token
                print("\n[MONITOR] La Central nos tenía como desconectados. Volvemos a autenticarnos")
                autenticar(False)
                estado_notificado = "OK"
            else:
                if central_caida:
                    print("\n[MONITOR] Conexión con WM_Central restablecida")
                if no_comprensible:
                    print("\n[MONITOR] Mensajes con WM_Central comprensibles de nuevo")
                central_caida = False
                no_comprensible = False

        # Si hay un cambio de salud pendiente de notificar, lo intentamos
        #si la central no nos entiende esperamos
        #mandamos aviso cuando se recupere conex
        if autenticada and not central_caida and not no_comprensible and estado_real != estado_notificado:   
            if estado_real == "KO":
                print(f"\n[MONITOR] Avería en {ID_WS}. Avisando a la Central...")
                msg = f"AVERIA#{ID_WS}#LEAK"
            else:
                print(f"\n[MONITOR] Avería resuelta en {ID_WS}. Pasando de LEAK -> AVAILABLE")
                msg = f"AVERIA#{ID_WS}#AVAILABLE"
            #ciframos mensaje
            resp = enviar_a_central(mensaje_cifrado(msg))
            if resp is None:
                central_caida = True   # NO tocamos estado_notificado: se reintenta
                print("[MONITOR] Imposible conectar con WM_Central. Se reintentará el aviso.")
            elif resp.startswith("STATUS#OK"):
                estado_notificado = estado_real
        time.sleep(1)

########## MAIN ##########

#Encargado de leer los argumentos y pasar el mensaje a la central

if  (len(sys.argv) == 6):
    #puerto que ofrece a engine
    PORT_M=int(sys.argv[1])
    #Ip y puerto de la central
    IP_C = sys.argv[2]
    PORT_C = int(sys.argv[3])
    ADDR = (IP_C, PORT_C)
    ID_WS=sys.argv[4]
    URL_REGISTRY = sys.argv[5].rstrip("/") #direccion de WM_Registry
    FICHERO_CREDENCIALES = f"credenciales_{ID_WS}.json" #el token que nos da el Registry 
    
    #clave de API del Registry
    #variable de entorno o la introduce el usuario
    REGISTRY_API_KEY = os.environ.get("REGISTRY_API_KEY", "")
    if REGISTRY_API_KEY == "":
        REGISTRY_API_KEY = input("Clave de API de WM_Registry: ").strip()
    
    #IP de este equipo para la auditoria de la Central 
    IP_EQUIPO = os.environ.get("IP_EQUIPO", "")
    if IP_EQUIPO == "":
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80)) #con UDP no se envia nada: solo se elige por que red saldriamos
        IP_EQUIPO = s.getsockname()[0]
        s.close()

    #solo aceptamos el certificado de NUESTRA Central y de NUESTRO Registry
    #check_hostname=False porque el nombre cambia entre local y Railway,
    #pero el certificado tiene que ser exactamente el nuestro
    try:
        contexto_central = ssl.create_default_context(cafile=CERT_CENTRAL)
        contexto_central.check_hostname = False
        contexto_registry = ssl.create_default_context(cafile=CERT_REGISTRY)
        contexto_registry.check_hostname = False
    except (OSError, ssl.SSLError) as e:
        print(f"No puedo cargar los certificados ({CERT_CENTRAL}, {CERT_REGISTRY}): {e}")
        sys.exit(1)
    
    #servidor para el engine
    servidor = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    servidor.bind(("0.0.0.0", PORT_M))
    servidor.listen()
    servidor.settimeout(1)
    print(f"Monitor de {ID_WS}. Esperando al Engine en el puerto {PORT_M}")
    
    #si ya nos dimos de alta antes, 
    #intentamos autenticarnos directamente
    cargar_credenciales()
    if token is not None:
        print("Credenciales encontradas. Autenticando en la Central...")
        autenticar()
    
    threading.Thread(target=vigilar, daemon=True).start()

    salir = False
    while not salir:
        print("\n1. Darse de alta en WM_Registry")
        print("2. Darse de baja en WM_Registry")
        print("3. Autenticarse en WM_Central")
        print("4. Ver estado de la estación")
        print("5. Simular cambio de clave en la estación (prueba)")
        print("6. Salir")
        opcion = input("Opción: ").strip()
        if opcion == "1":
            dar_alta()
        elif opcion == "2":
            dar_baja()
        elif opcion == "3":
            autenticar()
        elif opcion == "4":
            ver_estado()
        elif opcion == "5":
            simular_clave()
        elif opcion == "6":
            salir = True
        elif opcion != "":
            print("Opción no válida")
    servidor.close()
else:
    print ("Necesito estos argumentos: <Puerto para WM_WS_E> <Ip central> <Puerto central> <ID_WS> <URL WM_Registry>")