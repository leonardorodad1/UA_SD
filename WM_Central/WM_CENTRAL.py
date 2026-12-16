import os
import socket 
import threading
import sys
import sqlite3
import time
from confluent_kafka import Consumer,Producer, KafkaError
import json
from urllib.parse import urlparse, parse_qs
from datetime import datetime
from zoneinfo import ZoneInfo
#seguridad
import secrets
import hashlib #hash SHA-256 del token
#asi en la BD no se guarda el token en claro
#autenticacion segura
import ssl
from cryptography.fernet import Fernet, InvalidToken #generar claves unicas para cada ws y cifrar/descifrar con ellas

#Const de configuración
HEADER = 64
FORMAT = 'utf-8'
TOPIC_PETICIONES = "wm.peticiones"
TOPIC_RESPUESTAS = "wm.respuestas"
TOPIC_ORDENES="wm.ordenes"
TOPIC_CAUDAL="wm.caudal"
ESPERA_REINTENTO_KAFKA = 5 #segundos que espera si falla la conexion con kafka antes de reintentar
DB_PATH = os.environ.get("WM_DB_PATH", "watermanagment.db")  # Ruta de la base de datos, se puede configurar mediante variable de entorno
TIEMPO_SIN_LATIDO = 6 #si una WS pasa 6 s sin mandar LATIDO la marcamos DISCONNECTED
ultimo_latido = {}
MAX_MENSAJES = 50 
mensajes_panel = [] 
ZONA_HORARIA = ZoneInfo("Europe/Madrid") 
kafka_ok = False #true si el broker responde
ultimaPeticion=0 #con esta variable controlo la ultima peticion

#Ctes de la auditoria

AUDIT_PATH = os.environ.get("WM_AUDIT_PATH", "auditoria.log") #fichero de auditoria
MAX_AUDITORIA = 100  #ultimos eventos que guardamos en memoria para la API
auditoria_panel = []
candado_auditoria = threading.Lock() #varios hilos escriben a la vez en el mismo fichero

#para consultar el estado de los FO desde API_CENTRAL
operadores = {} #ultima actividad de cada FO

#Seguridad
#certificado y clave privada de la Central para el socket TLS 
CERT_CENTRAL = os.environ.get("CENTRAL_CERT", "certs/central_cert.pem")
KEY_CENTRAL = os.environ.get("CENTRAL_KEY", "certs/central_key.pem")
#clave que tiene que mandar el Registry para dar de alta/baja estaciones
CENTRAL_API_KEY = os.environ.get("CENTRAL_API_KEY", "")
errores_cifrado = {} #mensajes de ws q no hemos podido descifrar, para avisarles

#funciones para socker monitor -> central 

#leemos clave Fernet de una WS 
#None si no tiene, no se ha autenticado nunca o se ha dado de baja
def leerClave(id_ws):
    conexion=sqlite3.connect(DB_PATH)
    cursor=conexion.cursor()
    cursor.execute("SELECT clave FROM estaciones WHERE id_estacion=:idbuscado", {"idbuscado": id_ws})
    fila=cursor.fetchone()
    conexion.close()
    if fila is None:
        return None
    return fila[0]

#no podemos descifrar los mensajes de una WS
#avisamos una sola vez 
def avisarNoComprensible(id_ws, ip):
    if id_ws not in errores_cifrado:
        errores_cifrado[id_ws]=time.time()
        registrarMensaje(f"{id_ws} - Imposible conectar con {id_ws}. Mensajes no comprensibles (la clave de cifrado no coincide)")
        registrarAuditoria(ip, id_ws, "ERROR_CIFRADO", "Mensaje no comprensible, las claves no coinciden")

#volvemos a entender a la WS
#avisamos de que se ha recuperado
def avisarComprensible(id_ws):
    if id_ws in errores_cifrado:
        del errores_cifrado[id_ws]
        registrarMensaje(f"{id_ws} - mensajes comprensibles de nuevo, comunicacion restablecida")
        registrarAuditoria("-", id_ws, "RESTAURACION", "Las claves vuelven a coincidir")

#Formato: CIFRADO#ID#mensaje
#desciframos con la clave de esa WS y atendemos lo que hay dentro, LATIDO o AVERIA
def atenderCifrado(conn, addr, id_ws, cifrado):
    clave=leerClave(id_ws)
    if clave is None:
        #no se ha autenticado o ya no esta registrada
        conn.send("STATUS#ERROR#SIN_CLAVE".encode(FORMAT))
        return
    try:
        #Comprobamos  el HMAC, para ver que cuadre, si cuadra descigra
        
        texto=Fernet(clave).decrypt(cifrado.encode(FORMAT)).decode(FORMAT)
    except InvalidToken:#si no cuadra no es comprensible
        #la WS cifra con otra clave
        avisarNoComprensible(id_ws, addr[0])
        conn.send("STATUS#ERROR#NO_COMPRENSIBLE".encode(FORMAT))
        return
    avisarComprensible(id_ws)
    partes=texto.split("#") #dentro va el mensaje de LATIDO#WS-xx o AVERIA#WS-xx#LEAK
    if len(partes)<2 or partes[1]!=id_ws:
        #el ID de dentro tiene que ser el mismo que el de fuera
        conn.send("STATUS#ERROR#Mensaje no valido".encode(FORMAT))
        registrarAuditoria(addr[0], id_ws, "ERROR", f"Mensaje no valido: {texto}")
    elif partes[0]=="LATIDO" and len(partes)==2:
        procesarLatido(conn, id_ws)
    elif partes[0]=="AVERIA" and len(partes)==3:
        procesarAveria(conn, addr, id_ws, partes[2])
    else:
        conn.send("STATUS#ERROR#Mensaje no valido".encode(FORMAT))
        registrarAuditoria(addr[0], id_ws, "ERROR", f"Mensaje no valido: {texto}")

#el token no se guarda en claro en la BD
#guardamos su hash SHA-256
#es unidireccional, asi que aunque alguien lea la BD no puede sacar el token
def hashToken(token):
    return hashlib.sha256(token.encode(FORMAT)).hexdigest()

#Ahora proceso los latidos y averias de forma cifrada

#LATIDO#ID ya descifrado
def procesarLatido(conn, id_ws):
    ultimo_latido[id_ws]=time.time()
    
    conexion=sqlite3.connect(DB_PATH)
    cursor=conexion.cursor()
    cursor.execute("SELECT estado FROM estaciones where id_estacion=:idbuscado", {"idbuscado": id_ws})
    fila=cursor.fetchone()
    conexion.close()
    #si la teniamos como desconectada se lo decimos para que vuelva a autenticarse
    if fila is not None and fila[0]=="DISCONNECTED":
        conn.send("STATUS#ERROR#DISCONNECTED".encode(FORMAT))
    else:
        conn.send("STATUS#OK#Latido recibido".encode(FORMAT))

#AVERIA#ID#LEAK o AVERIA#ID#AVAILABLE ya descifrado 
def procesarAveria(conn, addr, id_ws, estado_ws):
    conexion=sqlite3.connect(DB_PATH)
    
    cursor=conexion.cursor()
    if estado_ws=="LEAK":
        
         #miramos si estaba regando y para quien, antes de cambiar el estado
        cursor.execute("SELECT estado, operador FROM estaciones WHERE id_estacion=:idbuscado", {"idbuscado": id_ws})
        fila=cursor.fetchone()
        cursor.execute("UPDATE estaciones set estado='LEAK' where id_estacion=:idbuscado",{"idbuscado": id_ws})
        registrarMensaje(f"{id_ws} - fuga detectada, estado LEAK")
        registrarAuditoria(addr[0], id_ws, "FUGA", "El Engine no responde, estado LEAK")
        
        if fila is not None and fila[0]=="WATERING":
            #avisamos al operador al que le estabamos regando
            aviso={"operador": fila[1], "ws": id_ws, "ts": time.time(), "resultado": "AVERIADA",
                   "motivo": "la estacion ha sufrido una averia durante el riego"}
            producer_web.produce(TOPIC_RESPUESTAS, key=fila[1], value=json.dumps(aviso))
            producer_web.flush(5)
            registrarMensaje(f"{id_ws} - averia durante el riego de {fila[1]}, se le avisa")
            
    elif estado_ws=="AVAILABLE":
        cursor.execute("UPDATE estaciones set estado='AVAILABLE' where id_estacion=:idbuscado AND estado='LEAK'",{"idbuscado": id_ws})
        if cursor.rowcount==1:
            registrarMensaje(f"{id_ws} - fuga resuelta, estado AVAILABLE")
            registrarAuditoria(addr[0], id_ws, "CAMBIO_ESTADO", "Fuga resuelta, LEAK -> AVAILABLE")
            
    conexion.commit()
    cursor.close()
    conn.send(f"STATUS#OK#Estado de {id_ws} cambia a {estado_ws}".encode(FORMAT))
    conexion.close()

#funciones cifrado kafka
#ciframos un mensaje de Kafka para una WS con su clave
#None si no tiene clave
def cifrarPara(id_ws, datos):
    #el diccionario pasará a json
    clave=leerClave(id_ws)
    if clave is None:
        return None
    #luego lo ciframos con la clave de esa ws
    return Fernet(clave).encrypt(json.dumps(datos).encode(FORMAT))

#desciframos un mensaje de Kafka que nos manda una WS
#None si no tiene clave o no lo entendemos
#lo contrario a crifrarPara()
def descifrarDe(id_ws, valor):
    
    clave=leerClave(id_ws)
    if clave is None:
        print(f"[KAFKA] Mensaje de {id_ws}, que no tiene clave de cifrado: se descarta")
        return None
    try:
        texto=Fernet(clave).decrypt(valor).decode(FORMAT)
    except InvalidToken:
        avisarNoComprensible(id_ws, "-")
        return None
    avisarComprensible(id_ws)
    return json.loads(texto)

#orden para una WS en wm.ordenes
#key = su ID asi cada Engine filtra las suyas, 
#value cifrado con su clave
def publicarOrden(producer, id_ws, orden):
    valor=cifrarPara(id_ws, orden)
    if valor is None:
        print(f"[KAFKA] {id_ws} no tiene clave de cifrado: no se le envia la orden {orden['orden']}")
        return
    producer.produce(TOPIC_ORDENES, key=id_ws, value=valor)

#funcion para restaurar claves
def revocarClave(id_ws, ip):
    conexion=sqlite3.connect(DB_PATH)
    cursor=conexion.cursor()
    cursor.execute("SELECT estado, clave FROM estaciones WHERE id_estacion=:idbuscado", {"idbuscado": id_ws})
    fila=cursor.fetchone()
    if fila is None:
        conexion.close()
        return f"La estacion {id_ws} no existe", "404 Not Found"
    if fila[1] is None:
        conexion.close()
        return f"{id_ws} no tiene claves que revocar", "400 Bad Request"
    if fila[0]=="WATERING":
        #si borramos la clave a mitad de riego no entenderiamos su FIN
        #y el operario no sabria como acabo
        conexion.close()
        return f"{id_ws} esta regando: para el riego antes de revocar sus claves", "400 Bad Request"
    cursor.execute("UPDATE estaciones SET clave=NULL, estado='OUT_OF_SERVICE' WHERE id_estacion=:idbuscado", {"idbuscado": id_ws})
    conexion.commit()
    conexion.close()
    ultimo_latido.pop(id_ws, None) #sin clave no puede mandar latidos asi que dejamos de vigilarla para que siga OUT_OF_SERVICE y no pase a DISCONNECTED
    errores_cifrado.pop(id_ws, None) #si tenia el aviso de mensajes no comprensibles, ya no tiene sentido
    registrarMensaje(f"CENTRAL - claves de {id_ws} revocadas. {id_ws} no disponible, WS fuera de servicio hasta que se autentique de nuevo")
    registrarAuditoria(ip, "CENTRAL", "REVOCACION", f"Claves de {id_ws} revocadas -> OUT_OF_SERVICE")
    return f"Claves de {id_ws} revocadas", "200 OK"


#funciones p1
def handle_client(conn, addr):
    
    #print(f"[NUEVA CONEXION] {addr} connected.")

    msg_length = conn.recv(HEADER).decode(FORMAT)#leo los datos recibidos del cliente y los decodifico a texto
    
    if msg_length:
        
        msg_length = int(msg_length)
        msg = conn.recv(msg_length).decode(FORMAT)
        
        partes = msg.split("#")
        
        #el registro pasa a ser tarea de registry
        #AUtenticacion nueva
        #AUT#ID#TOKEN#IP-> la WS se autentica con el token que le dio WM_Registry
        if partes[0]=="AUT" and len(partes)==4:
            autenticar(conn, addr, partes[1], partes[2], partes[3])
        
        #CIFRADO#ID#mensaje_cifrado
        #el mensjae es o LATIDO o AVERIA
        #llegan cifrados con la clave de la WS
        elif partes[0]=="CIFRADO" and len(partes)==3:
            atenderCifrado(conn, addr, partes[1], partes[2])
        else:
            print("Error intentando leer el mensaje")
            conn.send("STATUS#ERROR#Formato: AUT#ID#TOKEN#IP o CIFRADO#ID#MENSAJE".encode(FORMAT))
            registrarAuditoria(addr[0], "-", "ERROR", f"Mensaje no valido: {msg}")
            
    #print("ADIOS. TE ESPERO EN OTRA OCASION")
    conn.close()

#Comprobamos que la WS esta registrada, que el token es el suyo y que no ha caducado
#si se cumple devolvemos su clave de cifrado simetrico, unica para esa WS
def autenticar(conn, addr, id_ws, token, ip_ws):
    ip=ip_ws if ip_ws!="" else addr[0] #la IP que nos manda la WS (en Railway seria el proxy)
    conexion=sqlite3.connect(DB_PATH)
    cursor=conexion.cursor()
    cursor.execute("SELECT ubicacion, token, token_caduca, clave, estado FROM estaciones WHERE id_estacion=:idbuscado", {"idbuscado": id_ws})
    fila=cursor.fetchone()
    if fila is None or fila[1] is None:
        #no existe, o es de antes del Registry (no tiene token)
        respuesta="STATUS#ERROR#Estacion no registrada en WM_Registry"
        registrarAuditoria(ip, id_ws, "AUT_KO", "Estacion no registrada")
    elif not secrets.compare_digest(fila[1], hashToken(token)):
        respuesta="STATUS#ERROR#Token incorrecto"
        registrarAuditoria(ip, id_ws, "AUT_KO", "Token incorrecto")
    elif fila[2] is None or fila[2] < time.time():
        respuesta="STATUS#ERROR#Token caducado, date de alta otra vez en WM_Registry"
        registrarAuditoria(ip, id_ws, "AUT_KO", "Token caducado")
    else:
        ubicacion=fila[0]
        clave=fila[3]
        nueva=clave is None
        if nueva:
            #primera autenticacion generamos una clave unica para esta WS
            clave=Fernet.generate_key().decode(FORMAT)
            cursor.execute("UPDATE estaciones SET clave=:clave WHERE id_estacion=:idbuscado", {"clave": clave, "idbuscado": id_ws})
        recupera=nueva and fila[4]=="OUT_OF_SERVICE" #estaba fuera de servicio porque le revocamos las claves
        if recupera:
            #con sus claves nuevas recupera el servicio
            cursor.execute("UPDATE estaciones SET estado='AVAILABLE' WHERE id_estacion=:idbuscado", {"idbuscado": id_ws})
        else:
            #si estaba oos signfica que se la habiamos quitado antes
            cursor.execute("UPDATE estaciones SET estado='AVAILABLE' WHERE id_estacion=:idbuscado AND estado!='OUT_OF_SERVICE'", {"idbuscado": id_ws})
        conexion.commit()
        ultimo_latido[id_ws]=time.time()
        registrarMensaje(f"{id_ws} - autenticada en {ubicacion}" + (", clave de cifrado nueva" if nueva else "") + (", recupera el servicio (AVAILABLE)" if recupera else ""))
        registrarAuditoria(ip, id_ws, "AUT_OK", f"Autenticada en {ubicacion}" + (", clave nueva" if nueva else ""))
        respuesta=f"STATUS#OK#{clave}#Autenticada en {ubicacion}"
    conexion.close()
    conn.send(respuesta.encode(FORMAT))

def atender_client(conn, addr):
    #Un cliente que falle (mensaje raro, corte de red...)
    #solo afecta a su propio hilo y la central sigue atendiendo al resto
    try:
        conn.settimeout(10) #que un cliente que no hace nada no bloquee el hilo para siempre
        conn=contexto_tls.wrap_socket(conn, server_side=True) #a partir de aqui todo va cifrado con TLS
        handle_client(conn, addr)
    except ssl.SSLError as e:
        print(f"[TLS] Conexion rechazada de {addr}: {e}")
        registrarAuditoria(addr[0], "-", "ERROR", f"Conexion TLS rechazada: {e.reason}")
    except (OSError, ValueError, sqlite3.Error) as e:
        print(f"[ERROR] Atendiendo a {addr}: {e}")
        registrarAuditoria(addr[0], "-", "ERROR", f"Error atendiendo al cliente: {e}")        
    finally:
        conn.close()
  


def start():
    server.listen()
    print(f"[LISTENING] Servidor (TLS) a la escucha en {SERVER}:{PORT}")
    CONEX_ACTIVAS = threading.active_count()-1
    #print(CONEX_ACTIVAS)
    
    while True:
        conn, addr = server.accept() # aceptamos la conexion de un cliente y devuelve un socket para comunicarse con el y la direccion del cliente
        
        thread = threading.Thread(target=atender_client,args=(conn, addr))   
        
        thread.start()
        
        CONEX_ACTIVAS = threading.active_count() # esto crea un hilo para cada cliente que se conecta y lo maneja de forma independiente 

def cargarEstaciones():
    conexion = sqlite3.connect(DB_PATH)
    cursor= conexion.cursor()
    cursor.execute("CREATE TABLE IF NOT EXISTS estaciones (id_estacion TEXT PRIMARY KEY,ubicacion TEXT NOT NULL,estado TEXT NOT NULL)")

    #añadimos columnas para controlar caudal y volumen
    
    cursor.execute("PRAGMA table_info(estaciones)") #devuelve una fila por cada columna, la tupla tendrá nºcol nombre tipo ...
    filas = cursor.fetchall()
    columnas = []
    for fila in filas:
        columnas.append(fila[1]) #nos guardamos los nombres de los atributos que ya existen

    # añadimos solo las que faltan
    if "caudal" not in columnas:
        cursor.execute("ALTER TABLE estaciones ADD COLUMN caudal REAL NOT NULL DEFAULT 0")
    if "volumen" not in columnas:
        cursor.execute("ALTER TABLE estaciones ADD COLUMN volumen REAL NOT NULL DEFAULT 0")
    if "operador" not in columnas:
        cursor.execute("ALTER TABLE estaciones ADD COLUMN operador TEXT")
    #esto se hace asi para no modificar el volume de railway ni perder datos
    if "ultimo_fin" not in columnas:
        cursor.execute("ALTER TABLE estaciones ADD COLUMN ultimo_fin REAL") 
    if "ultimo_operador" not in columnas:
        cursor.execute("ALTER TABLE estaciones ADD COLUMN ultimo_operador TEXT")
    if "ultimo_volumen" not in columnas:
        cursor.execute("ALTER TABLE estaciones ADD COLUMN ultimo_volumen REAL")
    if "ultimo_motivo" not in columnas:
        cursor.execute("ALTER TABLE estaciones ADD COLUMN ultimo_motivo TEXT")
    #Columnas nuevas para OpenWeather
    if "temperatura" not in columnas:
        cursor.execute("ALTER TABLE estaciones ADD COLUMN temperatura REAL")
    if "clima" not in columnas:
        cursor.execute("ALTER TABLE estaciones ADD COLUMN clima TEXT")
    if "alerta_clima" not in columnas:
        cursor.execute("ALTER TABLE estaciones ADD COLUMN alerta_clima INTEGER NOT NULL DEFAULT 0")
    #Seguridad
    if "token" not in columnas: #token del Registry
        cursor.execute("ALTER TABLE estaciones ADD COLUMN token TEXT")
    if "token_caduca" not in columnas:  #su caducidad
        cursor.execute("ALTER TABLE estaciones ADD COLUMN token_caduca REAL")
    if "clave" not in columnas: #la clave de cifrado de cada WS
        cursor.execute("ALTER TABLE estaciones ADD COLUMN clave TEXT")
        
    #las dejamos en desconectadas al iniciarla
    cursor.execute("UPDATE estaciones SET estado='DISCONNECTED', caudal=0, volumen=0, operador='-', alerta_clima=0")    
    conexion.commit()
    
    cursor.execute("SELECT * FROM estaciones")                    
    listaestaciones =cursor.fetchall()#obtengo todas las filas
    #esto devuelve [ (idestacion1,estacion1, estado), (idestacion2,estacion2, estado)]

    for estacion in listaestaciones:
        
        print(f"Id: {estacion[0]} Ubicacion: {estacion[1]} Estado: {estacion[2]} Caudal: {estacion[3]} L/min Volumen: {estacion[4]} L Operador: {estacion[5]}")    
        registrarMensaje(f"{estacion[0]} - registrada en {estacion[1]}, DISCONNECTED hasta que conecte")

#Devolvemos el resultado de la peticion del FO dependiendo del estado de la estacion
#Autorizada si estacion dispo
#Denegada si no esta dispo
def evaluarPeticion(peticion):
    conexion = sqlite3.connect(DB_PATH)
    try:
        cursor = conexion.cursor()
        #intentamos reservar la estacion: solo cambia si esta AVAILABLE en este mismo instante
        cursor.execute("UPDATE estaciones SET estado='WATERING', operador=:op, caudal=0, volumen=0 WHERE id_estacion=:idbuscado AND estado='AVAILABLE' AND alerta_clima=0",{"op": peticion["operador"], "idbuscado": peticion["ws"]})
        conexion.commit()
        
        if cursor.rowcount == 1:
            return "AUTORIZADA", "estacion disponible"
        #si no se ha podido reservar miramos el porque
        cursor.execute("SELECT estado, alerta_clima FROM estaciones where id_estacion=:idbuscado", {"idbuscado": peticion["ws"]})
        fila=cursor.fetchone()
    finally:
        conexion.close()
    
    if fila is None:
        return "DENEGADA", "estación no registrada"
    if fila[1]==1:
        return "DENEGADA", "alerta climática en la estación"
    
    return "DENEGADA", f"estación en estado {fila[0]}"

#dejamos en el wm.respuesta un mensajae para el FO que hizo la peticion
def responderPeticion(producer,peticion,res,motivo):

    respuesta={"operador": peticion["operador"], 
               "ws":peticion["ws"],
               "ts" : peticion["ts"], 
               #usamos mismo ts para quedarnos luego en el operador el resultado correcto
               "resultado": res,
               "motivo": motivo}
    #si quien pidio el riego es una estacion con un riego manual 
    #la respuesta va cifrada con su clave
    #a los FO les respondemos directamente
    valor=cifrarPara(peticion["operador"], respuesta)
    if valor is None:
        valor=json.dumps(respuesta)
    producer.produce(TOPIC_RESPUESTAS, key=peticion["operador"], value=valor)

def listarEstaciones(producer, peticion):
    conexion=sqlite3.connect(DB_PATH)
    cursor=conexion.cursor()
    cursor.execute("SELECT id_estacion, ubicacion FROM estaciones WHERE estado='AVAILABLE' ORDER BY id_estacion")
    filas=cursor.fetchall()
    conexion.close()
    if len(filas) == 0:
        lista="Ninguna estación disponible"
    else:
        lista=""
        for fila in filas:
            lista += f"\n   {fila[0]} - {fila[1]}"
    peticion["ws"] = "-"
    responderPeticion(producer, peticion, "DISPONIBLES", lista)
    print(f"{peticion['operador']} pide la lista de estaciones: {len(filas)} disponibles")

def procesarPeticion(consumer, producer, msg):
    try:
        peticion=json.loads(msg.value().decode(FORMAT))
        #si es riego manual pedido desde una estacion llega cifrado 
        # {"ws": "WS-09", "cifrado": "..."}
        if "cifrado" in peticion:
            ws_origen=peticion["ws"]
            peticion=descifrarDe(ws_origen, peticion["cifrado"])
            if peticion is None or peticion["ws"]!=ws_origen:
            #asi evitamos que una estacion pida riegos en nombre de otra
                consumer.commit(message=msg, asynchronous=False)
                return
        operador = peticion["operador"]
        peticion["ts"]#comprobamos que existe
        if peticion.get("tipo")=="LISTAR":
            ws="-"
            tiempo=0
        else:
            ws=peticion["ws"]
            tiempo=int(peticion["tiempo"])
    except (json.JSONDecodeError, KeyError, TypeError, UnicodeDecodeError, AttributeError,ValueError):
        #mensaje mal formado: lo descartamos y lo damos por leido para no atascarnos con el
        print("Formato de peticion incorrecto, se descarta")
        consumer.commit(message=msg, asynchronous=False)
        return
    #la peticion ya está validada, nos guardamos info de operador
    #apuntamos la actividad del operador para la API
    operadores[operador]={"id": operador, "ip": peticion.get("ip", "-"), "ws": ws,
                        "resultado": "LISTAR" if ws=="-" else "RECIBIDA", "ultima_peticion": time.time()}
    if peticion.get("tipo")=="LISTAR":
        listarEstaciones(producer, peticion)
        if producer.flush(10)==0:
            consumer.commit(message=msg, asynchronous=False)
        return
    if msg.offset() < ultimaPeticion:        
        registrarMensaje(f"{operador} - petición de riego en {ws} caducada, se descarta")
        operadores[operador]["resultado"]="DENEGADA"
        registrarAuditoria(peticion.get("ip", "-"), operador, "PETICION_RIEGO", f"{ws} -> DENEGADA, peticion caducada")        
        responderPeticion(producer, peticion, "DENEGADA", "peticion caducada")
        if producer.flush(10)==0:
            consumer.commit(message=msg, asynchronous=False)
        return
    #en el if hemos comprobado que la peticion no esta caducada
    
    print(f"Peticion de {operador} para {ws}")
    responderPeticion(producer,peticion,"RECIBIDA","Peticion recibida, comprobando estado")
 
    resultado,motivo=evaluarPeticion(peticion)
    operadores[operador]["resultado"]=resultado
    registrarMensaje(f"{operador} - petición de riego en {ws} -> {resultado}, {motivo}")        
    registrarAuditoria(peticion.get("ip", "-"), operador, "PETICION_RIEGO", f"{ws} durante {tiempo} s -> {resultado}, {motivo}")
    responderPeticion(producer,peticion, resultado,motivo)
    
    if resultado=="AUTORIZADA":
        orden={"ws": ws, "orden": "START", "tiempo": tiempo, "operador": operador,
               "ts": time.time(), "ts_peticion": peticion["ts"]}
        publicarOrden(producer, ws, orden)
    #enviamos las respuestas
    pendientes = producer.flush(10)
    if pendientes == 0:
        #solo damos la peticion por leida cuando ya hemos respondido
        consumer.commit(message=msg, asynchronous=False)
    else:
        print("No se ha podido responder al operador (Kafka no disponible)")

def procesarCaudal(consumer, producer,msg):
    try:
        #key=ID de la estacion sin cifrar,
        #value cifrado con su clave
        ws_kafka=msg.key().decode(FORMAT)
        dato=descifrarDe(ws_kafka, msg.value())
        if dato is None or dato["ws"]!=ws_kafka:
            consumer.commit(message=msg, asynchronous=False)
            return
        ws=dato["ws"]
        tipo=dato["tipo"]
        operador=dato["operador"]
        ts=dato["ts_peticion"]
        #si el mensaje no se entiende de da por leido
        #asi nos evitamos atascar cola
    except (json.JSONDecodeError, KeyError, TypeError, UnicodeDecodeError, AttributeError):
        print("Mensaje de caudal incorrecto, se descarta")
        consumer.commit(message=msg, asynchronous=False)
        return
    
    peticion={"operador": operador, "ws":ws,"ts":ts} #para respomder al fo que lo ha pedido
    conexion=sqlite3.connect(DB_PATH)
    try:
        cursor=conexion.cursor()
        
        if tipo=="CAUDAL":
            #solo guardamos si la estación sigue en watering
            
                cursor.execute("UPDATE estaciones SET caudal=:c,volumen=:v WHERE id_estacion=:ws AND estado='WATERING'", {"c":dato['caudal'], "v":dato['volumen'],"ws":ws})
                conexion.commit()
                if cursor.rowcount==1:
                    print(f"{ws} regando: {dato['caudal']} L/m, {dato['volumen']}")
                    responderPeticion(producer, peticion, "REGANDO", f"Caudal {dato['caudal']} L/min, volumen {dato['volumen']} L")
                
        elif tipo=="FIN":
            
            if dato["motivo"]=="MONITOR":
                #si monitor cae la WS no puede seguir dando servicio
                cursor.execute("UPDATE estaciones SET estado='DISCONNECTED' WHERE id_estacion=:ws", {"ws":ws})
            elif dato["motivo"]!="FUGA":
                cursor.execute("UPDATE estaciones SET estado='AVAILABLE' WHERE id_estacion=:ws AND estado='WATERING'", {"ws":ws})
                
            cursor.execute("UPDATE estaciones SET caudal=0, volumen=0, operador='-' WHERE id_estacion=:ws", {"ws": ws})
            cursor.execute("UPDATE estaciones SET ultimo_fin=:fin, ultimo_operador=:op, ultimo_volumen=:v, ultimo_motivo=:m WHERE id_estacion=:ws",{"fin": time.time(), "op": operador, "v": dato["volumen"], "m": dato["motivo"], "ws": ws})
            conexion.commit()
            resumen=f"Fin por {dato['motivo']}. Duración {dato['duracion']} s. Volumen total {dato['volumen']} L"
            registrarMensaje(f"{ws} - {resumen}")
            registrarAuditoria("-", ws, "FIN_RIEGO", f"Operador {operador}. {resumen}")
            responderPeticion(producer, peticion, "FINALIZADO", resumen)
    finally:
        conexion.close()
    
    if producer.flush(10)==0:
        consumer.commit(message=msg,asynchronous=False)

#apuntamos el ultimo numero que hay en la fila
def asignadoPeticiones(consumer, particiones):
    global ultimaPeticion
    primero, ultimo = consumer.get_watermark_offsets(particiones[0])
    #kafka nos da la ultima peticion 
    ultimaPeticion = ultimo

def escucharPeticiones():
    while True:
        consumer = None
        try:
            consumer= Consumer({
                "bootstrap.servers":f"{IP_KAFKA}:{PORT_KAFKA}",
                "group.id":"wm-central",
                "auto.offset.reset":"earliest",
                "enable.auto.commit": False,
                "session.timeout.ms": 10000, #kafka da por caida la central en 10 seg en vez de 45
            })
            producer=Producer({"bootstrap.servers":f"{IP_KAFKA}:{PORT_KAFKA}"})
            consumer.subscribe([TOPIC_PETICIONES], on_assign=asignadoPeticiones)# hacemos que kafka nos diga la ultima
            print(f"Escuchando el topic {TOPIC_PETICIONES}...")
            
            while True:
                msg=consumer.poll(1.0)
                
                if msg is None:
                    continue
                
                if msg.error():
                    if msg.error().code() not in (KafkaError.UNKNOWN_TOPIC_OR_PART, KafkaError._PARTITION_EOF):
                        print(f"[KAFKA] {msg.error()}")
                    continue
                
                procesarPeticion(consumer, producer, msg)
                
        except Exception as e:
            print(f"[KAFKA] Error en el hilo de peticiones: {e}. Reintentando en {ESPERA_REINTENTO_KAFKA} s")
        finally:
            if consumer is not None:
                try:
                    consumer.close()
                except Exception:
                    pass
        time.sleep(ESPERA_REINTENTO_KAFKA)
        
def escucharCaudal():
    while True:
        consumer = None
        try:
            consumer= Consumer({
                "bootstrap.servers":f"{IP_KAFKA}:{PORT_KAFKA}",
                "group.id":"wm-central-caudal",
                "auto.offset.reset":"earliest",
                "enable.auto.commit": False,
                "session.timeout.ms": 10000, #kafka da por caida la central en 10 seg
            })
            producer=Producer({"bootstrap.servers":f"{IP_KAFKA}:{PORT_KAFKA}"})
            consumer.subscribe([TOPIC_CAUDAL])
            print(f"Escuchando el topic {TOPIC_CAUDAL}...")
            
            while True:
                msg=consumer.poll(1.0)
                
                if msg is None:
                    continue
                
                if msg.error():
                    if msg.error().code() not in (KafkaError.UNKNOWN_TOPIC_OR_PART, KafkaError._PARTITION_EOF):
                        print(f"[KAFKA] {msg.error()}")
                    continue
                
                procesarCaudal(consumer, producer, msg)
                
        except Exception as e:
            print(f"[KAFKA] Error en el hilo de caudal: {e}. Reintentando en {ESPERA_REINTENTO_KAFKA} s")
        finally:
            if consumer is not None:
                try:
                    consumer.close()
                except Exception:
                    pass
        time.sleep(ESPERA_REINTENTO_KAFKA)    

        
def escucharLatidos():
    while True:
        ahora=time.time()
        for id_ws in list(ultimo_latido.keys()):
            if ahora-ultimo_latido[id_ws] > TIEMPO_SIN_LATIDO:
                conexion=sqlite3.connect(DB_PATH)
                cursor=conexion.cursor()
                cursor.execute("UPDATE estaciones SET estado='DISCONNECTED' WHERE id_estacion=:idbuscado", {"idbuscado": id_ws})
                conexion.commit()
                conexion.close()
                del ultimo_latido[id_ws] #ya esta marcada, dejamos de vigilarla hasta que vuelva
                registrarMensaje(f"{id_ws} - sin latido desde hace {TIEMPO_SIN_LATIDO} s, DISCONNECTED")
                registrarAuditoria("-", id_ws, "CAMBIO_ESTADO", f"Sin latido en {TIEMPO_SIN_LATIDO} s -> DISCONNECTED")
        time.sleep(1)



def registrarMensaje(texto):
    linea=datetime.now(ZONA_HORARIA).strftime("[%H:%M:%S] ")+texto
    print(linea)
    mensajes_panel.append(linea)
    if len(mensajes_panel) > MAX_MENSAJES:
        mensajes_panel.pop(0)

def leerEstaciones():
    conexion=sqlite3.connect(DB_PATH)
    cursor=conexion.cursor()
    cursor.execute("SELECT id_estacion, ubicacion, estado, caudal, volumen, operador, ultimo_fin, ultimo_operador, ultimo_volumen, ultimo_motivo, temperatura, clima, alerta_clima, token, token_caduca, clave FROM estaciones")
    filas=cursor.fetchall()
    conexion.close()

    estaciones=[]
    for fila in filas:
        estaciones.append({
            "id": fila[0],
            "ubicacion": fila[1],
            "estado": fila[2],
            "caudal": fila[3],
            "volumen": fila[4],
            "operador": fila[5],
            "ultimo_fin": fila[6],  
            "ultimo_operador": fila[7],
            "ultimo_volumen": fila[8],
            "ultimo_motivo": fila[9],
            "temperatura": fila[10],
            "clima": fila[11],
            "alerta_clima": fila[12]==1, #convertimos a booleano para el JSON
            "registrada": fila[13] is not None, #tiene token del Registry
            "token": (fila[13][:6]+"…") if fila[13] else None, #solo el principio, asi el token completo es secreto
            "token_caduca": fila[14],
            "con_clave": fila[15] is not None, #autenticada y con clave de cifrado
            "mensajes_ok": fila[0] not in errores_cifrado, #False si no entendemos sus mensajes
        })
    return estaciones
#juntamos los datos que necesita el panel en un JSON
#para GET /api/estado
def generarEstadoJSON():
    estaciones=leerEstaciones()
    datos={
        "estaciones": estaciones,
        "mensajes": mensajes_panel,
        "operadores": list(operadores.values()),
        "ahora": time.time(), 
        "kafka": f"{IP_KAFKA}:{PORT_KAFKA}",
        "kafka_ok": kafka_ok,
        "hora": datetime.now(ZONA_HORARIA).strftime("%d/%m/%Y %H:%M:%S"),
    }
    return json.dumps(datos)

def vigilarKafka():
    global kafka_ok
    while True:
        try:
            producer_web.list_topics(timeout=3)
            if not kafka_ok:
                registrarMensaje("CENTRAL - conectada con Kafka")
                registrarAuditoria("-", "CENTRAL", "RESTAURACION", "Conexion con Kafka establecida")
            kafka_ok=True
        except Exception:
            if kafka_ok:
                registrarMensaje("CENTRAL - se ha perdido la conexion con Kafka")
                registrarAuditoria("-", "CENTRAL", "ERROR", "Perdida la conexion con Kafka")
            kafka_ok=False
        time.sleep(5)

def ejecutarOrdenCentral(accion, ws, tiempo,ip):
    conexion=sqlite3.connect(DB_PATH)
    cursor=conexion.cursor()
    if ws=="ALL":
        cursor.execute("SELECT id_estacion FROM estaciones")
        lista=[]
        for fila in cursor.fetchall():
            lista.append(fila[0])
    else:
        lista=[ws]
    conexion.close()
    for id_ws in lista:
        if accion=="START":
            peticion={"operador": "CENTRAL", "ws": id_ws, "tiempo": tiempo, "ts": time.time()}
            resultado,motivo=evaluarPeticion(peticion)
            registrarMensaje(f"CENTRAL - inicio de riego en {id_ws} -> {resultado}, {motivo}")
            registrarAuditoria(ip, "CENTRAL", "ORDEN_RIEGO", f"{id_ws} durante {tiempo} s -> {resultado}, {motivo}")
            if resultado=="AUTORIZADA":
                orden={"ws": id_ws, "orden": "START", "tiempo": tiempo, "operador": "CENTRAL",
                       "ts": time.time(), "ts_peticion": peticion["ts"]}
                publicarOrden(producer_web, id_ws, orden)

        elif accion=="BLOCK":
            conexion=sqlite3.connect(DB_PATH)
            cursor=conexion.cursor()
            cursor.execute("SELECT estado FROM estaciones WHERE id_estacion=:idbuscado", {"idbuscado": id_ws})
            fila=cursor.fetchone()
            if fila is None or fila[0]=="DISCONNECTED":
                registrarMensaje(f"CENTRAL - no se puede bloquear {id_ws}: no esta conectada")
            else:
                cursor.execute("UPDATE estaciones SET estado='OUT_OF_SERVICE' WHERE id_estacion=:idbuscado", {"idbuscado": id_ws})
                conexion.commit()
                registrarMensaje(f"CENTRAL - {id_ws} bloqueada, estado OUT_OF_SERVICE")
                registrarAuditoria(ip, "CENTRAL", "BLOQUEO", f"{id_ws} -> OUT_OF_SERVICE")
                if fila[0]=="WATERING":
                    orden={"ws": id_ws, "orden": "STOP", "ts": time.time()}
                    publicarOrden(producer_web, id_ws, orden)
            conexion.close()

        elif accion=="ACTIVATE":
            conexion=sqlite3.connect(DB_PATH)
            cursor=conexion.cursor()
            cursor.execute("UPDATE estaciones SET estado='AVAILABLE' WHERE id_estacion=:idbuscado AND estado='OUT_OF_SERVICE'", {"idbuscado": id_ws})
            conexion.commit()
            if cursor.rowcount==1:
                registrarMensaje(f"CENTRAL - {id_ws} activada, estado AVAILABLE")
                registrarAuditoria(ip, "CENTRAL", "ACTIVACION", f"{id_ws} OUT_OF_SERVICE -> AVAILABLE")
            else:
                registrarMensaje(f"CENTRAL - {id_ws} no estaba fuera de servicio, no se activa")
                registrarAuditoria(ip, "CENTRAL", "NO ACTIVACION", f"{id_ws} no estaba OUT_OF_SERVICE, no se activa")
            conexion.close()
        
        #parar el riego en curso desde el panel
        elif accion=="STOP":
            conexion=sqlite3.connect(DB_PATH)
            cursor=conexion.cursor()
            cursor.execute("SELECT estado, operador FROM estaciones WHERE id_estacion=:idbuscado", {"idbuscado": id_ws})
            fila=cursor.fetchone()
            conexion.close()
            if fila is not None and fila[0]=="WATERING":
                orden={"ws": id_ws, "orden": "PARAR_RIEGO", "ts": time.time()}
                publicarOrden(producer_web, id_ws, orden)
                registrarMensaje(f"CENTRAL - parada del riego de {fila[1]} en {id_ws}")
                registrarAuditoria(ip, "CENTRAL", "PARADA_RIEGO", f"{id_ws}, riego de {fila[1]}")
            elif ws!="ALL":
                registrarMensaje(f"CENTRAL - {id_ws} no esta regando, no hay riego que parar")
            #revocar las claves desde el panel (boton Reset keys)
        elif accion=="REVOKE":
            texto, codigo=revocarClave(id_ws, ip)
            if codigo!="200 OK" and ws!="ALL":
                registrarMensaje(f"CENTRAL - {texto}") #con ALL no avisamos de cada estacion que no se puede revocar
    
    if producer_web.flush(5)!=0:
        return "Kafka no disponible: la orden no ha llegado a las estaciones"
    return f"Orden {accion} ejecutada para {ws}"

def responderHTTP(conn, tipo, cuerpo, codigo="200 OK"):
    cuerpo=cuerpo.encode(FORMAT)
    cabecera=f"HTTP/1.1 {codigo}\r\nContent-Type: {tipo}; charset=utf-8\r\n"
    #permito que el Front pueda llamar a esta API desde el navegador
    cabecera+="Access-Control-Allow-Origin: *\r\n"
    cabecera+="Access-Control-Allow-Methods: GET, POST, PUT, DELETE, OPTIONS\r\n"
    cabecera+="Access-Control-Allow-Headers: Content-Type\r\n"
    cabecera+=f"Content-Length: {len(cuerpo)}\r\nConnection: close\r\n\r\n"
    conn.sendall(cabecera.encode(FORMAT)+cuerpo)

def atenderNavegador(conn, addr):
    
    try:
        peticion=leerPeticionHTTP(conn)
        if peticion is None:
            return
        metodo, ruta, cabeceras, cuerpo = peticion
        #en Railway addr es el proxy
        #la IP real viene en la cabecera X-Real-IP
        ip=cabeceras.get("x-real-ip", addr[0])

        if metodo=="OPTIONS":
            #el navegador pregunta antes de un POST/PUT/DELETE a otro dominio
            responderHTTP(conn, "text/plain", "")
        elif metodo=="GET" and ruta=="/api/estado":
            responderHTTP(conn, "application/json", generarEstadoJSON())
        #permitimos consultar el estado de los FO, las WS y los riegos en curos
        elif metodo=="GET" and ruta=="/api/estaciones":
            responderHTTP(conn, "application/json", json.dumps(leerEstaciones(), ensure_ascii=False))
        elif metodo=="GET" and ruta.startswith("/api/estaciones/"):
            id_ws=ruta.split("/")[3] 
            #/api/estaciones/WS-01 es ["", "api", "estaciones", "WS-01"]
            encontrada=None
            for estacion in leerEstaciones():
                if estacion["id"]==id_ws:
                    encontrada=estacion
            if encontrada is None:
                responderHTTP(conn, "text/plain", f"La estacion {id_ws} no existe", "404 Not Found")
            else:
                responderHTTP(conn, "application/json", json.dumps(encontrada, ensure_ascii=False))
        elif metodo=="GET" and ruta=="/api/riegos":
            riegos=[]
            for estacion in leerEstaciones():
                if estacion["estado"]=="WATERING":
                    riegos.append(estacion)
            responderHTTP(conn, "application/json", json.dumps(riegos, ensure_ascii=False))
        elif metodo=="GET" and ruta=="/api/operadores":
            responderHTTP(conn, "application/json", json.dumps(list(operadores.values()), ensure_ascii=False))
        #auditoria:
        elif metodo=="GET" and ruta=="/api/auditoria":
            responderHTTP(conn, "application/json", json.dumps(auditoria_panel, ensure_ascii=False))
        
        #avisos de wm_w
        elif metodo=="POST" and ruta=="/api/mensajes":
            datos=json.loads(cuerpo) #{"texto": "Imposible acceder al clima..."}
            texto=datos.get("texto", "")
            if texto=="":
                responderHTTP(conn, "text/plain", "Mensaje vacio", "400 Bad Request")
            else:
                registrarMensaje(f"WM_W - {texto}")
                registrarAuditoria(ip, "WM_W", "AVISO_CLIMA", texto)
                responderHTTP(conn, "text/plain", "Mensaje recibido")
        
        elif metodo=="POST" and ruta=="/api/ordenes":
            orden=json.loads(cuerpo) #{"accion": "BLOCK", "ws": "WS-01", "tiempo": 10}
            accion=orden.get("accion", "")
            ws=orden.get("ws", "")
            tiempo=str(orden.get("tiempo", ""))
            if accion not in ("START", "BLOCK", "ACTIVATE", "STOP", "REVOKE") or ws=="":
                responderHTTP(conn, "text/plain", "Orden no valida", "400 Bad Request")
            elif accion=="START" and not (tiempo.isdigit() and int(tiempo)>0):
                responderHTTP(conn, "text/plain", "Tiempo de riego no valido", "400 Bad Request")
            else:
                texto=ejecutarOrdenCentral(accion, ws, int(tiempo) if tiempo.isdigit() else 0, ip)
                responderHTTP(conn, "text/plain", texto)
        #WM_W informa del clima y la alerta
        elif metodo=="PUT" and ruta.startswith("/api/clima/"):
            id_ws=ruta.split("/")[3] #"/api/clima/WS-01" -> ["", "api", "clima", "WS-01"]
            datos=json.loads(cuerpo) #{"temperatura": 17.6, "clima": "Clouds", "alerta": false}
            texto=actualizarClima(id_ws, datos.get("temperatura"), datos.get("clima", "-"), datos.get("alerta", False), ip)
            if texto is None:
                responderHTTP(conn, "text/plain", f"La estacion {id_ws} no existe", "404 Not Found")
            else:
                responderHTTP(conn, "text/plain", texto)
        #wm_w cambia la ubicacion de una WS
        elif metodo=="PUT" and ruta.startswith("/api/estaciones/") and ruta.endswith("/ubicacion"):
            id_ws=ruta.split("/")[3] #"/api/estaciones/WS-01/ubicacion" -> ["", "api", "estaciones", "WS-01", "ubicacion"]
            datos=json.loads(cuerpo) #{"ubicacion": "Elche"}
            nueva_ubicacion=datos.get("ubicacion", "")
            if nueva_ubicacion=="":
                responderHTTP(conn, "text/plain", "Ubicacion no valida", "400 Bad Request")
            else:
                conexion=sqlite3.connect(DB_PATH)
                cursor=conexion.cursor()
                cursor.execute("UPDATE estaciones SET ubicacion=:ubicacion WHERE id_estacion=:idbuscado", {"ubicacion": nueva_ubicacion, "idbuscado": id_ws})
                conexion.commit()
                if cursor.rowcount==1:
                    registrarMensaje(f"WM_W - {id_ws} cambia su ubicacion a {nueva_ubicacion}")
                    registrarAuditoria(ip, "WM_W", "CAMBIO_UBICACION", f"{id_ws} -> {nueva_ubicacion}")
                    responderHTTP(conn, "text/plain", f"Ubicacion de {id_ws} cambiada a {nueva_ubicacion}")
                else:
                    responderHTTP(conn, "text/plain", f"La estacion {id_ws} no existe", "404 Not Found")
                conexion.close()
        #para contestar al registry
        #Registry->alta o renovacion de una WS
        elif metodo=="PUT" and ruta.startswith("/api/estaciones/"):
            #solo con la clave interna, si no error
            if not claveInternaValida(cabeceras):
                responderHTTP(conn, "text/plain", "No autorizado", "401 Unauthorized")
            else:
                id_ws=ruta.split("/")[3]
                datos=json.loads(cuerpo) #{"ubicacion": "Elche", "token": "...", "caduca": 1796...}
                texto, codigo=altaEstacion(id_ws, datos.get("ubicacion", ""), datos.get("token", ""), datos.get("caduca", 0), ip)
                responderHTTP(conn, "text/plain", texto, codigo)
        
        #revocar las claves de una WS con DELETE /api/estaciones/WS-xx/clave
        #va antes que la baja porque las dos rutas empiezan por /api/estaciones/
        elif metodo=="DELETE" and ruta.startswith("/api/estaciones/") and ruta.endswith("/clave"):
            id_ws=ruta.split("/")[3] #"/api/estaciones/WS-xx/clave" -> ["", "api", "estaciones", "WS-xx", "clave"]
            texto, codigo=revocarClave(id_ws, ip)
            responderHTTP(conn, "text/plain", texto, codigo)
        #Registry-> baja de una WS
        elif metodo=="DELETE" and ruta.startswith("/api/estaciones/"):
            #solo con la clave interna
            if not claveInternaValida(cabeceras):
                responderHTTP(conn, "text/plain", "No autorizado", "401 Unauthorized")
            else:
                id_ws=ruta.split("/")[3]
                texto, codigo=bajaEstacion(id_ws, ip)
                responderHTTP(conn, "text/plain", texto, codigo)
        else:
            responderHTTP(conn, "text/plain", "Ruta no encontrada", "404 Not Found")
    except (ValueError, AttributeError):
        #si el cuerpo no es JSON valido o no es un objeto
        responderHTTP(conn, "text/plain", "Peticion mal formada", "400 Bad Request")
    except (OSError, sqlite3.Error) as e:
        print(f"[WEB] Error atendiendo al navegador: {e}")
    finally:
        conn.close()

def servidorWeb(puerto):
    servidor_web=socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    servidor_web.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    servidor_web.bind(("0.0.0.0", puerto))
    servidor_web.listen()
    print(f"[API INTERNA] Interfaz de datos de la Central en el puerto {puerto} (API_Central y WM_Registry, red privada)")
    while True:
        conn, addr=servidor_web.accept()
        #hacemos que entregue addr tambien al hilo
        hilo=threading.Thread(target=atenderNavegador, args=(conn, addr), daemon=True)
        hilo.start()

#funcion auditoria
#creamos evento con fecha y hora, quien y desde donde, que hace, descripcion
def registrarAuditoria(ip, quien, accion, descripcion):
    evento={
        "fecha": datetime.now(ZONA_HORARIA).strftime("%d/%m/%Y %H:%M:%S"),
        "ip": ip,               #desde que IP
        "quien": quien,         #Que modulo lo ha hecho (FO, CENTRAL, WS)
        "accion": accion,       #Funcion que ha hecho (REGISTRO, AUTENTICACION, PETICION...)
        "descripcion": descripcion,
    }
    linea=json.dumps(evento, ensure_ascii=False) #ensure_ascii=False para que salgan bien las tildes
    with candado_auditoria:
        fichero=open(AUDIT_PATH, "a", encoding=FORMAT) #open "a" para append
        fichero.write(linea+"\n")
        fichero.close()
        auditoria_panel.append(evento)
        if len(auditoria_panel) > MAX_AUDITORIA:
            auditoria_panel.pop(0)
    print(f"[AUDITORIA] {linea}") 

#
def leerPeticionHTTP(conn):
    datos=conn.recv(4096)
    while b"\r\n\r\n" not in datos: #todavia no han llegado todas las cabeceras
        trozo=conn.recv(4096)
        if not trozo:
            return None #el cliente ha cerrado sin terminar
        datos+=trozo
    cabecera, cuerpo = datos.split(b"\r\n\r\n", 1) #antes de linea vacia cabeceras, lo de despues el cuerpo
    lineas=cabecera.decode(FORMAT).split("\r\n")
    primera=lineas[0].split(" ")
    if len(primera) < 2:
        return None
    metodo=primera[0]
    ruta=primera[1].split("?")[0] #quitamos lo que venga detras de ?
    cabeceras={}
    for linea in lineas[1:]:
        if ":" in linea:
            nombre, valor = linea.split(":", 1)
            cabeceras[nombre.strip().lower()] = valor.strip() #en minusculas porque cada navegador las escribe a su manera
    longitud=int(cabeceras.get("content-length", "0"))
    while len(cuerpo) < longitud: #seguimos leyendo por si son varios trozos
        trozo=conn.recv(4096)
        if not trozo:
            break
        cuerpo+=trozo
    return metodo, ruta, cabeceras, cuerpo.decode(FORMAT)


#WM_W nos informa del clima de una WS (PUT /api/clima/<id>)
#guardamos el clima, si hay alerta, dejamos la WS fuera de servicio
#si esta regando, termina de regar y luego OUT_OF_SERVICE
def actualizarClima(id_ws, temperatura, clima, alerta, ip):
    conexion=sqlite3.connect(DB_PATH)
    cursor=conexion.cursor()
    cursor.execute("SELECT estado, alerta_clima FROM estaciones WHERE id_estacion=:idbuscado", {"idbuscado": id_ws})
    fila=cursor.fetchone()
    if fila is None:
        conexion.close()
        return None #la estacion no existe
    estado=fila[0]
    alerta_antes=(fila[1]==1) #para saber si la alerta es nueva o ya la teniamos
    cursor.execute("UPDATE estaciones SET temperatura=:t, clima=:c, alerta_clima=:a WHERE id_estacion=:idbuscado",
                   {"t": temperatura, "c": clima, "a": 1 if alerta else 0, "idbuscado": id_ws})

    if alerta:
        if not alerta_antes:
            #alerta nueva: avisamos una sola vez y mandamos el mensaje de parada a la WS
            registrarMensaje(f"WM_W - alerta climatica en {id_ws}: {clima}, {temperatura} ºC")
            registrarAuditoria(ip, "WM_W", "ALERTA_CLIMA", f"{id_ws}: {clima}, {temperatura} ºC")
            orden={"ws": id_ws, "orden": "PARADA_CLIMA", "ts": time.time()}
            publicarOrden(producer_web, id_ws, orden)
            if estado=="WATERING":
                registrarMensaje(f"CENTRAL - {id_ws} termina su riego y despues queda OUT_OF_SERVICE")
        #si esta libre la paramos ya
        #si esta regando se parara en el siguiente aviso tras el FIN
        if estado=="AVAILABLE":
            cursor.execute("UPDATE estaciones SET estado='OUT_OF_SERVICE' WHERE id_estacion=:idbuscado", {"idbuscado": id_ws})
            registrarMensaje(f"CENTRAL - {id_ws} OUT_OF_SERVICE por alerta climatica")
            registrarAuditoria(ip, "CENTRAL", "CAMBIO_ESTADO", f"{id_ws} AVAILABLE -> OUT_OF_SERVICE por alerta climatica")
    elif alerta_antes:
        #la alerta se ha cancelado restauramos la WS
        registrarMensaje(f"WM_W - fin de la alerta climatica en {id_ws}")
        registrarAuditoria(ip, "WM_W", "FIN_ALERTA_CLIMA", f"{id_ws}: {clima}, {temperatura} ºC")
        orden={"ws": id_ws, "orden": "REANUDAR_CLIMA", "ts": time.time()}
        publicarOrden(producer_web, id_ws, orden)
        if estado=="OUT_OF_SERVICE":
            cursor.execute("UPDATE estaciones SET estado='AVAILABLE' WHERE id_estacion=:idbuscado", {"idbuscado": id_ws})
            registrarMensaje(f"CENTRAL - {id_ws} restaurada, estado AVAILABLE")
            registrarAuditoria(ip, "CENTRAL", "CAMBIO_ESTADO", f"{id_ws} OUT_OF_SERVICE -> AVAILABLE, fin de la alerta climatica")
    conexion.commit()
    conexion.close()
    producer_web.flush(5)
    return f"Clima de {id_ws} actualizado"

#para responder al Registry
#Comrpobar si la clave es valida
def claveInternaValida(cabeceras):
    if CENTRAL_API_KEY=="":
        return False #sin clave configurada no aceptamos altas de nadie
    #las rutas solo se aceptan si traen la clave interna en la cabecera X-Api-Key
    return secrets.compare_digest(cabeceras.get("x-api-key", ""), CENTRAL_API_KEY)

#alta o renovacion de una WS que nos manda registry
def altaEstacion(id_ws, ubicacion, token, caduca, ip):
    if id_ws=="" or ubicacion=="" or token=="":
        return "Faltan datos: ubicacion y token", "400 Bad Request"
    conexion=sqlite3.connect(DB_PATH)
    cursor=conexion.cursor()
    cursor.execute("SELECT id_estacion FROM estaciones WHERE id_estacion=:idbuscado", {"idbuscado": id_ws})
    if cursor.fetchone() is None:
        cursor.execute("INSERT INTO estaciones (id_estacion, ubicacion, estado, operador, token, token_caduca) VALUES (:id, :ubicacion, 'DISCONNECTED', '-', :token, :caduca)",
                        {"id": id_ws, "ubicacion": ubicacion, "token": hashToken(token), "caduca": caduca})
        texto=f"Estacion {id_ws} registrada en {ubicacion}"
        accion="REGISTRO_OK"
    else:
        #si existe, el alta renueva el token 
        cursor.execute("UPDATE estaciones SET ubicacion=:ubicacion, token=:token, token_caduca=:caduca WHERE id_estacion=:id",
                        {"id": id_ws, "ubicacion": ubicacion, "token": hashToken(token), "caduca": caduca})
        texto=f"Estacion {id_ws} ya registrada: token renovado"
        accion="RENOVACION_TOKEN"
    conexion.commit()
    conexion.close()
    registrarMensaje(f"{id_ws} - registrada en WM_Registry ({ubicacion}), DISCONNECTED hasta que se autentique" if accion=="REGISTRO_OK" else f"{id_ws} - token renovado en WM_Registry")
    registrarAuditoria(ip, id_ws, accion, f"{texto}")
    return texto, "200 OK"

#baja de una WS que nos manda registry
def bajaEstacion(id_ws, ip):
    conexion=sqlite3.connect(DB_PATH)
    cursor=conexion.cursor()
    cursor.execute("SELECT estado FROM estaciones WHERE id_estacion=:idbuscado", {"idbuscado": id_ws})
    fila=cursor.fetchone()
    if fila is None:
        conexion.close()
        return f"La estacion {id_ws} no existe", "404 Not Found"
    if fila[0]=="WATERING":
        conexion.close()
        return f"La estacion {id_ws} esta regando, no se puede dar de baja ahora", "400 Bad Request"
    cursor.execute("DELETE FROM estaciones WHERE id_estacion=:idbuscado", {"idbuscado": id_ws})
    conexion.commit()
    conexion.close()
    ultimo_latido.pop(id_ws, None)
    #si se da de baha alguna estacion q estaba en error limpiamos su aviso
    errores_cifrado.pop(id_ws, None)
    registrarMensaje(f"{id_ws} - dada de baja en WM_Registry")
    registrarAuditoria(ip, id_ws, "BAJA", f"Estacion {id_ws} dada de baja")
    return f"Estacion {id_ws} dada de baja", "200 OK"



######################### MAIN ##########################

#Encargada de recibir pediciones y gestionar las conexiones con los clientes

if len(sys.argv)==4 or len(sys.argv)==5:    
    #puerto de escucha que ofrece al ws_wm_m
    PORT= int(sys.argv[1])
    
    SERVER = "0.0.0.0"#Acepta conexiones de cualquier red
    ADDR = (SERVER, PORT)
    
    IP_KAFKA=sys.argv[2]
    PORT_KAFKA=int(sys.argv[3])
    PUERTO_WEB=int(sys.argv[4]) if len(sys.argv)==5 else 8080 #si no nos lo pasan, el panel web va en el 8080
    producer_web=Producer({"bootstrap.servers": f"{IP_KAFKA}:{PORT_KAFKA}"})
    
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1) #reinicia central sin esperar a que el sistema libere el puerto
    server.bind(ADDR) #asociamos el socket a la direccion y puerto del servidor

    #en Railway la clave privada no puede ir en GitHub ni en la imagen: llega en la variable CENTRAL_KEY_PEM
    #la escribimos en un fichero temporal (fuera del volumen de datos), la cargamos y lo borramos
    clave_pem=os.environ.get("CENTRAL_KEY_PEM", "")
    if clave_pem!="":
        KEY_CENTRAL="/tmp/central_key.pem"
        fichero=open(KEY_CENTRAL, "w")
        fichero.write(clave_pem.replace("\\n", "\n")) #por si al pegarla en Railway los saltos de linea quedan como \n
        fichero.close()
    #contexto TLS del servidor
    #certificado publico + clave privada de la Central
    contexto_tls=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    try:
        contexto_tls.load_cert_chain(CERT_CENTRAL, KEY_CENTRAL)
    except (OSError, ssl.SSLError) as e:
        print(f"No puedo cargar el certificado de la Central ({CERT_CENTRAL}, {KEY_CENTRAL}): {e}")
        sys.exit(1)
    if clave_pem!="":
        os.remove(KEY_CENTRAL) #ya esta cargada en memoria: no la dejamos en el disco
    
    if CENTRAL_API_KEY=="":
        print("AVISO: no hay CENTRAL_API_KEY. WM_Registry no podra dar de alta estaciones")


    print("[STARTING] Servidor inicializándose...")
    #cargamos las estaciones de la base de datos
    print("Estaciones Registradas")
    cargarEstaciones()

    #HILO POR CADA PETICION
    hilo_kafka = threading.Thread(target=escucharPeticiones, daemon=True)
    hilo_kafka.start()
    
    hilo_caudal = threading.Thread(target=escucharCaudal, daemon=True)
    hilo_caudal.start()

    hilo_latidos = threading.Thread(target=escucharLatidos, daemon=True)
    hilo_latidos.start()

    hilo_web = threading.Thread(target=servidorWeb, args=(PUERTO_WEB,), daemon=True)
    hilo_web.start()

    hilo_kafka_estado = threading.Thread(target=vigilarKafka, daemon=True)
    hilo_kafka_estado.start()

    start()
else:
    print("Argumentos incorrectos. Prueba: python3 WM_CENTRAL.py <Puerto> <Ip_Kafka> <Puerto_Kafka> <Puerto_Web>")
