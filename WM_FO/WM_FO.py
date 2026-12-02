#solicita la activación el riego de una estación determinada
#enviará peticion a la central y esta autoriza o deniega
import threading
from confluent_kafka import Consumer, Producer, KafkaError
import sys
import json
import time
import socket
import os

#ARGUMENTOS
#IP y puerto del Broker/Bootstrap-server del gestor de colas.
# ID del operador: Identificador único con que ese operador está dado de alta en CENTRAL.

FORMAT="utf-8"
TOPIC_PETICIONES="wm.peticiones"
TOPIC_RESPUESTAS="wm.respuestas"
ESPERA_RESPUESTA=4 # 4segundo es los maximo que espera sea exito o fracaso
TIMEOUT_RESPUESTA = 15 #max tiempo que se espera respuesta de la central
RESULTADOS_FINALES = {"AUTORIZADA", "DENEGADA", "DISPONIBLES"}

resultados = {} 
condicion = threading.Condition()
detener = threading.Event()

#va leyendo las respuestas de la central y las muestra por pantalla
def escucharRespuestas(consumer):
    try:
        while not detener.is_set():
            try:
                msg=consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() not in (KafkaError.UNKNOWN_TOPIC_OR_PART, KafkaError._PARTITION_EOF):
                        print(f"[KAFKA] {msg.error()}")
                    continue
                
                respuesta=json.loads(msg.value().decode(FORMAT))
                if respuesta.get("operador")!=ID_OPERADOR:
                    continue
                #de un riego de antes de abrir el FO no mostramos cada segundo, solo el resultado final
                if respuesta.get("ts",0)<INICIO and respuesta.get("resultado")=="REGANDO":
                    continue
                
                #si aparece una lista de estaciones disponibles si no la pedimos o si es antigua
                if respuesta.get("resultado")=="DISPONIBLES" and time.time()-respuesta["ts"]>TIMEOUT_RESPUESTA:
                    continue
                
                if respuesta["resultado"]=="DISPONIBLES":
                    print(f"\n[CENTRAL] Estaciones disponibles:{respuesta['motivo']}")
                else:
                    print(f"\n[CENTRAL] {respuesta['ws']}: {respuesta['resultado']} - {respuesta['motivo']}")
                
                with condicion:
                    #me guardo los estados por si la red va lenta
                    resultados.setdefault(respuesta["ts"], set()).add(respuesta["resultado"])
                    condicion.notify_all()
            except (json.JSONDecodeError, KeyError, TypeError, UnicodeDecodeError):
                continue #mensaje mal formado lo ignoramos
            except Exception as e:
                print(f"[KAFKA] Error leyendo respuestas: {e}")
                time.sleep(2)
    finally:
        consumer.close()
 
#solicitar a central un suministro en un ws

def solicitarRiego(ws, tiempo):
    
    peticion={"operador": ID_OPERADOR, "ws":ws, "tiempo":tiempo,"ts":time.time(), "ip": IP_EQUIPO}
    print(f"Envio la peticion: {peticion}")

    try:
        producer.produce(TOPIC_PETICIONES,key=ID_OPERADOR, value=json.dumps(peticion))
    except BufferError:
        print("Imposible enviar la peticion a Kafka, buffer lleno")
        return None

    pendientes=producer.flush(10)
    if pendientes>0:
        print("Imposible conectar con kafka")
        producer.purge()
        producer.flush(1)
        return None
    return peticion["ts"]

#espera a que la central conteste a la peticion con ese ts
#devuelve el resultado, o None si no contesta a tiempo
def esperarResultado(ts):
    limite=time.time()+TIMEOUT_RESPUESTA
    with condicion:
        while True:
            estados=resultados.get(ts, set())
            for final in RESULTADOS_FINALES:
                if final in estados:
                    return final
            restante=limite-time.time()
            if restante<=0:
                return None
            condicion.wait(restante)

#Espera a que la estacion termine el riego

def esperarFin(ts,tiempo):
    limite=time.time()+tiempo+TIMEOUT_RESPUESTA
    with condicion:
        while "FINALIZADO" not in resultados.get(ts,set()):
            restante=limite-time.time()
            if restante<=0:
                return False
            condicion.wait(restante)
        return True

#pide a la central la lista de estaciones disponibles y espera a que conteste
def verEstaciones():
    peticion={"operador": ID_OPERADOR, "tipo": "LISTAR", "ts": time.time(), "ip": IP_EQUIPO}
    try:
        producer.produce(TOPIC_PETICIONES, key=ID_OPERADOR, value=json.dumps(peticion))
    except BufferError:
        print("Imposible enviar la peticion a Kafka, buffer lleno")
        return
    if producer.flush(10)>0:
        print("Imposible conectar con kafka")
        producer.purge()
        producer.flush(1)
        return
    if esperarResultado(peticion["ts"]) is None:
        print("Imposible conectar con WM_Central")

#pide un riego y espera hasta su conclusion, denegado o riego terminado
def solicitarEsperar(ws, tiempo):
    ts=solicitarRiego(ws,tiempo)
    if ts is None:
        return
    resultado=esperarResultado(ts)
    if resultado is None:
        print("Imposible conectar con WM_Central")
    elif resultado=="AUTORIZADA":
        if not esperarFin(ts, tiempo):
            print("El riego no ha informado de su finalizacion.")
            
#leer un fichero todos los servicios que va a solicitar
#cada linea tendrá un servicio, formato ID-WS#TIEMPO
def leerFichero(nombre):
    
    try:
        fichero=open(nombre)
    except OSError:
        print(f"No se puede abrir el fichero {nombre}")
        return
    
    lineas=fichero.readlines()
    fichero.close()

    #recorro las lineas del fichero y solicito uno a uno
    for linea in lineas:
        linea=linea.strip()
        if linea=="":
            continue
        
        partes=linea.split('#')
       
        if len(partes)!=2:
            print(f"Linea no valida: '{linea}'. Formato correcto: WS-XX#segundos")
            continue #nos slatamos la linea
        ws=partes[0]
        try:
            tiempo=int(partes[1])
        except ValueError:
            print(f"Linea no valida: '{linea}'. Formato correcto: WS-XX#segundos")
            continue # nos la saltamos si da error
        #solicitamos servicio 
        print(f"Servicio del fichero: {ws} durante {tiempo} segundos")
        solicitarEsperar(ws,tiempo)
        
        #esperamos antes de pedir el siguiente servicio
        time.sleep(ESPERA_RESPUESTA)


######################### MAIN ##########################

if len(sys.argv)==4 or len(sys.argv)==5:
    
    IP_K = sys.argv[1]
    PORT_K = int(sys.argv[2])
    ID_OPERADOR = sys.argv[3]
    FICHERO = sys.argv[4] if len(sys.argv)==5 else None
    INICIO=time.time()
    
    #IP de este equipo, para que la auditoria sepa quien y desde donde
    IP_EQUIPO=os.environ.get("IP_EQUIPO", "")
    if IP_EQUIPO=="":
        #socket udp que no establece conexion
        s=socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80)) #eligimos por que red saldriamos
        IP_EQUIPO=s.getsockname()[0]
        s.close()
    print(f"IP de este equipo: {IP_EQUIPO}")
    
    producer = Producer({"bootstrap.servers": f"{IP_K}:{PORT_K}"})

        #group id fijo por operador
        #si el FO se cierra, al volver recibe lo que le falto
    consumer = Consumer({
        "bootstrap.servers": f"{IP_K}:{PORT_K}",
        "group.id": f"wm-fo-{ID_OPERADOR}", #kafka recuerda por donde ibamos aunque el FO se cierre
        "auto.offset.reset": "latest", #kafka continua por donde se quedó
        "enable.auto.commit": True, #kafka apunta donde lee fo
        "session.timeout.ms": 10000, 
        #si el FO cae, y se reabre en 10 segundos, no tiene que esperar a
        #que caduque el anterior, lee de nuevo
        
    })
    consumer.subscribe([TOPIC_RESPUESTAS])
    #esperamos a que se asigne el topic
    limite=time.time()+15
    while not consumer.assignment() and time.time()<limite:
        consumer.poll(0.5)
    hilo_respuestas=threading.Thread(target=escucharRespuestas, args=(consumer,), daemon=True)
    hilo_respuestas.start()

    if FICHERO is not None:
        leerFichero(FICHERO)

    salir=False
    
    while not salir:
        
        print("1. Solicitar riego")
        print("2. Leer servicios de un fichero")
        print("3. Ver estaciones disponibles")
        print("4. Salir")
        opcion = input("Opción: ")
        if opcion == "":
            continue 

        if opcion == "1":
            ws = input("ID de la estación: ")
            if ws == "":
                print("ID no válido")
                continue
            try:
                tiempo = int(input("Tiempo de riego (segundos): "))
            except ValueError:
                print("Tiempo no válido")
                continue
            if tiempo <= 0:
                print("Tiempo no válido")
                continue
            solicitarEsperar(ws, tiempo)
            
        elif opcion == "2":
            nombre = input("Nombre del fichero: ")
            leerFichero(nombre)
        elif opcion == "3":
            verEstaciones()
        elif opcion == "4":
            salir = True
        else:
            print("Opción no válida")
            
    detener.set()#paro el hilo
    hilo_respuestas.join(timeout=3)

else:
    print("Necesito estos argumentos: <IP_KAFKA> <PORT_KAFKA> <ID_OPERADOR> [fichero]")
        
