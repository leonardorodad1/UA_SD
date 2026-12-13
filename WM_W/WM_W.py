#Determinará la viabilidad de operación de una WS 
#en función al clima de su localización.

import sys
import time
import threading
import requests

#Constantes 
URL_OPENWEATHER="https://api.openweathermap.org/data/2.5/weather"
FICHERO_APIKEY="apikey.txt"
INTERVALO=4 #segundos entre consultas
ESPERA=10 #segundos maximos que esperamos una respuesta (la Central puede tardar si Kafka va lento)
CLIMA_ADVERSO=("Rain", "Thunderstorm", "Snow") #valores de weather[0].main que cuentan como lluvia

climas={} #ultimo clima de cada WS, para el menu
errores={} #errores que ya hemos mostrado, para no repetirlos cada 4 s

#muestra un error solo la primera vez que aparece
def mostrarError(clave, texto):
    if errores.get(clave)!=texto:
        errores[clave]=texto
        print(f"\n[WM_W] {texto}")
        if clave!="api":
            #avisamos a la central
            try:
                requests.post(f"{URL_API}/api/mensajes", json={"texto": texto}, timeout=ESPERA)
            except requests.RequestException:
                pass #si la Central no responde ya lo mostramos aqui con el error "api"

#si habia un error y ya no lo hay, avisamos de que se ha restaurado
def quitarError(clave, texto):
    if clave in errores:
        del errores[clave]
        print(f"\n[WM_W] {texto}")
        if clave!="api":
            try:
                requests.post(f"{URL_API}/api/mensajes", json={"texto": texto}, timeout=ESPERA)
            except requests.RequestException:
                pass
        
#Con un menu podrá
#Introducir/modificar las ciudades de las WS
#opcion 1 del menu
def verClima():
    if len(climas)==0:
        print("Todavia no hay datos de clima")
    for id_ws in climas:
        c=climas[id_ws]
        situacion="ALERTA" if c["alerta"] else "OK"
        print(f"   {id_ws} - {c['ciudad']}: {c['temperatura']} ºC, {c['clima']} -> {situacion} (consultado a las {c['hora']})")

#opcion 2 del menu: cambia la ciudad de una WS en la Central, sin reiniciar nada
def cambiarCiudad():
    id_ws=input("ID de la estacion: ").strip()
    ciudad=input("Nueva ciudad: ").strip()
    if id_ws=="" or ciudad=="":
        print("Datos no validos")
        return
    try:
        respuesta=requests.put(f"{URL_API}/api/estaciones/{id_ws}/ubicacion", json={"ubicacion": ciudad}, timeout=ESPERA)
        print(respuesta.text)
    except requests.RequestException:
        print("Imposible conectar con API_Central")


#Cada 4 segundos, se conectará a OPENWEATHER para consultar el clima
def vigilarClima():
    while True:
        #1 pedimos a API_Central las estaciones y su ubicacion
        try:
            estaciones=requests.get(f"{URL_API}/api/estaciones", timeout=ESPERA).json()
            quitarError("api", "Conexion con API_Central restablecida")
        except (requests.RequestException, ValueError):
            mostrarError("api", "Imposible conectar con API_Central")
            time.sleep(INTERVALO)
            continue

        for estacion in estaciones:
            id_ws=estacion["id"]
            ciudad=estacion["ubicacion"]

            #2 consultamos OpenWeather para su ciudad
            try:
                respuesta=requests.get(URL_OPENWEATHER, params={"q": ciudad, "units": "metric", "appid": API_KEY}, timeout=ESPERA)
            except requests.RequestException:
                mostrarError("openweather", "Imposible acceder al clima. Conexion con OpenWeather no disponible")
                break #si OpenWeather no responde no seguimos con el resto de WS
            if respuesta.status_code==401:
                mostrarError("openweather", "La API key de OpenWeather no es valida")
                break
            quitarError("openweather", "Conexion con OpenWeather restablecida")
            if respuesta.status_code!=200:
                mostrarError(id_ws, f"{id_ws}: la ciudad '{ciudad}' no existe en OpenWeather")
                continue
            quitarError(id_ws, f"{id_ws}: la ciudad '{ciudad}' ya es valida")

            datos=respuesta.json()
            temperatura=datos["main"]["temp"]
            clima=datos["weather"][0]["main"] #Clear, Clouds, Rain, Snow...
            alerta=temperatura<0 or clima in CLIMA_ADVERSO

            #avisamos por pantalla solo cuando la alerta empieza o acaba
            anterior=climas.get(id_ws)
            if alerta and (anterior is None or not anterior["alerta"]):
                print(f"\n[WM_W] ALERTA en {id_ws} ({ciudad}): {clima}, {temperatura} ºC")
            elif not alerta and anterior is not None and anterior["alerta"]:
                print(f"\n[WM_W] Fin de la alerta en {id_ws} ({ciudad}): {clima}, {temperatura} ºC")
            climas[id_ws]={"ciudad": ciudad, "temperatura": temperatura, "clima": clima,
                           "alerta": alerta, "hora": time.strftime("%H:%M:%S")}

            #3 se lo mandamos a la Central
            try:
                requests.put(f"{URL_API}/api/clima/{id_ws}", json={"temperatura": temperatura, "clima": clima, "alerta": alerta}, timeout=ESPERA)
            except requests.RequestException:
                mostrarError("api", "Imposible conectar con API_Central")
        time.sleep(INTERVALO)

#Notificar alerta a Central via API_Central
#Si la temperatura baja de 0ºC (o llueve), 
#notificará la alerta a WM_Centra

#Si se está realizando un
#riego, el mismo finalizará con normalidad y 
#posteriormente la WS pasará a modo Out of Service

######################### MAIN ##########################

if len(sys.argv)==2:
    URL_API=sys.argv[1].rstrip("/") #direccion de API_Central

    #la API key se lee de un fichero, nunca del codigo
    try:
        fichero=open(FICHERO_APIKEY)
        API_KEY=fichero.read().strip()
        fichero.close()
    except OSError:
        API_KEY=""
    if API_KEY=="":
        API_KEY=input(f"No encuentro {FICHERO_APIKEY}. Introduce la API key de OpenWeather: ").strip()

    hilo=threading.Thread(target=vigilarClima, daemon=True)
    hilo.start()
    print(f"WM_W consultando el clima cada {INTERVALO} s. API_Central en {URL_API}")

    salir=False
    while not salir:
        print("\n1. Ver clima de las estaciones")
        print("2. Cambiar la ciudad de una estacion")
        print("3. Salir")
        opcion=input("Opcion: ")
        if opcion=="1":
            verClima()
        elif opcion=="2":
            cambiarCiudad()
        elif opcion=="3":
            salir=True
        elif opcion!="":
            print("Opcion no valida")
else:
    print("Argumentos incorrectos. Prueba: python3 WM_W.py <URL_API_Central>   (ej: http://localhost:8080)")