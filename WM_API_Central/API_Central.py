import socket
import threading
import sys
import os
import json
import requests

FORMAT="utf-8"
ESPERA=10
central_caida=False 

#lee peticion http entera
def leerPeticionHTTP(conn):
    datos=conn.recv(4096)
    while b"\r\n\r\n" not in datos: 
        trozo=conn.recv(4096)
        if not trozo:
            return None #cierra sin terminar la peticion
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
    return metodo, ruta, cabeceras, cuerpo

#responde al cliente
def responderHTTP(conn, tipo, cuerpo, codigo="200 OK"):
    if isinstance(cuerpo, str):
        cuerpo=cuerpo.encode(FORMAT)
    cabecera=f"HTTP/1.1 {codigo}\r\nContent-Type: {tipo}; charset=utf-8\r\n"
    cabecera+="Access-Control-Allow-Origin: *\r\n"
    cabecera+="Access-Control-Allow-Methods: GET, POST, PUT, DELETE, OPTIONS\r\n"
    cabecera+="Access-Control-Allow-Headers: Content-Type\r\n"
    cabecera+=f"Content-Length: {len(cuerpo)}\r\nConnection: close\r\n\r\n"
    conn.sendall(cabecera.encode(FORMAT)+cuerpo)

#reenvia peticion y devuelve respuesta al cliente
def reenviar(conn, metodo, ruta, cabeceras, cuerpo, ip):
    global central_caida
    cabeceras_central={"Content-Type": cabeceras.get("content-type", "application/json"), "X-Real-IP": ip} #lo que le pasamos a la central
    if "x-api-key" in cabeceras:
        cabeceras_central["X-Api-Key"]=cabeceras["x-api-key"]
    try:
        respuesta=requests.request(metodo, URL_CENTRAL+ruta, data=cuerpo, headers=cabeceras_central, timeout=ESPERA)
    except requests.RequestException:
        if not central_caida:
            print("[API_Central] WM_Central no disponible")
            central_caida=True
        responderHTTP(conn, "application/json", json.dumps({"error": "WM_Central no disponible"}), "503 Service Unavailable")
        return
    if central_caida:
        print("[API_Central] Conexion con WM_Central restablecida")
        central_caida=False
    tipo=respuesta.headers.get("Content-Type", "text/plain").split(";")[0]
    responderHTTP(conn, tipo, respuesta.content, f"{respuesta.status_code} {respuesta.reason}")

#hilo por cliente
def atenderCliente(conn, addr):
    try:
        conn.settimeout(ESPERA) 
        peticion=leerPeticionHTTP(conn)
        if peticion is None:
            return
        metodo, ruta, cabeceras, cuerpo = peticion
        ip=cabeceras.get("x-real-ip", addr[0])
        if metodo=="OPTIONS":
            responderHTTP(conn, "text/plain", "")
        elif ruta.startswith("/api/"):
            reenviar(conn, metodo, ruta, cabeceras, cuerpo, ip)
        else:
            responderHTTP(conn, "application/json", json.dumps({"error": "Ruta no encontrada"}), "404 Not Found")
    except (OSError, ValueError) as e:
        print(f"[API_Central] Error atendiendo a {addr}: {e}")
    finally:
        conn.close()

#main

if len(sys.argv)==3:
    PUERTO=int(os.environ.get("PORT", sys.argv[1])) 
    URL_CENTRAL=sys.argv[2].rstrip("/") 

    servidor=socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    servidor.bind(("0.0.0.0", PUERTO))
    servidor.listen()
    print(f"[API_Central] Escuchando en el puerto {PUERTO}. WM_Central en {URL_CENTRAL}")
    while True:
        conn, addr=servidor.accept()
        hilo=threading.Thread(target=atenderCliente, args=(conn, addr), daemon=True)
        hilo.start()
else:
    print("Argumentos incorrectos. Prueba: python3 API_Central.py <Puerto> <URL_WM_Central>   (ej: 8000 http://localhost:8080)")