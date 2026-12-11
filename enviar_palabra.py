"""Script de la guía: envía palabras a un socket con intervalos aleatorios (0.5 a 2 s).

Úsalo contra un servidor nc en modo escucha (las palabras aparecen en la terminal de nc):
    Terminal 1:  nc -lk 8888
    Terminal 2:  ~/Descargas/spark-standalone/.venv/bin/python enviar_palabra.py 8888

Nota: la guía usa el puerto 88, pero los puertos menores a 1024 requieren root en Linux.
Este script es CLIENTE de nc: lo que envía lo muestra nc, no llega a Spark. Para el
Caso 1 se escribe directamente en la terminal de "nc -lk 9999".
"""
import random
import socket
import sys
import time


def enviar_palabra(palabra, host='localhost', puerto=88):
    cliente_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        cliente_socket.connect((host, puerto))
        palabra = palabra + '\n'
        cliente_socket.sendall(palabra.encode())
        intervalo = random.uniform(0.5, 2)
        time.sleep(intervalo)
    finally:
        cliente_socket.close()


if __name__ == "__main__":
    puerto = int(sys.argv[1]) if len(sys.argv) > 1 else 8888
    palabras = ["hola", "mundo", "python", "netcat", "socket"]
    palabras = palabras * 2
    for palabra in palabras:
        enviar_palabra(palabra, puerto=puerto)
        print("enviado:", palabra)
