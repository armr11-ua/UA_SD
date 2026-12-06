#cifrado simetrico
#FERNET = AES-128-CBC + HMAC-SHA256 + marca de tiempo
#Cifra y autentica: si alguien altera un mensaje (MITM) el HMAC no cuadra y descifrar
#lanza InvalidToken

#La credencial que da registro se deriva una clave Fernet para la prueba de autenticacion
#y para cifrar la clave de sesion que central envia al monitor

#La clave de sesion que da la central es unica por WS y cifra todos los mensajes
#entre kafka central y el engine
import base64
import hashlib
import json

from cryptography.fernet import Fernet, InvalidToken 

TTL_PRUEBA_S = 60  #segundos que dura la prueba de autenticacion (despues hay que volver a pedirla)

#clave de sesion nueva (son 32 bytes aleatorios en base64)
def generar_clave() -> str:
    return Fernet.generate_key().decode()

#deriva una clave fernet de la credencial (SHA-256 -> 32 bytes -> base64)
def clave_desde_credencial(credencial: str) -> bytes:
    return base64.urlsafe_b64encode(hashlib.sha256(credencial.encode()).digest())

def cifrar_texto(clave, texto: str) -> str:
    return Fernet(clave).encrypt(texto.encode()).decode()

#lanza InvalidToken si la clave no es la correcta, el token se altero o caduco
def descifrar_texto(clave, token: str, ttl=None) -> str:
    return Fernet(clave).decrypt(token.encode(), ttl=ttl).decode()


#Prueba de posesion
def crear_prueba(credencial: str, ws_id: str) -> str:
    return cifrar_texto(clave_desde_credencial(credencial), ws_id)


def verificar_prueba(credencial: str, ws_id: str, prueba: str) -> bool:
    try: 
        return descifrar_texto(clave_desde_credencial(credencial),
                               prueba, ttl= TTL_PRUEBA_S) == ws_id
    except (InvalidToken, ValueError):
        return False

#carta kafka
def _id_de(datos) -> str:
    #idWS de un mensaje (los tickets lo llevan dentro de un json)
    ticket = datos.get("ticket") if isinstance(datos.get("ticket"),dict) else {}
    return str(datos.get("idWS") or ticket.get("idWS") or "")

def envolver(clave, datos:dict) -> str:
    #deja el idWS y cifra el resto del mensaje (json) con la clave de sesion
    return {"idWS": _id_de(datos), "cifrado": cifrar_texto(clave, json.dumps(datos))}

def desenvolver(clave, sobre: dict) -> dict:
    #descifra el mensaje (json) con la clave de sesion y devuelve un dict
    datos = json.loads(descifrar_texto(clave, sobre["cifrado"]))
    if _id_de(datos) != str(sobre.get("idWS")):
        raise ValueError("el idWS del sobre no coincide con el del contenido")
    return datos

#cifra cada mensaje con la clave ACTUAL de la WS
class ProductorCifrado:
    def __init__(self, productor, obtener_clave):
        self,productor = productor
        self.obtener_clave = obtener_clave

    def send(self, topic, datos, pais):
        clave = self.obtener_clave()
        if clave is None:
            print(f"[CIFRADO] Sin clave de sesion: mensaje a {topic} descartado", flush=True)
            return False
        return self.productor.send(topic, envolver(clave, datos) pais)
    
    def flush(self):
        self.productor.flush()
        