"""cifrado - Cifrado simetrico de WaterManagement (Release 2).

Fernet = AES-128-CBC + HMAC-SHA256 + marca de tiempo. Cifra Y autentica: si alguien altera un
mensaje (MITM) el HMAC no cuadra y descifrar lanza InvalidToken.

- Credencial (la da WM_Registry)  -> se deriva una clave Fernet para la PRUEBA de autenticacion
                                     y para cifrar la clave de sesion que Central envia al Monitor.
- Clave de sesion (la da Central)  -> unica por WS; cifra todos los mensajes Kafka Central <-> Engine.
"""
import base64
import hashlib
import json

from cryptography.fernet import Fernet, InvalidToken   # InvalidToken se re-exporta para los modulos

TTL_PRUEBA_S = 60      # una prueba copiada solo sirve durante 60 s (anti-replay)


def generar_clave() -> str:
    """Clave de sesion nueva (32 bytes aleatorios en base64)."""
    return Fernet.generate_key().decode()


def clave_desde_credencial(credencial: str) -> bytes:
    """Deriva una clave Fernet de la credencial (SHA-256 -> 32 bytes -> base64)."""
    return base64.urlsafe_b64encode(hashlib.sha256(credencial.encode()).digest())


def cifrar_texto(clave, texto: str) -> str:
    return Fernet(clave).encrypt(texto.encode()).decode()


def descifrar_texto(clave, token: str, ttl=None) -> str:
    """Lanza InvalidToken si la clave no es la correcta, el token se altero o caduco."""
    return Fernet(clave).decrypt(token.encode(), ttl=ttl).decode()


# ------------------ Prueba de posesion (AUTH sin enviar la credencial) ------------------
def crear_prueba(credencial: str, ws_id: str) -> str:
    return cifrar_texto(clave_desde_credencial(credencial), ws_id)


def verificar_prueba(credencial: str, ws_id: str, prueba: str) -> bool:
    try:
        return descifrar_texto(clave_desde_credencial(credencial), prueba, ttl=TTL_PRUEBA_S) == ws_id
    except (InvalidToken, ValueError):
        return False


# ------------------ Sobres para Kafka ------------------
def _id_de(datos) -> str:
    """idWS de un mensaje (los tickets lo llevan dentro de {"ticket": {...}})."""
    ticket = datos.get("ticket") if isinstance(datos.get("ticket"), dict) else {}
    return str(datos.get("idWS") or ticket.get("idWS") or "")


def envolver(clave, datos: dict) -> dict:
    """{"idWS": <en claro, para enrutar y saber que clave usar>, "cifrado": <todo el mensaje>}"""
    return {"idWS": _id_de(datos), "cifrado": cifrar_texto(clave, json.dumps(datos))}


def desenvolver(clave, sobre: dict) -> dict:
    """Descifra un sobre. Lanza InvalidToken/ValueError si no es valido o el idWS no coincide."""
    datos = json.loads(descifrar_texto(clave, sobre["cifrado"]))
    if _id_de(datos) != str(sobre.get("idWS")):
        raise ValueError("el idWS del sobre no coincide con el del contenido")
    return datos


class ProductorCifrado:
    """Envuelve un JsonProducer: cifra cada mensaje con la clave ACTUAL de la WS.
    Asi el Engine no cambia ninguna de sus llamadas a self.productor.send(...)."""

    def __init__(self, productor, obtener_clave):
        self.productor = productor
        self.obtener_clave = obtener_clave       # funcion -> clave actual (o None)

    def send(self, topic, datos, pais):
        clave = self.obtener_clave()
        if clave is None:
            print(f"[CIFRADO] Sin clave de sesion: mensaje a {topic} NO enviado", flush=True)
            return False
        return self.productor.send(topic, envolver(clave, datos), pais)

    def flush(self):
        self.productor.flush()
