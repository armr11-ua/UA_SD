"""cliente_registry - Cliente HTTPS del Monitor para hablar con WM_Registry.

Variables de entorno:
  REGISTRY_HOST, REGISTRY_PORT (8443), REGISTRY_CA (ruta a ca.crt)
  WS_CERT, WS_KEY  (opcional, mTLS: certificado de ESTA WS firmado por la CA, CN = idWS)"""
import http.client
import json
import os
import ssl

TIMEOUT_S = 5


def _contexto_tls():
    # Solo se confia en NUESTRA CA (no en las publicas): un servidor falso no puede suplantar al Registry.
    # check_hostname queda activado: REGISTRY_HOST debe aparecer en el SAN del certificado.
    contexto = ssl.create_default_context(cafile=os.environ.get("REGISTRY_CA", "certs/ca.crt"))
    if os.environ.get("WS_CERT"):
        # mTLS: la WS tambien se identifica con su propio certificado
        contexto.load_cert_chain(os.environ["WS_CERT"], os.environ["WS_KEY"])
    return contexto


def _peticion(metodo, ruta, cuerpo=None, cabeceras=None):
    """Devuelve (codigo_http, dict). Lanza OSError/ssl.SSLError si no se puede conectar."""
    conexion = http.client.HTTPSConnection(os.environ.get("REGISTRY_HOST", "localhost"),
                                           int(os.environ.get("REGISTRY_PORT", "8443")),
                                           context=_contexto_tls(), timeout=TIMEOUT_S)
    try:
        datos = json.dumps(cuerpo).encode() if cuerpo is not None else None
        conexion.request(metodo, ruta, body=datos,
                         headers={"Content-Type": "application/json", **(cabeceras or {})})
        respuesta = conexion.getresponse()
        contenido = respuesta.read()
        return respuesta.status, (json.loads(contenido) if contenido else {})
    finally:
        conexion.close()


def dar_de_alta(ws_id, ubicacion, pais):
    return _peticion("PUT", f"/api/registry/ws/{ws_id}", {"ubicacion": ubicacion, "pais": pais})


def dar_de_baja(ws_id, credencial):
    return _peticion("DELETE", f"/api/registry/ws/{ws_id}",
                     cabeceras={"Authorization": f"Bearer {credencial}"})
