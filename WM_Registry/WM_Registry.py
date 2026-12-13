"""WM_Registry - Alta / baja de Watering Stations mediante API REST sobre HTTPS.

Uso: python WM_Registry.py <puerto_https> <fichero_bd> <cert.pem> <key.pem>

  PUT    /api/registry/ws/<id>   {"ubicacion":..., "pais":...}     -> 201 {"credencial": ...} | 409
  GET    /api/registry/ws/<id>                                     -> 200 datos (SIN credencial) | 404
  GET    /api/registry/ws                                          -> 200 lista
  DELETE /api/registry/ws/<id>   Authorization: Bearer <credencial> -> 200 | 401 | 404

Opcional (REGISTRY_MTLS=1): TLS mutuo. El cliente presenta un certificado firmado por nuestra CA
con CN = idWS, y solo puede dar de alta / baja SU propio ID (403 si no coincide).
"""
import json
import os
import re
import secrets
import time
import ssl
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from BD.WM_BD import BaseDatos
from auditoria import Auditoria
from topics import es_pais_valido

RUTA_WS = re.compile(r"^/api/registry/ws/([A-Za-z0-9_-]{1,10})$")
TAMANO_MAXIMO_CUERPO = 10_000
MTLS = os.environ.get("REGISTRY_MTLS") == "1"


class Registry:
    def __init__(self, ruta_bd):
        self.bd = BaseDatos(ruta_bd, lambda texto: print(f"[REGISTRY] {texto}", flush=True))
        self.bd.crear_tablas()
        ruta_auditoria = os.environ.get("AUDIT_PATH",
                                        os.path.join(os.path.dirname(os.path.abspath(ruta_bd)), "auditoria.log"))
        self.auditoria = Auditoria(ruta_auditoria, "WM_Registry", self.bd)

    def escribir_log(self, texto):
        print(f"[REGISTRY {time.strftime('%H:%M:%S')}] {texto}", flush=True)

    def alta(self, ws_id, ubicacion, pais, ip):
        if not ubicacion or not es_pais_valido(pais):
            self.escribir_log(f"Alta RECHAZADA a WS {ws_id} ({ip}): ubicacion o pais no validos ({pais!r})")
            return 400, {"error": "ubicacion o pais no validos"}
        if self.bd.obtener_registro(ws_id):
            self.escribir_log(f"Alta RECHAZADA a WS {ws_id} ({ip}): ya estaba registrada")
            self.auditoria.registrar("ALTA_RECHAZADA", ws_id, ip, "La WS ya estaba registrada")
            return 409, {"error": "YA_REGISTRADA"}
        credencial = secrets.token_urlsafe(32)              # 256 bits aleatorios criptograficamente seguros
        if not self.bd.guardar_registro(ws_id, ubicacion, pais, credencial):
            self.escribir_log(f"Alta de WS {ws_id} FALLIDA: no se pudo guardar en la BD")
            return 500, {"error": "no se pudo guardar"}
        self.escribir_log(f"WS {ws_id} dada de ALTA ({ubicacion}, {pais}) desde {ip}. Credencial entregada")
        self.auditoria.registrar("ALTA", ws_id, ip, "WS dada de alta", ubicacion=ubicacion, pais=pais)
        return 201, {"idWS": ws_id, "credencial": credencial}

    def baja(self, ws_id, credencial, ip):
        registro = self.bd.obtener_registro(ws_id)
        if not registro:
            self.escribir_log(f"Baja RECHAZADA a WS {ws_id} ({ip}): no esta registrada")
            return 404, {"error": "NO_REGISTRADA"}
        # compare_digest tarda lo mismo acierte o falle: no da pistas por tiempo (timing attack)
        if not credencial or not secrets.compare_digest(registro[2], credencial):
            self.escribir_log(f"Baja RECHAZADA a WS {ws_id} ({ip}): credencial incorrecta")
            self.auditoria.registrar("BAJA_RECHAZADA", ws_id, ip, "Credencial incorrecta")
            return 401, {"error": "CREDENCIAL_INCORRECTA"}
        self.bd.borrar_registro(ws_id)
        self.escribir_log(f"WS {ws_id} dada de BAJA desde {ip}")
        self.auditoria.registrar("BAJA", ws_id, ip, "WS dada de baja")
        return 200, {"ok": True}

    def consultar(self, ws_id):
        registro = self.bd.obtener_registro(ws_id)
        if not registro:
            return 404, {"error": "NO_REGISTRADA"}
        return 200, {"idWS": ws_id, "ubicacion": registro[0], "pais": registro[1], "registrada": True}

    def listar(self):
        return 200, [{"idWS": f[0], "ubicacion": f[1], "pais": f[2], "fecha_alta": f[3]}
                     for f in self.bd.listar_registros()]


def crear_manejador(registry):
    class Manejador(BaseHTTPRequestHandler):
        def log_message(self, *argumentos):
            pass

        def responder(self, codigo, datos):
            cuerpo = json.dumps(datos).encode()
            self.send_response(codigo)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(cuerpo)))
            self.end_headers()
            self.wfile.write(cuerpo)

        def leer_json(self):
            longitud = int(self.headers.get("Content-Length", 0))
            if longitud > TAMANO_MAXIMO_CUERPO:
                raise ValueError("cuerpo demasiado grande")
            return json.loads(self.rfile.read(longitud) or b"{}")

        def ip(self):
            return self.client_address[0]

        # ---------- mTLS (opcional) ----------
        def cn_del_cliente(self):
            """CommonName del certificado que presento el cliente (None si no presento ninguno)."""
            cert = self.connection.getpeercert()
            if not cert:
                return None
            return dict(campo[0] for campo in cert["subject"]).get("commonName")

        def certificado_autoriza(self, ws_id):
            """Con mTLS, solo el duenno del certificado CN=ws_id puede operar sobre ws_id."""
            if not MTLS:
                return True
            cn = self.cn_del_cliente()
            if cn != ws_id:
                registry.escribir_log(f"Peticion RECHAZADA ({self.ip()}): certificado CN={cn} sobre la WS {ws_id}")
                registry.auditoria.registrar("CERT_NO_COINCIDE", cn or "?", self.ip(),
                                             f"Certificado CN={cn} intenta operar sobre la WS {ws_id}")
                self.responder(403, {"error": "CERT_NO_COINCIDE"})
                return False
            return True

        # ---------- Verbos ----------
        def do_GET(self):
            if self.path == "/api/registry/ws":
                return self.responder(*registry.listar())
            coincidencia = RUTA_WS.match(self.path)
            if not coincidencia:
                return self.responder(404, {"error": "ruta no encontrada"})
            self.responder(*registry.consultar(coincidencia.group(1)))

        def do_PUT(self):
            coincidencia = RUTA_WS.match(self.path)
            if not coincidencia:
                return self.responder(404, {"error": "ruta no encontrada"})
            if not self.certificado_autoriza(coincidencia.group(1)):
                return
            try:
                datos = self.leer_json()
            except (ValueError, json.JSONDecodeError):
                registry.escribir_log(f"Alta RECHAZADA ({self.ip()}): JSON no valido")
                return self.responder(400, {"error": "JSON no valido"})
            self.responder(*registry.alta(coincidencia.group(1), str(datos.get("ubicacion", "")).strip(),
                                          str(datos.get("pais", "")).upper(), self.ip()))

        def do_DELETE(self):
            coincidencia = RUTA_WS.match(self.path)
            if not coincidencia:
                return self.responder(404, {"error": "ruta no encontrada"})
            if not self.certificado_autoriza(coincidencia.group(1)):
                return
            autorizacion = self.headers.get("Authorization", "")
            credencial = autorizacion.removeprefix("Bearer ").strip()
            self.responder(*registry.baja(coincidencia.group(1), credencial, self.ip()))

    return Manejador


def crear_contexto_tls(cert, clave):
    contexto = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    contexto.minimum_version = ssl.TLSVersion.TLSv1_2
    contexto.load_cert_chain(cert, clave)                 # certificado del servidor + su clave privada
    if MTLS:
        contexto.verify_mode = ssl.CERT_REQUIRED          # el cliente DEBE presentar certificado...
        contexto.load_verify_locations(os.environ.get("REGISTRY_CA", "certs/ca.crt"))  # ...firmado por nuestra CA
    return contexto


def main():
    if len(sys.argv) < 5:
        print("Uso: python WM_Registry.py <puerto_https> <fichero_bd> <cert.pem> <key.pem>")
        sys.exit(1)
    puerto, ruta_bd, cert, clave = int(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4]

    registry = Registry(ruta_bd)
    try:
        contexto = crear_contexto_tls(cert, clave)
    except (OSError, ssl.SSLError) as error:
        print(f"[REGISTRY] No se pudo cargar el certificado/clave ({error})", flush=True)
        sys.exit(1)

    servidor = ThreadingHTTPServer(("0.0.0.0", puerto), crear_manejador(registry))
    servidor.socket = contexto.wrap_socket(servidor.socket, server_side=True)   # HTTP -> HTTPS
    print(f"[REGISTRY] Escuchando HTTPS en el puerto {puerto} (mTLS {'SI' if MTLS else 'NO'})", flush=True)
    try:
        servidor.serve_forever()
    except KeyboardInterrupt:
        print("[REGISTRY] Detenido")


if __name__ == "__main__":
    main()
