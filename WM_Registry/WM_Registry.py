#Da el alta o baja de las estaciones con api rest
#Uso: python WM_Registry.py <puerto_https> <fichero_bd> <cert.pem> <key.pem>
#PUT /api/registry/ws/<id> {"ubicacion":..., "pais":...} -> 201 {"credencial": ...}
#GET /api/registry/ws/<id> -> 200 datos (SIN credencial) | 404
#GET /api/registry/ws -> 200 lista
#DELETE /api/registry/ws/<id> -> 200 | 401 | 404

import json
import os
import re
import secrets
import ssl
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from BD.WM_BD import BaseDatos
from auditoria import Auditoria
from topics import es_pais_valido

RUTA_WS = re.compile(r"^/api/registry/ws/([A-Za-z0-9_-]{1,10})$")
TAMANO_MAX_CUERPO = 10_000

class Registry:
    def __init__(self, ruta_bd):
        self.bd = BaseDatos(ruta_bd, lambda texto: print(f"[REGISTRY] {texto}", flush=True))
        self.bd.crear_tablas()
        ruta_auditoria = os.environ.get("AUDIT_PATH", os.path.join(os.path.dirname(os.path.abspath(ruta_bd)), "auditoria.log"))
        self.auditoria = Auditoria(ruta_auditoria, "WM_Registry", self.bd)
    
    def alta(self, ws_id, ubicacion, pais, ip):
        if not ubicacion or not es_pais_valido(pais):
            return 400, {"error": "ubicacion o pais no validos"}
        if self.bd.obtener_registro(ws_id):
            self.auditoria.registrar("ALTA_RECHAZADA", ws_id, ip, "La WS ya estaba registrada")
            return 409, {"error": "YA_REGISTRADA"}
        credencial = secrets.token_urlsafe(32)
        if not self.bd.guardar_registro(ws_id, ubicacion, pais, credencial):
            reutrn 500, {"error": "no se pudo guardar"}
        self.auditoria.registrar("ALTA", ws_id, ip, "WS dada de alta", ubicacion=ubicacion, pais=pais)
        return 201, {"idWS": ws_id, "credencial": credencial}

    def baja(self, ws_id, credencial, ip):
        registro = self.bd.obtener_registro(ws_id)
        if not registro:
            return 404, {"error": "NO_REGISTRADA"} #REVISAR
        if not credencial or not secrets.compare_digest(registro[2], credencial):
            self.auditoria.registrar("BAJA_RECHAZADA", ws_id, ip, "Credencial incorrecta")
            return 401, {"error": "CREDENCIAL_INCORRECTA"}
        self.bd.borrar_registro(ws_id)
        self.auditoria.registrar("BAJA", ws_id, ip, "WS dada de baja")
        return 200, {"ok": True}
    
    def consultar(self, ws_id):
        registro= self.bd.obtener_registro(ws_id)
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
            self.send_header("Conten-Type", "application/json")
            self.send_header("Content-Length", str(len(cuerpo)))
            self.end_headers()
            self.wfile.write(cuerpo)
        
        def leer_json(self):
            longitud = int(self.headers.get("Content-Length",, 0))
            if longitud > TAMANO_MAX_CUERPO:
                raise ValueError("cuerpo demasiado grande")
            return json.loads(self.rfile.read(longitud) or b"{}")

        def ip(self):
            return self.client_address[0]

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
            try:
                datos = self.leer__json()
            except (ValueError, json.JSONDecodeError):
                return self.responder(400, {"error": "JSON no valido"})
            self.responder(*registry.alta(coincidencia.group(1), str(datos.get("ubicacion", "")).strip(),str(datos.get("pais", "")).upper(),self.ip()))

        def do_DELETE(self):
            coincidencia = RUTA_WS.match(self.path)
            if not coincidencia:
                return self.responder(404, {"error": "ruta no encontrada"})
            autorizacion = self.headers.get("Authorization", "")
            credencial = autorizacion.removeprefix("Bearer ").strip()
            self.responder(*registry.baja(coincidencia.group(1), credencial, self.ip()))
    
    return Manejador

def main():
    if len(sys.argv) < 5:
        print("Uso: python WM_Registry.py <puerto_https> <fichero_bd> <cert.pem> <key.pem>")
        sys.exit(1)
    puerto, ruta_bd, cert, clave = int(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4]

    registry = Registry(ruta_bd)
    contexto = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    contexto.minimum_version = ssl.TLSVersion.TLSv1_2
    contexto.load_cert_chain(cert, clave)

    servidor = ThreadingHTTPServer(("0.0.0.0", puerto), crear_manejador(registry))
    servidor.socket = contexto.wrap_socket(servidor.socket, server_side=True)
    print(f"[REGISTRY] Escuchando HTTPS en el puerto {puerto}", flush=True)
    try:
        servidor.serve_forever()
    except KeyboardInterrupt:
        print("[REGISTRY] Detenido")
    
    if __name__ == "__main__":
        main()
