#Registro estructurado de eventos de seguridad
#Cada evento tiene su fecha y hora, el modulo, la accion, quien lo acciona, desde donde (IP), descripcion y parametros.
#Es en un fichero json y se da guarda todo en la BD

import json
import threading
import time

class Auditoria:
    def __init__(self, ruta_fichero, modulo, base_datos=None):
        self.ruta = ruta_fichero
        self.modulo = modulo
        self.base_datos = base_datos
        self.lock = threading.Lock()

    def registrar(self, accion, quien, ip="", descripcion="", **parametros):
        evento = {"fecha": time.strftime("%Y-%m-%d %H:%M:%S"),
                  "modulo": self.modulo,
                  "accion": accion, #AUTH_OK, AUTH_FALLIDA...
                  "quien": (str)quien, #el idWS, o el del operacion etc
                  "ip": ip,
                  "descripcion": descripcion,
                  "parametros": parametros}
        linea  = json.dumps(evento, ensure_ascii=False)
        with self.lock:
            try:
                with open(self.ruta, "a", encoding="utf-8") as fichero:
                    fichero.write(linea + "\n")
            except OSError as error:
                print(f"[AUDITORIA] Error al escribir en {self.ruta}: {error}", flush=True)
        if self.base_datos is not None:
            self.base_datos.guardar_auditoria(evento, json.dumps(parametros, ensure_ascii=False))
        print(f"[AUDIT] {linea}", flush=True)