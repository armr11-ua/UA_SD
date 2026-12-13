"""API_Central - API REST de WM_Central. La consumen el Front (GET) y WM_W (PUT clima).

  GET    /api/ws                 estado de todas las WS (registro, conexion, token, clima)
  GET    /api/ws/<id>
  GET    /api/operarios          operarios conocidos y el riego que tienen en curso
  GET    /api/riegos             riegos en curso      GET /api/riegos/historico
  GET    /api/clima              clima y alertas por WS
  GET    /api/auditoria          ultimos eventos de auditoria
  GET    /api/logs               mensajes de la Central (errores incluidos)
  PUT    /api/clima/<id>         WM_W notifica alerta / cancelacion (requiere X-API-Key)
  DELETE /api/ws/<id>/clave      restaurar claves de una WS (requiere X-API-Key)
"""
import json
import re

from topics import DESCONECTADA, REGANDO

RUTA_WS = re.compile(r"^/api/ws/([A-Za-z0-9_-]{1,10})$")
RUTA_CLAVE = re.compile(r"^/api/ws/([A-Za-z0-9_-]{1,10})/clave$")
RUTA_CLIMA = re.compile(r"^/api/clima/([A-Za-z0-9_-]{1,10})$")


def _estado_token(estacion):
    if estacion.clave_revocada:
        return "REVOCADO"
    if estacion.clave:
        return "ACTIVO"
    return "SIN TOKEN"


def _ws_a_dict(estacion, registradas):
    # OJO: nunca se devuelve la clave, solo si existe
    return {"id": estacion.id, "ubicacion": estacion.ubicacion, "pais": estacion.pais or "-",
            "estado": estacion.estado_real(), "caudal": round(estacion.caudal, 1),
            "volumen": round(estacion.volumen, 2), "operario": estacion.operario_si_esta_regando(),
            "registrada": estacion.id in registradas, "conectada": estacion.conectada,
            "token": _estado_token(estacion), "ip": estacion.ip,
            "alerta_clima": estacion.alerta_clima, "clima": estacion.clima}


def listar_ws(central):
    registros = central.base_datos.listar_registros()
    registradas = {fila[0] for fila in registros}
    with central.lock:
        lista = [_ws_a_dict(e, registradas) for e in sorted(central.estaciones.values(), key=lambda e: e.id)]
    vistas = {ws["id"] for ws in lista}
    for ws_id, ubicacion, pais, _fecha in registros:      # dadas de alta pero nunca conectadas
        if ws_id not in vistas:
            lista.append({"id": ws_id, "ubicacion": ubicacion, "pais": pais, "estado": DESCONECTADA,
                          "caudal": 0, "volumen": 0, "operario": "", "registrada": True,
                          "conectada": False, "token": "SIN TOKEN", "ip": "",
                          "alerta_clima": False, "clima": {}})
    return lista


def riegos_en_curso(central):
    with central.lock:
        return [{"idWS": e.id, "operario": e.operario, "caudal": round(e.caudal, 1),
                 "volumen": round(e.volumen, 2)}
                for e in central.estaciones.values() if e.estado_real() == REGANDO]


def operarios(central):
    en_curso = {r["operario"]: r["idWS"] for r in riegos_en_curso(central)}
    return [{"id": op, "regando_en": en_curso.get(op)} for op in central.base_datos.listar_operarios()]


def historico(central):
    columnas = ("id", "operario", "ws", "estado", "motivo", "volumen", "duracion", "fecha")
    return [dict(zip(columnas, fila)) for fila in central.base_datos.listar_riegos()]


def auditoria(central):
    columnas = ("fecha", "modulo", "accion", "quien", "ip", "descripcion", "parametros")
    return [dict(zip(columnas, fila)) for fila in central.base_datos.listar_auditoria()]


def clima(central):
    with central.lock:
        return [{"idWS": e.id, "alerta": e.alerta_clima, **e.clima} for e in central.estaciones.values()]


def atender_get(central, ruta):
    """(codigo, datos) o None si la ruta no es de la API."""
    rutas_fijas = {"/api/ws": listar_ws, "/api/operarios": operarios, "/api/riegos": riegos_en_curso,
                   "/api/riegos/historico": historico, "/api/clima": clima, "/api/auditoria": auditoria,
                   "/api/logs": lambda c: list(c.logs)}
    if ruta in rutas_fijas:
        with central.lock if ruta == "/api/logs" else _nada():
            return 200, rutas_fijas[ruta](central)
    coincidencia = RUTA_WS.match(ruta)
    if coincidencia:
        ws = next((w for w in listar_ws(central) if w["id"] == coincidencia.group(1)), None)
        return (200, ws) if ws else (404, {"error": "La WS no existe"})
    return None


def atender_put(central, ruta, cuerpo, ip):
    coincidencia = RUTA_CLIMA.match(ruta)
    if not coincidencia:
        return None
    if cuerpo.get("error"):                       # WM_W no puede acceder a OpenWeather
        if not central.registrar_error_clima(coincidencia.group(1), str(cuerpo["error"]), ip):
            return 404, {"error": "La WS no existe"}
        return 200, {"ok": True}
    datos_clima ={"ciudad": cuerpo.get("ciudad"), "temperatura": cuerpo.get("temperatura"),
                   "descripcion": cuerpo.get("descripcion"), "motivo": cuerpo.get("motivo", "")}
    if not central.actualizar_clima(coincidencia.group(1), bool(cuerpo.get("alerta")), datos_clima, ip):
        return 404, {"error": "La WS no existe"}
    return 200, {"ok": True}


def atender_delete(central, ruta, ip):
    coincidencia = RUTA_CLAVE.match(ruta)
    if not coincidencia:
        return None
    if central.revocar_clave(coincidencia.group(1), "API", ip):
        return 200, {"ok": True}
    return 404, {"error": "La WS no existe o no tiene clave"}


class _nada:
    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False