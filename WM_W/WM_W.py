"""WM_W - Weather Control Office.

Uso: python WM_W.py <url_api_central> [fichero_ciudades]
     Variables: OPENWEATHER_API_KEY (obligatoria), API_KEY (la de API_Central)

Cada 4 s: para cada WS de ciudades.json consulta OpenWeather y hace PUT /api/clima/<idWS>.
El fichero se relee en cada ciclo -> se puede cambiar la ciudad sin reiniciar nada (y tambien por menu)."""
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

PERIODO_S = 4
TIMEOUT_S = 5
URL_OPENWEATHER = "https://api.openweathermap.org/data/2.5/weather"


class OficinaMeteorologica:
    def __init__(self, url_api, fichero, api_key_openweather):
        self.url_api = url_api.rstrip("/")
        self.fichero = fichero
        self.api_key_openweather = api_key_openweather
        self.lock = threading.Lock()
        self.ultimas_ciudades = {}
        self.ultimo_estado = {}          # idWS -> (ciudad, alerta) (para escribir solo los cambios)
        self.ultimo_error = {}           # idWS -> texto del ultimo error mostrado (para no repetirlo cada 4 s)

    def log(self, texto):
        print(f"[WM_W {time.strftime('%H:%M:%S')}] {texto}", flush=True)

    def avisar_error(self, ws_id, texto, tipo="clima"):
        """Muestra un error solo la primera vez (o si cambia): si no, saldria cada 4 s y taparia el menu.
        'tipo' separa errores que pueden darse a la vez en la misma WS (OpenWeather y API_Central).
        Se olvida el ultimo clima mostrado para que, al recuperarse, se vuelva a escribir la linea del clima."""
        if self.ultimo_error.get((ws_id, tipo)) != texto:
            self.ultimo_error[(ws_id, tipo)] = texto
            self.log(f"WS {ws_id}: {texto}")
        self.ultimo_estado.pop(ws_id, None)

    def limpiar_errores(self, ws_id):
        for tipo in ("clima", "central"):
            self.ultimo_error.pop((ws_id, tipo), None)

    # ------------------ Ciudades ------------------
    def leer_ciudades(self):
        with self.lock:
            try:
                with open(self.fichero, encoding="utf-8") as fichero:
                    self.ultimas_ciudades = {str(k): str(v) for k, v in json.load(fichero).items()}
            except (OSError, ValueError) as error:
                self.log(f"No se pudo leer {self.fichero} ({error}): uso la ultima version valida")
            return dict(self.ultimas_ciudades)

    def cambiar_ciudad(self, ws_id, ciudad):
        with self.lock:
            ciudades = dict(self.ultimas_ciudades)
            if ciudad:
                ciudades[ws_id] = ciudad
            else:
                ciudades.pop(ws_id, None)
            with open(self.fichero, "w", encoding="utf-8") as fichero:
                json.dump(ciudades, fichero, indent=2, ensure_ascii=False)
            self.ultimas_ciudades = ciudades
        self.log(f"WS {ws_id} -> {ciudad or '(sin ciudad)'}")

    # ------------------ OpenWeather ------------------
    def consultar_clima(self, ciudad):
        parametros = urllib.parse.urlencode({"q": ciudad, "appid": self.api_key_openweather,
                                             "units": "metric", "lang": "es"})   # metric -> grados C
        with urllib.request.urlopen(f"{URL_OPENWEATHER}?{parametros}", timeout=TIMEOUT_S) as respuesta:
            datos = json.load(respuesta)
        # "descripcion" solo se usa para mostrarla en el Front / logs; la decision depende SOLO de la temperatura
        return {"ciudad": datos["name"], "temperatura": datos["main"]["temp"],
                "descripcion": datos["weather"][0]["description"]}

    def es_clima_adverso(self, clima):
        """Devuelve (alerta: bool, motivo: str). Criterio del enunciado: SOLO la temperatura.
        Por debajo de 0 C hay riesgo de helada -> no se riega (se bloquea la WS)."""
        if clima["temperatura"] < 0:
            return True, f"Temperatura bajo cero ({clima['temperatura']} C)"
        return False, ""

    # ------------------ API_Central ------------------
    def notificar_central(self, ws_id, alerta, clima, motivo):
        cuerpo = json.dumps({"alerta": alerta, "motivo": motivo, "ciudad": clima["ciudad"],
                             "temperatura": clima["temperatura"], "descripcion": clima["descripcion"]}).encode()
        peticion = urllib.request.Request(f"{self.url_api}/api/clima/{urllib.parse.quote(ws_id)}",
                                          data=cuerpo, method="PUT",
                                          headers={"Content-Type": "application/json",
                                                   "X-API-Key": os.environ.get("API_KEY", "")})
        with urllib.request.urlopen(peticion, timeout=TIMEOUT_S) as respuesta:
            respuesta.read()

    # ------------------ Bucle principal ------------------
    def ciclo(self):
        while True:
            cache = {}                                   # una llamada por CIUDAD y ciclo (limite 60/min)
            for ws_id, ciudad in self.leer_ciudades().items():
                # 1) OpenWeather. Si falla se avisa a Central, que mantiene el ultimo estado del clima
                try:
                    if ciudad not in cache:
                        cache[ciudad] = self.consultar_clima(ciudad)
                    clima = cache[ciudad]
                except urllib.error.HTTPError as error:              # 401 API key mala, 404 ciudad...
                    self.problema_con_openweather(ws_id, ciudad, f"HTTP {error.code}")
                    continue
                except (urllib.error.URLError, OSError) as error:   # sin red / OpenWeather caido
                    self.problema_con_openweather(ws_id, ciudad, f"sin conexion ({error})")
                    continue
                except (KeyError, ValueError) as error:             # JSON inesperado
                    self.problema_con_openweather(ws_id, ciudad, f"respuesta inesperada ({error!r})")
                    continue

                # 2) API_Central
                alerta, motivo = self.es_clima_adverso(clima)
                try:
                    self.notificar_central(ws_id, alerta, clima, motivo)
                except urllib.error.HTTPError as error:
                    if error.code == 404:
                        self.avisar_error(ws_id, "API_Central responde HTTP 404: la WS no existe en la Central "
                                                 "(aun no se ha dado de alta)", "central")
                    elif error.code == 401:
                        self.avisar_error(ws_id, "API_Central responde HTTP 401: API_KEY incorrecta en el .env", "central")
                    else:
                        self.avisar_error(ws_id, f"API_Central responde HTTP {error.code}", "central")
                    continue
                except (urllib.error.URLError, OSError) as error:
                    self.avisar_error(ws_id, f"imposible conectar con API_Central ({error})", "central")
                    continue
                self.limpiar_errores(ws_id)
                if self.ultimo_estado.get(ws_id) != (ciudad, alerta):      # nueva ciudad o cambio de alerta
                    self.ultimo_estado[ws_id] = (ciudad, alerta)
                    self.log(f"WS {ws_id} ({clima['ciudad']}, {clima['temperatura']} C, "
                             f"{clima['descripcion']}): {'ALERTA ' + motivo if alerta else 'clima favorable'}")
            time.sleep(PERIODO_S)

    def problema_con_openweather(self, ws_id, ciudad, detalle):
        """No se ha podido consultar el clima: se muestra aqui y se avisa a Central (panel y Front).
        El detalle nunca lleva la URL: contiene la API key (appid=...) y no debe acabar en logs ni en el Front."""
        texto = f"Imposible acceder al clima de {ciudad}. Conexion con OpenWeather no disponible: {detalle}"
        self.avisar_error(ws_id, texto)       # en pantalla una vez; a Central se le sigue avisando cada ciclo
        try:
            self.enviar_a_central(ws_id, {"error": texto})
        except OSError as error:
            self.avisar_error(ws_id, f"tampoco se puede avisar a API_Central ({error})", "central")

    def enviar_a_central(self, ws_id, cuerpo):
        """PUT /api/clima/<idWS> con el cuerpo dado (aqui: el aviso de error)."""
        peticion = urllib.request.Request(f"{self.url_api}/api/clima/{urllib.parse.quote(ws_id)}",
                                          data=json.dumps(cuerpo).encode(), method="PUT",
                                          headers={"Content-Type": "application/json",
                                                   "X-API-Key": os.environ.get("API_KEY", "")})
        with urllib.request.urlopen(peticion, timeout=TIMEOUT_S) as respuesta:
            respuesta.read()

    def mostrar_menu(self):
        print("\n========== MENU WM_W (escribe el numero y pulsa Enter) ==========\n"
              "  1) Ver la ciudad de cada WS\n"
              "  2) Cambiar (o asignar) la ciudad de una WS\n"
              "  3) Quitar una WS (deja de consultarse su clima)\n"
              "  Enter) Volver a mostrar este menu\n"
              "==================================================================\n"
              "Opcion: ", end="", flush=True)

    def menu(self):
        self.mostrar_menu()
        while True:
            try:
                opcion = input().strip()
                if opcion == "1":
                    ciudades = self.leer_ciudades()
                    print("Ciudades vigiladas:" if ciudades else "No hay ninguna WS con ciudad asignada")
                    for ws_id, ciudad in sorted(ciudades.items()):
                        print(f"   WS {ws_id} -> {ciudad}")
                elif opcion == "2":
                    ws_id = input("ID de la WS (p.ej. 1): ").strip()
                    ciudad = input("Ciudad,codigo de pais (p.ej. Moscow,RU / Oslo,NO / Alicante,ES): ").strip()
                    if ws_id and ciudad:
                        self.cambiar_ciudad(ws_id, ciudad)
                        print("Se aplica en el siguiente ciclo (como mucho 4 s)")
                    else:
                        print("Cancelado: hay que escribir el ID y la ciudad")
                elif opcion == "3":
                    ws_id = input("ID de la WS a quitar: ").strip()
                    if ws_id:
                        self.cambiar_ciudad(ws_id, "")
                elif opcion:
                    print(f"Opcion '{opcion}' no valida")
                self.mostrar_menu()
            except EOFError:
                threading.Event().wait()              # sin consola: se sigue usando el fichero
            except OSError as error:
                self.log(f"No se pudo guardar el fichero: {error}")


def main():
    if len(sys.argv) < 2:
        print("Uso: python WM_W.py <url_api_central> [fichero_ciudades]")
        sys.exit(1)
    api_key = os.environ.get("OPENWEATHER_API_KEY")
    if not api_key:
        print("Define la variable OPENWEATHER_API_KEY")
        sys.exit(1)
    fichero = sys.argv[2] if len(sys.argv) > 2 else os.path.join(os.path.dirname(__file__), "ciudades.json")
    oficina = OficinaMeteorologica(sys.argv[1], fichero, api_key)
    threading.Thread(target=oficina.ciclo, daemon=True).start()
    try:
        oficina.menu()
    except KeyboardInterrupt:
        print("\nWM_W cerrado")


if __name__ == "__main__":
    main()
