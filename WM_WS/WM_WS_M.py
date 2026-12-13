"""WM_WS_M - Monitor de la Watering Station.

Uso: python WM_WS_M.py <puerto_engine> <central_ip> <central_port> <ws_id> [ubicacion]
     (el pais de la WS se indica con la variable de entorno PAIS; por defecto el primero de topics.PAISES)

- Habla SOLO por sockets (protocolos.py); no usa Kafka, como marca la especificacion.
- Se autentica/registra en WM_Central por sockets (se autentica con AUTH#id#pais#prueba (credencial de WM_Registry)).
- Ofrece un servidor de sockets al Engine (WM_WS_E) y le pregunta cada segundo por su salud.
  En esa misma pregunta le indica si WM_Central esta alcanzable (HEALTH#CENTRAL_OK/KO).
- Si el Engine no esta conectado, no responde o responde KO, avisa a CENTRAL (LEAK).
  Al recuperarse, avisa (RECOVERED).
"""
import os
import queue
import socket
import sys
import threading
import time

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from protocol import (
    CENTRAL_KO, CENTRAL_OK, HB, HEALTH, ID, LEAK, OK, RECOVERED, REGISTER, REGISTER_OK, SEP,
    accept_handshake, end_session, handshake, mensaje, receive_message, request, send_message,
    AUTH, AUTH_OK, BAJA, CLAVE, CLAVE_REVOCADA, KO
)
import json
from cifrado import clave_desde_credencial, crear_prueba, descifrar_texto
import cliente_registry
from topics import PAIS_POR_DEFECTO, PAISES, es_pais_valido    # solo la lista de paises: el Monitor no usa Kafka

# ------------------------- Tiempos (segundos) -------------------------
TIMEOUT_CONEXION_CENTRAL_S = 5          # al conectar y al hablar con Central
ESPERA_TRAS_REGISTRO_RECHAZADO_S = 5    # antes de reintentar un registro rechazado
ESPERA_TRAS_PERDER_CENTRAL_S = 3        # antes de reintentar la conexion con Central
ESPERA_TRAS_ERROR_ACCEPT_S = 1          # antes de volver a aceptar tras un error en accept()
PERIODO_LATIDO_S = 2                    # sin nada que contar a Central, se manda un latido
TIMEOUT_HANDSHAKE_ENGINE_S = 5          # al aceptar la conexion del Engine
TIMEOUT_RESPUESTA_ENGINE_S = 2          # espera de la respuesta de salud del Engine
PERIODO_COMPROBACION_SALUD_S = 1        # cada cuanto se pregunta por la salud del Engine


class Monitor:
    def __init__(self, puerto_engine, central_ip, central_puerto, ws_id, ubicacion, pais):
        self.puerto_engine = puerto_engine
        self.central_ip = central_ip
        self.central_puerto = central_puerto
        self.ws_id = ws_id
        self.ubicacion = ubicacion
        self.pais = pais

        # Averiada hasta que el Engine conecte y responda OK
        self.hay_averia = True

        # Mensajes (LEAK / RECOVERED) pendientes de enviar a Central
        self.mensajes_para_central = queue.Queue()

        self.registrado_en_central = threading.Event()   # se activa la primera vez que Central nos acepta
        self.central_alcanzable = threading.Event()      # hay sesion activa con Central ahora mismo

        self.directorio_estado = os.environ.get("WS_STATE_DIR", ".")
        self.credencial = self.cargar_credencial() #la da WM_Registry
        self.clave = None #clave de sesion q da central
        self.version_clave = 0 #+1 cada vez q Central asigna una clave
        self.permiso_para_autenticar = threading.Event() #- si central revoca, + la op 3 
        self.permiso_para_autenticar.set()
        self.ip_declarada = os.environ.get("HOST_IP", "")
        self.denegacion_sin_alta_vista = False #para mostrar la denegacion de central sin alta solo una vez



    def escribir_log(self, texto):
        print(f"[WS_M {self.ws_id}] {texto}", flush=True)

    # ------------------ Credencial (Release 2) ------------------
    def ruta_credencial(self):
        return os.path.join(self.directorio_estado, f"ws_{self.ws_id}_credencial.json")

    def cargar_credencial(self):
        try:
            with open(self.ruta_credencial(), encoding="utf-8") as fichero:
                return json.load(fichero).get("credencial")
        except (OSError, ValueError):
            return None

    def guardar_credencial(self, credencial):
        os.makedirs(self.directorio_estado, exist_ok=True)
        with open(self.ruta_credencial(), "w", encoding="utf-8") as fichero:
            json.dump({"idWS": self.ws_id, "credencial": credencial}, fichero)
        self.credencial = credencial

    def alta_en_registry(self):
        try:
            codigo, datos = cliente_registry.dar_de_alta(self.ws_id, self.ubicacion, self.pais)
        except OSError as error:            # ssl.SSLError (certificado no valido) tambien es OSError
            return self.escribir_log(f"Imposible conectar con WM_Registry ({error})")
        if codigo == 201:
            self.guardar_credencial(datos["credencial"])
            self.escribir_log("Alta en WM_Registry correcta. Credencial guardada (no se muestra)")
        else:
            self.escribir_log(f"Alta rechazada por WM_Registry: {codigo} {datos}")

    def baja_en_registry(self):
        if not self.credencial:
            return self.escribir_log("No hay credencial: la WS no esta dada de alta")
        try:
            codigo, datos = cliente_registry.dar_de_baja(self.ws_id, self.credencial)
        except OSError as error:
            return self.escribir_log(f"Imposible conectar con WM_Registry ({error})")
        if codigo == 200:
            try:
                os.remove(self.ruta_credencial())
            except OSError:
                pass
            self.credencial = None
            self.escribir_log("Baja en WM_Registry correcta")
        else:
            self.escribir_log(f"Baja rechazada: {codigo} {datos}")

    def reautenticar(self):
        self.escribir_log("Re-autenticando en CENTRAL para obtener claves nuevas...")
        self.permiso_para_autenticar.set()

    def menu(self):
        acciones = {"1": self.alta_en_registry, "2": self.baja_en_registry, "3": self.reautenticar}
        print("\n1) Alta en Registry   2) Baja en Registry   3) Re-autenticar en CENTRAL", flush=True)
        while True:
            try:
                opcion = input().strip()
            except EOFError:                       # docker sin tty
                if os.environ.get("AUTO_ALTA_REGISTRY") == "1" and not self.credencial:
                    self.alta_en_registry()
                threading.Event().wait()           # sigue como servicio
            accion = acciones.get(opcion)
            if accion:
                accion()


    # ------------------ Conexion con CENTRAL ------------------
    def mantener_conexion_con_central(self):
        """Hilo: conecta con Central, se registra y le envia mensajes/latidos. Si la conexion
        se pierde, reintenta indefinidamente."""
        while True:
            self.permiso_para_autenticar.wait()     # R2: tras una revocacion se espera a la opcion 3
            sock = None
            try:
                sock = socket.create_connection((self.central_ip, self.central_puerto),
                                                timeout=TIMEOUT_CONEXION_CENTRAL_S)
                sock.settimeout(TIMEOUT_CONEXION_CENTRAL_S)
                handshake(sock)

                if not self.registrarse_en_central(sock):
                    end_session(sock)
                    time.sleep(ESPERA_TRAS_REGISTRO_RECHAZADO_S)
                    continue

                self.enviar_mensajes_a_central(sock)

            except OSError as error:
                self.central_alcanzable.clear()
                self.escribir_log(f"Imposible conectar con WM_Central ({error}). Reconectando...")
            except Exception as error:
                # Fallo inesperado (por ejemplo un mensaje mal formado): no debe matar el hilo
                self.central_alcanzable.clear()
                self.escribir_log(f"Error inesperado con WM_Central ({error!r}). Reconectando...")
            finally:
                if sock:
                    try:
                        sock.close()
                    except OSError:
                        pass
            time.sleep(ESPERA_TRAS_PERDER_CENTRAL_S)

    def registrarse_en_central(self, sock):
       # """Envia REGISTER. Devuelve True si Central acepta (y deja sincronizado el estado)."""
        #respuesta = request(sock, mensaje(REGISTER, self.ws_id, self.ubicacion, self.pais))

        #if not respuesta.startswith(REGISTER_OK):
         #   self.central_alcanzable.clear()
          #  self.escribir_log(f"Autenticacion rechazada por CENTRAL: {respuesta}. Reintentando en 5 s...")
           # return False

        if not self.credencial:
            # Sin alta en WM_Registry: se intenta UNA vez para que sea CENTRAL quien deniegue (y lo audite)
            if not self.denegacion_sin_alta_vista:
                self.denegacion_sin_alta_vista = True
                respuesta = request(sock, mensaje(AUTH, self.ws_id, self.pais, "-", self.ip_declarada))
                self.escribir_log(f"Autenticacion rechazada por CENTRAL: {respuesta}")
            self.escribir_log("Sin credencial: date de alta en WM_Registry (opcion 1)")
            return False
        prueba = crear_prueba(self.credencial, self.ws_id)
        respuesta = request(sock, mensaje(AUTH, self.ws_id, self.pais, prueba, self.ip_declarada))
        if not respuesta.startswith(AUTH_OK + SEP):
            self.central_alcanzable.clear()
            self.escribir_log(f"Autenticacion rechazada por CENTRAL: {respuesta}. Reintentando en 5 s...")
            return False
        clave_cifrada = respuesta.split(SEP, 1)[1]
        self.clave = descifrar_texto(clave_desde_credencial(self.credencial), clave_cifrada)
        self.version_clave += 1
        
        self.escribir_log(f"Autenticado y registrado en CENTRAL ({self.central_ip}:{self.central_puerto})")

        # Lo pendiente de antes de la caida ya no vale: se re-sincroniza el estado actual
        with self.mensajes_para_central.mutex:
            self.mensajes_para_central.queue.clear()
        if self.hay_averia:
            request(sock, mensaje(LEAK, self.ws_id))

        self.central_alcanzable.set()
        self.registrado_en_central.set()
        return True

    def enviar_mensajes_a_central(self, sock):
        """Bucle de la sesion con Central: envia lo pendiente o, si no hay nada, un latido."""
        while True:
            try:
                texto = self.mensajes_para_central.get(timeout=PERIODO_LATIDO_S)
            except queue.Empty:
                texto = mensaje(HB, self.ws_id)
            respuesta = request(sock, texto)
            if respuesta in (mensaje(KO, CLAVE_REVOCADA), mensaje(KO, BAJA)):
                self.clave = None
                self.central_alcanzable.clear()
                self.permiso_para_autenticar.clear()
                self.escribir_log(f"CENTRAL responde {respuesta}: WS FUERA DE SERVICIO. "
                                  f"Usa la opcion 3 para re-autenticar")
                return


    # ------------------ Salud del Engine ------------------
    def cambiar_averia(self, hay_averia, motivo):
        """Actualiza el estado de averia y, solo si cambia, avisa a Central."""
        if hay_averia == self.hay_averia:
            return
        self.hay_averia = hay_averia

        if hay_averia:
            self.escribir_log(f"AVERIA detectada: {motivo}. Notificando a CENTRAL")
            self.mensajes_para_central.put(mensaje(LEAK, self.ws_id))
        else:
            self.escribir_log("Engine recuperado. Notificando a CENTRAL")
            self.mensajes_para_central.put(mensaje(RECOVERED, self.ws_id))

    def estado_de_central_para_el_engine(self):
        if self.central_alcanzable.is_set():
            return CENTRAL_OK
        return CENTRAL_KO

    def preguntar_salud_al_engine(self, conexion):
        """Envia HEALTH y devuelve la respuesta del Engine (OK / KO). Lanza OSError si no responde."""
        conexion.settimeout(TIMEOUT_RESPUESTA_ENGINE_S)
        send_message(conexion, mensaje(HEALTH, self.estado_de_central_para_el_engine()))
        return receive_message(conexion)

    def atender_engine(self, conexion):
        """Atiende a un Engine conectado hasta que se desconecte o deje de responder."""
        try:
            conexion.settimeout(TIMEOUT_HANDSHAKE_ENGINE_S)
            accept_handshake(conexion)
            send_message(conexion, mensaje(ID, self.ws_id, self.pais, self.clave))
            self.escribir_log("Engine conectado")

            version_enviada = self.version_clave

            while True:
                try:
                    if self.clave and version_enviada != self.version_clave:
                        conexion.settimeout(TIMEOUT_RESPUESTA_ENGINE_S)
                        send_message(conexion, mensaje(CLAVE, self.clave))
                        receive_message(conexion)                  # el Engine contesta OK
                        version_enviada = self.version_clave
                        self.escribir_log("Clave nueva enviada al Engine")
                    respuesta = self.preguntar_salud_al_engine(conexion)
                except OSError:
                    self.cambiar_averia(True, "ENGINE no responde")
                    break

                if respuesta == OK:
                    self.cambiar_averia(False, "")
                else:
                    self.cambiar_averia(True, "ENGINE reporta KO")
                time.sleep(PERIODO_COMPROBACION_SALUD_S)

        except OSError as error:
            self.escribir_log(f"Error con el Engine: {error}")
        except Exception as error:
            self.escribir_log(f"Error inesperado con el Engine: {error!r}")
        finally:
            self.cambiar_averia(True, "ENGINE desconectado")
            end_session(conexion)
            try:
                conexion.close()
            except OSError:
                pass

    # ------------------ Arranque ------------------
    def crear_servidor_para_el_engine(self):
        servidor = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        servidor.bind(("0.0.0.0", self.puerto_engine))
        servidor.listen(1)
        return servidor

    def run(self):
        try:
            servidor = self.crear_servidor_para_el_engine()
        except OSError as error:
            self.escribir_log(f"No se pudo abrir el puerto {self.puerto_engine} para el Engine: {error}")
            sys.exit(1)
        threading.Thread(target=self.mantener_conexion_con_central, daemon=True).start()
        threading.Thread(target=self.menu, daemon=True).start()   # alta/baja/re-autenticar

        self.registrado_en_central.wait()       # no se acepta al Engine hasta estar autenticados

        self.escribir_log(f"Esperando al Engine en el puerto {self.puerto_engine}...")
        while True:
            try:
                conexion, direccion = servidor.accept()
            except OSError as error:
                self.escribir_log(f"Error al aceptar la conexion del Engine ({error})")
                time.sleep(ESPERA_TRAS_ERROR_ACCEPT_S)
                continue

            self.atender_engine(conexion)
            self.escribir_log("Engine desconectado, esperando nueva conexion...")


def leer_puerto(texto, nombre):
    """Convierte un argumento en numero de puerto (1-65535) o termina con un mensaje claro."""
    try:
        puerto = int(texto)
    except ValueError:
        puerto = 0
    if not 1 <= puerto <= 65535:
        print(f"Puerto no valido para {nombre}: {texto!r}")
        sys.exit(1)
    return puerto



def main():
    if len(sys.argv) < 5:
        print("Uso: python WM_WS_M.py <puerto_engine> <central_ip> <central_port> <ws_id> [ubicacion]")
        sys.exit(1)

    puerto_engine = leer_puerto(sys.argv[1], "puerto_engine")
    central_ip = sys.argv[2]
    central_puerto = leer_puerto(sys.argv[3], "central_port")
    ws_id = sys.argv[4]

    if len(sys.argv) > 5:
        ubicacion = sys.argv[5]
    else:
        ubicacion = f"Zona-{ws_id}"
    ubicacion = ubicacion.replace(SEP, "-")      # el separador de campos no puede ir dentro de un campo

    pais = os.environ.get("PAIS", PAIS_POR_DEFECTO).strip().upper()
    if not es_pais_valido(pais):
        print(f"PAIS no valido: {pais!r}. Validos: {', '.join(PAISES)}")
        sys.exit(1)

    try:
        Monitor(puerto_engine, central_ip, central_puerto, ws_id, ubicacion, pais).run()
    except KeyboardInterrupt:
        print("\nMonitor cerrado por el usuario")


if __name__ == "__main__":
    main()
