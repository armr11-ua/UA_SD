"""topics - Topics de Kafka, particiones por pais, grupos de consumidores y utilidades de Kafka.

Lo usan los modulos que hablan por Kafka: WM_Central, WM_WS_E (Engine) y WM_FO.
El Monitor (WM_WS_M) NO habla Kafka: solo importa de aqui la lista de paises.

PARTICIONES Y KEYS
  Cada topic tiene NUM_PARTICIONES particiones. La KEY de cada mensaje es la estacion (idWS) a
  la que se refiere; Kafka calcula la particion a partir de la key (hash(key) % particiones):
    - Todos los mensajes de una misma estacion caen en la misma particion y se leen en orden.
    - Las estaciones de un pais se reparten entre todas las particiones (no hay una particion
      fija por pais), asi que un pais con muchas estaciones no satura una sola particion.
    - Quien produce solo indica el pais (send(topic, datos, pais)); no sabe cuantas particiones
      hay ni cual le toca. send() anade el campo "pais" al mensaje.
    - Todos los consumidores se suscriben (subscribe) con su group.id; Engine y FO ignoran los
      mensajes cuyo pais no es el suyo. CENTRAL lee todo y sabe el pais de cada mensaje.
    - Los mensajes que no son de una estacion (la lista de WS disponibles) llevan como key el pais.
  El numero de paises no depende del numero de particiones: se puede anadir un pais en PAISES
  sin tocar los topics.

TOPICS (nombre -> quien produce -> quien consume)
  irrigation-request               FO / Engine  -> CENTRAL       peticion de riego
  progress-of-irrigation-request   CENTRAL              -> FO, Engine    pasos de la autorizacion
  reply-to-irrigation-request      CENTRAL              -> FO, Engine    autorizacion YES / NO
  stop-irrigation-request          FO                   -> CENTRAL       parar un riego en curso
  station-command                  CENTRAL              -> Engine        START / STOP / BLOCK / ACTIVATE
  reply-to-station-command         Engine               -> CENTRAL       la WS acepta o rechaza el START
  station-status                   Engine               -> CENTRAL       estado (cambios + keep-alive)
  irrigation-flow-reading          Engine               -> CENTRAL, FO   caudal/volumen cada segundo
  irrigation-finished              Engine               -> CENTRAL       ticket de riego   (DURABLE)
  irrigation-summary               CENTRAL              -> FO            resumen final     (DURABLE)
  available-stations               CENTRAL              -> FO            WS disponibles

GRUPOS DE CONSUMIDORES (group.id)
  EFIMEROS (solo interesan los mensajes nuevos): el group.id lleva un sufijo aleatorio por
    ejecucion, asi que al arrancar no se reprocesan ordenes antiguas.
  DURABLES (no se puede perder ninguno aunque el consumidor este caido): group.id FIJO y
    offsets confirmados tras procesar cada mensaje (irrigation-finished e irrigation-summary).


    topic por zona

    un solo topic pero n particiones

    cuando defines el topic le dices cuantas particiones tienes 

    solucion ideal1
    defino un topic con varias particiones y si me quede corto defino otro topic con mas particiones
    
    para que las estaciones de españa solo consuman de españa se hace con key, poniendo una clave en el msj, pongo la clave dentro del msk
    y kafka ya sabe a que particion pertenece

    para que sea resiliente a cada particiion le pongo un factor de replicacion, si se cae un nodo kafka sigue funcionando, pero solo es util
    pa cuando tienes mas brokers

    añade un modulo de error de manera que casque de esta forma, etc

    NO PERDER TRANSACCION -> TICKET


    DESPLEGAR MUCHAS ESTACIONES SCRIPT ETC


"""
import json
import uuid

# ------------------------- Paises (la key de cada mensaje) -------------------------
PAISES = ("ES", "FR", "PT", "IT", "DE", "UK", "NL")
PAIS_POR_DEFECTO = PAISES[0]
NUM_PARTICIONES = 5      # particiones de cada topic; los paises se reparten entre ellas segun su key


def es_pais_valido(pais):
    return pais in PAISES


def clave_del_mensaje(datos, pais):
    """KEY con la que se publica un mensaje: la estacion (idWS) a la que se refiere; si no se
    refiere a ninguna (la lista de WS disponibles), el pais."""
    contenido = datos
    if isinstance(datos, dict) and isinstance(datos.get("ticket"), dict):
        contenido = datos["ticket"]         # los tickets viajan dentro de {"ticket": {...}}
    if isinstance(contenido, dict) and contenido.get("idWS") not in (None, ""):
        return str(contenido["idWS"])
    return pais


def pais_del_mensaje(mensaje, datos):
    """Pais de un mensaje de Kafka: el campo "pais" que anade send() o, si el contenido es una
    lista (WS disponibles), su key. None si no se sabe o no es un pais."""
    if isinstance(datos, dict):
        pais = datos.get("pais")
    elif mensaje.key() is not None:
        pais = mensaje.key().decode("utf-8", errors="replace")
    else:
        pais = None
    if es_pais_valido(pais):
        return pais
    return None


def mensaje_es_del_pais(mensaje, datos, pais):
    """True si el mensaje pertenece a ese pais."""
    return pais_del_mensaje(mensaje, datos) == pais


# ------------------------- Topics de Kafka -------------------------
# Peticion de riego y sus respuestas
TOPIC_IRRIGATION_REQUEST = "irrigation-request"
TOPIC_PROGRESS_OF_IRRIGATION_REQUEST = "progress-of-irrigation-request"
TOPIC_REPLY_TO_IRRIGATION_REQUEST = "reply-to-irrigation-request"
TOPIC_STOP_IRRIGATION_REQUEST = "stop-irrigation-request"   # el operario pide parar su riego

# Ordenes de CENTRAL a las WS y su respuesta
TOPIC_STATION_COMMAND = "station-command"
TOPIC_REPLY_TO_STATION_COMMAND = "reply-to-station-command"

# Lo que publican las WS
TOPIC_STATION_STATUS = "station-status"
TOPIC_IRRIGATION_FLOW_READING = "irrigation-flow-reading" #el engine manda el caudal cifrado y central "lo recibe" (suscrita)
TOPIC_IRRIGATION_FINISHED = "irrigation-finished"          # DURABLE

# Lo que publica CENTRAL para los operarios
TOPIC_IRRIGATION_SUMMARY = "irrigation-summary"            # DURABLE
TOPIC_AVAILABLE_STATIONS = "available-stations"
TOPIC_FLOW_FOR_OPERATORS = "irrigation-flow-to-operator"   # CENTRAL re-publica el caudal (en claro) para los FO


ALL_TOPICS = [TOPIC_IRRIGATION_REQUEST, TOPIC_PROGRESS_OF_IRRIGATION_REQUEST,
              TOPIC_REPLY_TO_IRRIGATION_REQUEST, TOPIC_STATION_COMMAND,
              TOPIC_REPLY_TO_STATION_COMMAND, TOPIC_STATION_STATUS,
              TOPIC_IRRIGATION_FLOW_READING, TOPIC_IRRIGATION_FINISHED,
              TOPIC_IRRIGATION_SUMMARY, TOPIC_AVAILABLE_STATIONS,
              TOPIC_STOP_IRRIGATION_REQUEST, TOPIC_FLOW_FOR_OPERATORS]

# ------------------------- Grupos de consumidores -------------------------
GROUP_CENTRAL_EVENTS = "central-events"                                 # efimero
GROUP_CENTRAL_FINISHED_IRRIGATIONS = "central-finished-irrigations"     # durable
GROUP_STATION_ENGINE = "station-engine"                                 # efimero; + "-<idWS>"
GROUP_OPERATOR_EVENTS = "operator-events"                               # efimero; + "-<operario>"
GROUP_OPERATOR_SUMMARIES = "operator-summaries"                         # durable; + "-<operario>"

# ------------------------- Ordenes del topic station-command -------------------------
CMD_START = "START"
CMD_STOP = "STOP"          # parar el riego en curso: la WS queda DISPONIBLE (no la bloquea)
CMD_BLOCK = "BLOCK"
CMD_ACTIVATE = "ACTIVATE"

# ------------------------- Respuestas del topic reply-to-irrigation-request -------------------------
AUTORIZADO = "YES"
DENEGADO = "NO"

# ------------------------- Estados de una WS (en los mensajes Kafka y en la BD) -------------------------
DISPONIBLE = "DISPONIBLE"
REGANDO = "REGANDO"
FUGA = "FUGA"
FUERA_DE_SERVICIO = "FUERA_DE_SERVICIO"
DESCONECTADA = "DESCONECTADA"

# ------------------------- Estados de un ticket de riego -------------------------
RIEGO_COMPLETADO = "COMPLETADO"
RIEGO_INTERRUMPIDO = "INTERRUMPIDO"

# ------------------------- Parametros de Kafka -------------------------
REPLICAS_POR_TOPIC = 1
TIMEOUT_LISTAR_TOPICS_S = 5
SEGUNDOS_ESPERA_FLUSH = 5
SEGUNDOS_ESPERA_BUFFER_LLENO = 0.5


# ------------------------- Topics -------------------------
def ensure_topics(broker, topics=None):
    """Crea los topics que no existan (con NUM_PARTICIONES particiones) y amplia los que tengan
    menos particiones de las necesarias. Lanza excepcion si el broker no esta disponible."""
    from confluent_kafka.admin import AdminClient, NewPartitions, NewTopic

    topics = topics or ALL_TOPICS
    admin = AdminClient({"bootstrap.servers": broker})

    topics_existentes = admin.list_topics(timeout=TIMEOUT_LISTAR_TOPICS_S).topics  # falla si no hay broker

    topics_nuevos = [NewTopic(topic, num_partitions=NUM_PARTICIONES, replication_factor=REPLICAS_POR_TOPIC)
                     for topic in topics if topic not in topics_existentes]
    if topics_nuevos:
        _esperar_resultados(admin.create_topics(topics_nuevos))

    # Topics creados antes con menos particiones: se amplian a NUM_PARTICIONES
    particiones_a_ampliar = [NewPartitions(topic, NUM_PARTICIONES)
                             for topic in topics
                             if topic in topics_existentes
                             and len(topics_existentes[topic].partitions) < NUM_PARTICIONES]
    if particiones_a_ampliar:
        _esperar_resultados(admin.create_partitions(particiones_a_ampliar))


def _esperar_resultados(resultados_por_topic):
    for topic, resultado in resultados_por_topic.items():
        try:
            resultado.result()
        except Exception as error:
            if "ALREADY_EXISTS" not in str(error):    # otro modulo pudo crearlo a la vez
                raise


# ------------------------- Productor -------------------------
class JsonProducer:
    """Envoltorio de confluent_kafka.Producer: send(topic, dict, pais) y flush()."""

    def __init__(self, broker):
        from confluent_kafka import Producer
        self.productor = Producer({"bootstrap.servers": broker,
                                   "acks": "all",
                                   "enable.idempotence": True})

    @staticmethod
    def _al_entregar(error, mensaje):
        if error is not None:
            print(f"[KAFKA] Error entregando mensaje a {mensaje.topic()}: {error}", flush=True)

    def send(self, topic, datos, pais):
        """Publica 'datos' (JSON) con la estacion (idWS) como KEY; Kafka elige la particion a
        partir de ella. Anade el campo "pais" al mensaje. Devuelve False si no se pudo encolar."""
        try:
            if not es_pais_valido(pais):
                raise ValueError(f"pais desconocido: {pais!r} (validos: {', '.join(PAISES)})")
            clave = clave_del_mensaje(datos, pais).encode("utf-8")
            if isinstance(datos, dict):
                datos = {**datos, "pais": pais}
            contenido = json.dumps(datos).encode("utf-8")
            self._encolar(topic, contenido, clave)
            self.productor.poll(0)
            return True
        except Exception as error:
            print(f"[KAFKA] No se pudo publicar en {topic} (pais {pais}): {error}", flush=True)
            return False

    def _encolar(self, topic, contenido, clave):
        try:
            self.productor.produce(topic, contenido, key=clave,
                                   on_delivery=self._al_entregar)
        except BufferError:
            # Cola interna llena: se deja entregar un poco y se reintenta una vez
            self.productor.poll(SEGUNDOS_ESPERA_BUFFER_LLENO)
            self.productor.produce(topic, contenido, key=clave,
                                   on_delivery=self._al_entregar)

    def flush(self):
        try:
            self.productor.flush(SEGUNDOS_ESPERA_FLUSH)
        except Exception as error:
            print(f"[KAFKA] Error al vaciar la cola de envio: {error}", flush=True)


class SinKafka:
    """Productor 'nulo' para cuando todavia no hay conexion con el broker: no rompe el
    codigo que publica, solo deja constancia en el log."""

    def __init__(self, escribir_log):
        self.escribir_log = escribir_log

    def send(self, topic, datos, pais=None):
        self.escribir_log(f"[KAFKA] sin conexion con el broker: mensaje a {topic} descartado")
        return False

    def flush(self):
        pass


# ------------------------- Consumidor -------------------------
def make_consumer(broker, topics, group_id, ready=None, durable=False):
    """Crea un consumer suscrito (subscribe) a los topics, con todas sus particiones.

    Cada mensaje trae como key la estacion y el campo "pais": Engine y FO se quedan solo con
    los de su pais (mensaje_es_del_pais) y CENTRAL los trata todos.

    durable=False: group.id con sufijo aleatorio -> solo mensajes nuevos (sin reprocesar
                   ordenes antiguas).
    durable=True : group.id FIJO y offsets confirmados a mano con confirmar() -> si el modulo
                   cae, al volver recibe lo que se publico mientras estuvo caido (la primera
                   vez empieza por los mensajes nuevos).

    'ready' (un threading.Event) se activa cuando el consumer ya tiene sus particiones."""
    from confluent_kafka import Consumer

    if durable:
        grupo = group_id
    else:
        grupo = f"{group_id}-{uuid.uuid4().hex[:8]}"

    consumer = Consumer({"bootstrap.servers": broker,
                         "group.id": grupo,
                         "auto.offset.reset": "latest",
                         "enable.auto.commit": False})

    def al_asignar_particiones(consumer_asignado, particiones):
        if ready is not None:
            ready.set()

    consumer.subscribe(topics, on_assign=al_asignar_particiones)
    return consumer

def confirmar(consumer, mensaje):
    """Confirma el offset de un mensaje YA procesado (consumers durables)."""
    try:
        consumer.commit(message=mensaje, asynchronous=False)
    except Exception as error:
        print(f"[KAFKA] No se pudo confirmar el offset: {error}", flush=True)


def kafka_loads(mensaje):
    """Mensaje de Kafka -> dict/list (o None si no es JSON valido)."""
    try:
        return json.loads(mensaje.value().decode("utf-8"))
    except Exception:
        return None
