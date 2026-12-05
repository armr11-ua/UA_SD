"""WM_BD - Base de datos SQLite de WM_Central (WS, operarios e historico de riegos).

Las tablas son las del esquema original de la practica (WS, OPERARIO y RIEGO)."""
import sqlite3
import threading

from topics import DESCONECTADA


class BaseDatos:
    """Acceso a SQLite. Una sola conexion compartida, protegida por un lock.

    Si una operacion falla (disco lleno, fichero bloqueado...) se deja constancia en el log y
    CENTRAL sigue funcionando: un fallo de la BD no debe tumbar los hilos que atienden a las WS."""

    ESQUEMA = """
        -- Estaciones de riego (WS)
        CREATE TABLE IF NOT EXISTS WS (
            idWS VARCHAR(10) PRIMARY KEY,
            estado TEXT NOT NULL CHECK (estado IN
                ('DISPONIBLE','REGANDO','FUGA','FUERA_DE_SERVICIO','DESCONECTADA')),
            ubicacion VARCHAR(100) NOT NULL
        );

        -- Operarios de campo (FO)
        CREATE TABLE IF NOT EXISTS OPERARIO (
            idOperario VARCHAR(20) PRIMARY KEY
        );

        -- Historico de riegos finalizados
        CREATE TABLE IF NOT EXISTS RIEGO (
            idRiego INTEGER PRIMARY KEY AUTOINCREMENT,
            operario VARCHAR(20) NOT NULL,
            ws VARCHAR(10) NOT NULL,
            estado TEXT NOT NULL CHECK (estado IN ('COMPLETADO','INTERRUMPIDO')),
            motivo TEXT,
            volumen DECIMAL(10,2) NOT NULL,
            duracion DECIMAL(10,1) NOT NULL,
            timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (operario) REFERENCES OPERARIO(idOperario),
            FOREIGN KEY (ws) REFERENCES WS(idWS)
        );
        -- WS dadas de alta en WM_Registry y su credencial
        CREATE TABLE IF NOT EXISTS REGISTRO(
            idWS VARCHAR(10) PRIMARY KEY,
            ubicación VARCHAR(100) NOT NULL,
            pais VARCHAR(2) NOT NULL,
            credencial TEXT NOT NULL,
            fecha_alta TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );

        -- Clave simetrica de sesion de cada WS ("Restaurar claves" la borra)
        CREATE TABLE IF NOT EXISTS CLAVE(
            idWS VARCHAR(10) PRIMARY KEY,
            clave TEXT NOT NULL,
            fecha TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );

        -- Auditoria
        CREATE TABLE IF NOT EXISTS AUDITORIA(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            fecha TEXT NOT NULL, 
            modulo TEXT NOT NULL,
            accion TEXT NOT NULL,
            quien TEXT,
            ip TEXT,
            descripcion TEXT,
            parametros TEXT
        );
    """

    def __init__(self, ruta, escribir_log):
        """Lanza sqlite3.Error si no se puede abrir la BD (error fatal al arrancar)."""
        self.escribir_log = escribir_log
        self.conexion = sqlite3.connect(ruta, check_same_thread=False, timeout=10)
        self.conexion.execute("PRAGMA journal_mode=WAL") #2 procesos escriben en BD (Central y registro)
        self.lock = threading.Lock() #espera 10 si el otro tiene bloq y WAL deja leer

    def preparar_y_listar_estaciones(self):
        """Crea las tablas si faltan, marca todas las WS como DESCONECTADA (todavia no han
        conectado) y devuelve [(idWS, ubicacion)]. Lanza sqlite3.Error si falla (error fatal)."""
        with self.lock:
            self.conexion.executescript(self.ESQUEMA)
            self.conexion.execute("UPDATE WS SET estado='DESCONECTADA'")
            self.conexion.commit()
            return self.conexion.execute(
                "SELECT idWS, ubicacion FROM WS ORDER BY idWS").fetchall()

    def ejecutar(self, sql, parametros=()):
        """Ejecuta una sentencia. Devuelve False (y lo deja en el log) si falla."""
        try:
            with self.lock:
                self.conexion.execute(sql, parametros)
                self.conexion.commit()
            return True
        except sqlite3.Error as error:
            self.escribir_log(f"Error en la BD ({error}): no se ha podido guardar un dato")
            return False

    def dar_de_alta_estacion(self, ws_id, ubicacion):
        return self.ejecutar("INSERT OR IGNORE INTO WS(idWS, estado, ubicacion) VALUES (?,?,?)",
                             (ws_id, DESCONECTADA, ubicacion))

    def guardar_estado_estacion(self, ws_id, estado):
        return self.ejecutar("UPDATE WS SET estado=? WHERE idWS=?", (estado, ws_id))

    def registrar_operario(self, operario):
        return self.ejecutar("INSERT OR IGNORE INTO OPERARIO(idOperario) VALUES (?)", (operario,))

    def guardar_riego(self, operario, ws_id, estado, motivo, volumen, duracion):
        return self.ejecutar("INSERT INTO RIEGO(operario, ws, estado, motivo, volumen, duracion) "
                             "VALUES (?,?,?,?,?,?)",
                             (operario, ws_id, estado, motivo, volumen, duracion))

    def crear_tablas(self):
        #crear tablas sin tocar estados para registro
        with self.lock:
            self.conexion.executescript(self.ESQUEMA)
            self.conexion.commit()

    def consultar(self, sql, parametros=()):
        #lo mismo que un select, devuelve [] y lo deja en log si falla
        try:
            with self.lock:
                return self.conexion.execute(sql, parametros).fetchall()
        except sqlite3.Error as error:
            self.escribir_log(f"Error leyendo la BD ({error})")
            return []

    #Funciones registro
    def guardar_registro(self, ws_id, ubicacion, pais, credencial):
        return self.ejecutar(
            "INSERT INTO REGISTRO(idWS, ubicación, país, credencial) VALUES (?,?,?,?)", 
            (ws_id, ubicacion, pais, credencial))

    def obtener_registro(self, ws_id):
        #da ubi, pais y credencial o none si la ws no esta dada de alta
        filas = self.consultar("SELECT ubicacion, pais, credencial FROM REGISTRO WHERE idWS=?", 
                               (ws_id,))
        return filas[0] if filas else None

    def borrar_registro(self, ws_id):
        self.ejecutar("DELETE FROM CLAVE WHERE idWS=?", (ws_id,))
        return self.ejecutar("DELETE FROM REGISTRO WHERE idWS=?", (ws_id,))

    def listar_registros(self):
        return self.consultar(
            "SELECT idWS, ubicacion, pais, fecha_alta FROM REGISTRO ORDER BY idWS")

    #claves de sesion
    def guardar_claves(self, ws_id, clave):
        return self.ejecutar(
            "INSERT OR REPLACE INTO CLAVE(idWS, clave) VALUES (?,?)", 
            (ws_id, clave))

    def obtener_clave(self, ws_id):
        filas = self.consultar("SELECT clave FROM CLAVE WHERE idWS=?", (ws_id,))
        return filas[0][0] if filas else None

    def borrar_clave(self, ws_id):
        return self.ejecutar("DELETE FROM CLAVE WHERE idWS=?", (ws_id,))

    #consultas API_Central

    def listar_operarios(self):
        return [fila[0] for fila in self.consultar(
            "SELECT idOperario FROM OPERARIO ORDER BY idOperario")]

#REVISAR LIMITE DE LISTAR RIEGOS
    def listar_riegos(self, limite=50):
        return self.consultar("SELECT idRiego, operario, ws, estado, motivo, volumen, duracion, timestamp "
                              "FROM RIEGO ORDER BY idRiego DESC LIMIT ?", (limite,))

    #auditoria
    def guardar_auditoria(self, evento, parametros_json):
        return self.ejecutar("INSERT INTO AUDITORIA(fecha, modulo, accion, quien, ip, descripcion, parametros) "
                             "VALUES (?,?,?,?,?,?,?)", (evento["fecha"], evento["modulo"], evento["accion"], 
                                                        evento["quien"], evento["ip"], evento["descripcion"], 
                                                        parametros_json))

    def listar_auditoria(self, limite=100):
        return self.consultar("SELECT fecha, modulo, accion, quien, ip, descripcion, parametros" 
                              "FROM AUDITORIA ORDER BY fecha DESC LIMIT ?", (limite,))