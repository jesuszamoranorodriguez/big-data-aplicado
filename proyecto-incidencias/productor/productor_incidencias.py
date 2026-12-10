#!/usr/bin/env python3
"""
Productor Kafka · Giralda TPV (servicio técnico)

Simula los equipos de 4.000 clientes y el trabajo de los técnicos, y envía cada
evento a su topic de Kafka:

    alertas-dispositivos    avisos automáticos de TPV, impresoras, datáfonos y cajones
    incidencias-creadas     se abre una incidencia (por teléfono, web, email o automática)
    incidencias-estado      la incidencia avanza (asignada, en curso, escalada, resuelta...)
    encuestas-satisfaccion  el cliente valora el servicio al cerrarse

Uso:
    python3 productor_incidencias.py --dry-run     # prueba sin Kafka: imprime los JSON
    python3 productor_incidencias.py               # envía a Kafka (localhost:9092)
"""

import argparse
import heapq
import itertools
import json
import math
import random
import sys
import time
import uuid
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

TZ = ZoneInfo("Europe/Madrid")

# =============================================================================
# 1. CONFIGURACIÓN
# =============================================================================
TOPIC_ALERTAS = "alertas-dispositivos"
TOPIC_INCIDENCIAS = "incidencias-creadas"
TOPIC_ESTADOS = "incidencias-estado"
TOPIC_ENCUESTAS = "encuestas-satisfaccion"

NUM_CLIENTES = 4000
ALERTAS_POR_HORA = 300              # en hora punta, sumando todos los clientes
INCIDENCIAS_MANUALES_POR_HORA = 20  # llamadas, webs y emails en hora punta

SLA_MINUTOS = {"P1": 120, "P2": 240, "P3": 1440, "P4": 4320}

# Actividad de la hostelería según la hora (0 = nada, 1 = máximo).
# A más actividad, más uso de los equipos y más averías.
CURVA_ACTIVIDAD = [(0, 0.15), (7, 0.1), (9, 0.5), (12, 0.8), (14.5, 1.0),
                   (17, 0.5), (20, 0.6), (22, 0.9), (24, 0.15)]

# =============================================================================
# 2. CATÁLOGOS DEL NEGOCIO
# =============================================================================
PROVINCIAS = {"Sevilla": 30, "Málaga": 20, "Cádiz": 13, "Granada": 10,
              "Córdoba": 9, "Almería": 7, "Huelva": 6, "Jaén": 5}
TIPOS_NEGOCIO = {"BAR": 35, "RESTAURANTE": 30, "CAFETERIA": 20, "TIENDA": 10, "PANADERIA": 5}

# Alertas que mandan los equipos:
# (dispositivo, código, severidad, peso, prob. de abrir incidencia, prioridad, categoría, descripción)
ALERTAS = [
    ("IMPRESORA", "SIN_PAPEL",           "INFO",    25, 0.00, None, None, None),
    ("IMPRESORA", "ATASCO",              "AVISO",    8, 0.10, "P3", "HARDWARE", "Impresora atascada"),
    ("IMPRESORA", "SIN_CONEXION",        "CRITICA",  6, 0.30, "P2", "HARDWARE", "Impresora sin conexión"),
    ("TPV",       "SIN_CONEXION",        "CRITICA", 10, 0.35, "P1", "RED",      "TPV sin conexión con el servidor"),
    ("TPV",       "DISCO_LLENO",         "AVISO",    6, 0.15, "P3", "SOFTWARE", "Disco del TPV casi lleno"),
    ("TPV",       "TEMPERATURA_ALTA",    "AVISO",    4, 0.10, "P3", "HARDWARE", "Temperatura alta en el TPV"),
    ("TPV",       "REINICIO_INESPERADO", "AVISO",    5, 0.05, "P2", "SOFTWARE", "El TPV se reinicia solo"),
    ("DATAFONO",  "ERROR_LECTURA",       "AVISO",    8, 0.10, "P2", "PAGOS",    "Errores de lectura en el datáfono"),
    ("DATAFONO",  "SIN_CONEXION",        "CRITICA",  5, 0.35, "P1", "PAGOS",    "Datáfono sin conexión"),
    ("CAJON",     "APERTURA_FALLIDA",    "AVISO",    4, 0.08, "P3", "HARDWARE", "El cajón portamonedas no abre"),
]
PREFIJO_DISPOSITIVO = {"TPV": "TPV", "IMPRESORA": "IMP", "DATAFONO": "DAT", "CAJON": "CAJ"}

# Incidencias que abre el cliente: (categoría, prioridad, descripción, peso)
INCIDENCIAS_MANUALES = [
    ("HARDWARE", "P1", "El TPV no enciende", 4),
    ("HARDWARE", "P2", "La pantalla táctil no responde", 6),
    ("HARDWARE", "P3", "La impresora de cocina imprime en blanco", 8),
    ("SOFTWARE", "P2", "Error al hacer el cierre de caja", 8),
    ("SOFTWARE", "P3", "No aparecen los artículos nuevos", 8),
    ("SOFTWARE", "P2", "La aplicación se queda colgada", 6),
    ("RED",      "P1", "No hay conexión con el servidor", 4),
    ("RED",      "P2", "Va muy lento al cobrar", 5),
    ("PAGOS",    "P1", "El datáfono rechaza todas las tarjetas", 3),
    ("PAGOS",    "P3", "Descuadre en el cierre de tarjetas", 5),
    ("CONSULTA", "P4", "Cómo dar de alta un camarero nuevo", 10),
    ("CONSULTA", "P4", "Cambiar los precios de la carta", 10),
    ("CONSULTA", "P4", "Solicitud de formación del nuevo módulo", 5),
]
CANALES_MANUALES = {"TELEFONO": 55, "WEB": 25, "EMAIL": 20}

# Tiempos de trabajo en minutos (mínimo, máximo) según prioridad
ESPERA_ASIGNACION = {"P1": (2, 10), "P2": (5, 30), "P3": (15, 120), "P4": (30, 240)}
DURACION_N1 = {"P1": (10, 60), "P2": (20, 90), "P3": (30, 240), "P4": (10, 120)}
DESPLAZAMIENTO_N2 = {"P1": (20, 60), "P2": (40, 120), "P3": (120, 900), "P4": (240, 1440)}
TRABAJO_N2 = (20, 90)


# =============================================================================
# 3. FUNCIONES DE APOYO
# =============================================================================
def elegir(pesos):
    """Elige una clave de un diccionario {opción: peso} respetando los pesos."""
    return random.choices(list(pesos), weights=list(pesos.values()))[0]


def poisson(media):
    """Cuántas cosas ocurren en un intervalo si de media ocurren `media` (algoritmo de Knuth)."""
    limite, k, p = math.exp(-media), 0, 1.0
    while True:
        p *= random.random()
        if p <= limite:
            return k
        k += 1


def actividad(momento):
    """Factor 0..1 de actividad según la hora, interpolando la curva."""
    h = momento.hour + momento.minute / 60
    for (h0, v0), (h1, v1) in zip(CURVA_ACTIVIDAD, CURVA_ACTIVIDAD[1:]):
        if h0 <= h <= h1:
            return v0 + (v1 - v0) * (h - h0) / (h1 - h0)
    return 0.1


def crear_clientes():
    clientes = []
    for n in range(1, NUM_CLIENTES + 1):
        cid = f"CLI-{n:05d}"
        clientes.append({
            "cliente_id": cid,
            "provincia": elegir(PROVINCIAS),
            "tipo_negocio": elegir(TIPOS_NEGOCIO),
            "email": f"encargado.{cid.lower()}@correo-ejemplo.es",
        })
    return clientes


def cabecera(tipo_evento, momento):
    """Campos comunes a todos los eventos."""
    return {
        "evento_id": str(uuid.uuid4()),
        "tipo_evento": tipo_evento,
        "timestamp": momento.isoformat(timespec="milliseconds"),
    }


# =============================================================================
# 4. SALIDA: KAFKA O PANTALLA
# =============================================================================
class Salida:
    def __init__(self, bootstrap, dry_run):
        self.dry_run = dry_run
        self.enviados = {}
        if not dry_run:
            from kafka import KafkaProducer
            self.producer = KafkaProducer(
                bootstrap_servers=bootstrap,
                key_serializer=lambda k: k.encode("utf-8"),
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
                acks="all",
                linger_ms=20,
                retries=5,
            )

    def enviar(self, topic, clave, evento):
        self.enviados[topic] = self.enviados.get(topic, 0) + 1
        if self.dry_run:
            print(json.dumps({"topic": topic, "key": clave, "value": evento}, ensure_ascii=False))
        else:
            self.producer.send(topic, key=clave, value=evento)
            print(resumen(topic, evento), file=sys.stderr)

    def cerrar(self):
        if not self.dry_run:
            self.producer.flush()
            self.producer.close()


def resumen(topic, e):
    """Una línea legible por evento, para ver en la terminal qué está pasando."""
    hora = e["timestamp"][11:19]
    if topic == TOPIC_ALERTAS:
        txt = f"{e['dispositivo_id']:<14} {e['codigo_alerta']} ({e['severidad']})"
    elif topic == TOPIC_INCIDENCIAS:
        txt = f"{e['incidencia_id']} {e['prioridad']} {e['canal']:<10} {e['descripcion']}"
    elif topic == TOPIC_ESTADOS:
        fuera = "  ⚠️ FUERA DE SLA" if e["minutos_desde_apertura"] > e["sla_minutos"] else ""
        txt = f"{e['incidencia_id']} {e['prioridad']} {e['estado_anterior']} → {e['estado_nuevo']} ({e['minutos_desde_apertura']} min){fuera}"
    else:
        txt = f"{e['incidencia_id']} puntuación {e['puntuacion']}/5"
    return f"{hora} [{topic:<22}] {txt}"


# =============================================================================
# 5. SIMULADOR
# =============================================================================
class Simulador:
    def __init__(self, inicio, clientes, salida):
        self.reloj = inicio
        self.clientes = clientes
        self.salida = salida
        self.agenda = []                     # cosas que pasarán en el futuro (cola de prioridad)
        self.contador = itertools.count()
        self.num_incidencia = itertools.count(1)
        self.abiertas = {}                   # incidencias sin cerrar
        self.dispositivos_con_incidencia = set()

    # --- agenda -----------------------------------------------------------
    def programar(self, minutos, funcion, *args):
        """Apunta en la agenda que `funcion` debe ejecutarse dentro de `minutos`."""
        cuando = self.reloj + timedelta(minutes=minutos)
        heapq.heappush(self.agenda, (cuando, next(self.contador), funcion, args))

    def avanzar(self, segundos):
        """Hace avanzar el reloj simulado y ejecuta todo lo que toque."""
        minutos = segundos / 60
        horas = segundos / 3600
        factor = actividad(self.reloj)
        for _ in range(poisson(ALERTAS_POR_HORA * factor * horas)):
            self.programar(random.uniform(0, minutos), self.nueva_alerta)
        for _ in range(poisson(INCIDENCIAS_MANUALES_POR_HORA * factor * horas)):
            self.programar(random.uniform(0, minutos), self.nueva_incidencia_manual)

        hasta = self.reloj + timedelta(seconds=segundos)
        while self.agenda and self.agenda[0][0] <= hasta:
            cuando, _, funcion, args = heapq.heappop(self.agenda)
            self.reloj = cuando
            funcion(*args)
        self.reloj = hasta

    # --- alertas de dispositivos -------------------------------------------
    def nueva_alerta(self):
        cliente = random.choice(self.clientes)
        alerta = random.choices(ALERTAS, weights=[a[3] for a in ALERTAS])[0]
        dispositivo, codigo, severidad, _, prob_incidencia, prioridad, categoria, descripcion = alerta
        numero = 2 if dispositivo == "IMPRESORA" and random.random() < 0.5 else 1
        dispositivo_id = f"{PREFIJO_DISPOSITIVO[dispositivo]}-{cliente['cliente_id'][4:]}-{numero:02d}"

        valor = None
        if codigo == "DISCO_LLENO":
            valor = round(random.uniform(90, 99.9), 1)
        elif codigo == "TEMPERATURA_ALTA":
            valor = round(random.uniform(70, 90), 1)

        evento = cabecera("ALERTA_DISPOSITIVO", self.reloj)
        evento.update({
            "cliente_id": cliente["cliente_id"],
            "provincia": cliente["provincia"],
            "dispositivo_id": dispositivo_id,
            "tipo_dispositivo": dispositivo,
            "codigo_alerta": codigo,
            "severidad": severidad,
            "valor": valor,
        })
        self.salida.enviar(TOPIC_ALERTAS, dispositivo_id, evento)

        # Algunas alertas graves abren una incidencia automáticamente
        if random.random() < prob_incidencia:
            self.programar(random.uniform(0.1, 1), self.incidencia_automatica,
                           cliente, dispositivo_id, evento["evento_id"], prioridad, categoria, descripcion)

    # --- creación de incidencias -------------------------------------------
    def nueva_incidencia_manual(self):
        cliente = random.choice(self.clientes)
        categoria, prioridad, descripcion, _ = random.choices(
            INCIDENCIAS_MANUALES, weights=[i[3] for i in INCIDENCIAS_MANUALES])[0]
        self.crear_incidencia(cliente, elegir(CANALES_MANUALES), categoria, prioridad, descripcion)

    def incidencia_automatica(self, cliente, dispositivo_id, alerta_id, prioridad, categoria, descripcion):
        if dispositivo_id in self.dispositivos_con_incidencia:
            return  # ese equipo ya tiene una incidencia abierta: no se duplica
        self.dispositivos_con_incidencia.add(dispositivo_id)
        self.crear_incidencia(cliente, "AUTOMATICA", categoria, prioridad, descripcion, dispositivo_id, alerta_id)

    def crear_incidencia(self, cliente, canal, categoria, prioridad, descripcion,
                         dispositivo_id=None, alerta_id=None):
        incidencia_id = f"INC-{next(self.num_incidencia):06d}"
        inc = {"id": incidencia_id, "cliente": cliente, "prioridad": prioridad, "categoria": categoria,
               "estado": "ABIERTA", "abierta": self.reloj, "tecnico": None, "nivel": "N1",
               "dispositivo": dispositivo_id, "escalada": False, "reabierta": False, "esperada": False}
        self.abiertas[incidencia_id] = inc

        evento = cabecera("INCIDENCIA_CREADA", self.reloj)
        evento.update({
            "incidencia_id": incidencia_id,
            "cliente_id": cliente["cliente_id"],
            "tipo_negocio": cliente["tipo_negocio"],
            "provincia": cliente["provincia"],
            "canal": canal,
            "categoria": categoria,
            "prioridad": prioridad,
            "sla_minutos": SLA_MINUTOS[prioridad],
            "dispositivo_id": dispositivo_id,
            "alerta_origen_id": alerta_id,
            "contacto_email": cliente["email"],
            "descripcion": descripcion,
        })
        self.salida.enviar(TOPIC_INCIDENCIAS, incidencia_id, evento)

        # Cuantas más incidencias abiertas, más tardan los técnicos en coger las nuevas
        carga = 1 + len(self.abiertas) / 300
        self.programar(random.uniform(*ESPERA_ASIGNACION[prioridad]) * carga, self.asignar, inc)

    # --- ciclo de vida --------------------------------------------------------
    def cambiar_estado(self, inc, nuevo):
        anterior = inc["estado"]
        inc["estado"] = nuevo
        evento = cabecera("CAMBIO_ESTADO", self.reloj)
        evento.update({
            "incidencia_id": inc["id"],
            "prioridad": inc["prioridad"],
            "estado_anterior": anterior,
            "estado_nuevo": nuevo,
            "tecnico_id": inc["tecnico"],
            "nivel_soporte": inc["nivel"],
            "minutos_desde_apertura": int((self.reloj - inc["abierta"]).total_seconds() // 60),
            "sla_minutos": SLA_MINUTOS[inc["prioridad"]],
        })
        self.salida.enviar(TOPIC_ESTADOS, inc["id"], evento)

    def asignar(self, inc):
        inc["tecnico"] = f"TEC-N1-{random.randint(1, 20):02d}"
        self.cambiar_estado(inc, "ASIGNADA")
        self.programar(random.uniform(1, 10), self.trabajar, inc)

    def trabajar(self, inc):
        self.cambiar_estado(inc, "EN_CURSO")
        p = inc["prioridad"]
        if inc["escalada"]:                       # el técnico N2 ya está en el local
            self.programar(random.uniform(*TRABAJO_N2), self.resolver, inc)
            return
        prob_escalar = {"HARDWARE": 0.45, "CONSULTA": 0.0}.get(inc["categoria"], 0.15)
        if random.random() < prob_escalar:
            self.programar(random.uniform(*DURACION_N1[p]) / 2, self.escalar, inc)
        elif not inc["esperada"] and random.random() < 0.15:
            self.programar(random.uniform(5, 30), self.esperar_cliente, inc)
        else:
            self.programar(random.uniform(*DURACION_N1[p]), self.resolver, inc)

    def escalar(self, inc):
        inc["escalada"] = True
        inc["nivel"] = "N2"
        inc["tecnico"] = f"TEC-N2-{random.randint(1, 10):02d}"
        self.cambiar_estado(inc, "ESCALADA")
        self.programar(random.uniform(*DESPLAZAMIENTO_N2[inc["prioridad"]]), self.trabajar, inc)

    def esperar_cliente(self, inc):
        inc["esperada"] = True
        self.cambiar_estado(inc, "ESPERANDO_CLIENTE")
        self.programar(random.uniform(10, 180), self.trabajar, inc)

    def resolver(self, inc):
        self.cambiar_estado(inc, "RESUELTA")
        inc["minutos_resolucion"] = (self.reloj - inc["abierta"]).total_seconds() / 60
        if not inc["reabierta"] and random.random() < 0.07:
            self.programar(random.uniform(30, 300), self.reabrir, inc)
        else:
            self.programar(random.uniform(10, 120), self.cerrar, inc)

    def reabrir(self, inc):
        inc["reabierta"] = True
        self.cambiar_estado(inc, "REABIERTA")
        self.programar(random.uniform(5, 30), self.trabajar, inc)

    def cerrar(self, inc):
        self.cambiar_estado(inc, "CERRADA")
        self.abiertas.pop(inc["id"], None)
        self.dispositivos_con_incidencia.discard(inc["dispositivo"])
        if random.random() < 0.4:                 # no todos los clientes contestan la encuesta
            self.programar(random.uniform(5, 60), self.encuesta, inc)

    def encuesta(self, inc):
        puntuacion = 5
        if inc["minutos_resolucion"] > SLA_MINUTOS[inc["prioridad"]]:
            puntuacion -= 2
        if inc["reabierta"]:
            puntuacion -= 1
        puntuacion += random.choice([-1, 0, 0, 0, 1])
        evento = cabecera("ENCUESTA", self.reloj)
        evento.update({
            "incidencia_id": inc["id"],
            "cliente_id": inc["cliente"]["cliente_id"],
            "tecnico_id": inc["tecnico"],
            "puntuacion": max(1, min(5, puntuacion)),
            "resuelta_primer_contacto": not inc["escalada"] and not inc["reabierta"],
        })
        self.salida.enviar(TOPIC_ENCUESTAS, inc["id"], evento)


# =============================================================================
# 6. PROGRAMA PRINCIPAL
# =============================================================================
def main():
    p = argparse.ArgumentParser(description="Productor Kafka · Giralda TPV")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--velocidad", type=float, default=60, help="minutos simulados por minuto real (por defecto 60)")
    p.add_argument("--hora-inicio", default="12:00", help="hora simulada de inicio HH:MM o 'ahora'")
    p.add_argument("--tick", type=float, default=0.5, help="segundos reales entre cada paso")
    p.add_argument("--dry-run", action="store_true", help="no usa Kafka: imprime los JSON")
    p.add_argument("--semilla", type=int, help="semilla para repetir la misma simulación")
    p.add_argument("--horas", type=float, default=0, help="parar tras N horas simuladas (0 = sin fin)")
    p.add_argument("--sin-espera", action="store_true", help="no esperar entre pasos (pruebas)")
    args = p.parse_args()

    if args.semilla is not None:
        random.seed(args.semilla)

    ahora = datetime.now(TZ)
    if args.hora_inicio == "ahora":
        inicio = ahora
    else:
        hh, mm = map(int, args.hora_inicio.split(":"))
        inicio = ahora.replace(hour=hh, minute=mm, second=0, microsecond=0)

    salida = Salida(args.bootstrap, args.dry_run)
    sim = Simulador(inicio, crear_clientes(), salida)
    print(f"▶ Simulación desde {inicio:%H:%M} · velocidad x{args.velocidad:g} · Ctrl+C para parar", file=sys.stderr)

    try:
        while not args.horas or sim.reloj - inicio < timedelta(hours=args.horas):
            sim.avanzar(args.tick * args.velocidad)
            if not args.sin_espera:
                time.sleep(args.tick)
    except KeyboardInterrupt:
        pass
    finally:
        salida.cerrar()
        print(f"\n■ Fin · eventos enviados: {salida.enviados}", file=sys.stderr)


if __name__ == "__main__":
    main()