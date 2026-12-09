# Proyecto T1 - Giralda TPV: gestión de incidencias en tiempo real

## 1. La empresa

Giralda TPV es una empresa que instala y mantiene TPV, o más bien conocidos como equipos de hostelería. Abarcamos normalmente equipos TPV e impresoras, pero disponemos de un gran abanico de software y hardware para hacer que el negocio de la hostelería esté más digitalizado y más controlado gracias a nuestro software.

Este proyecto se centra en el servicio técnico. Damos soporte a unos 4.000 negocios de Andalucía enfocado principalmente en sevilla y en negocio como bares, restaurante y demas negocios de hosteleria cara al publico, con un equipo de unos 30 técnicos:

Los técnicos se dividen por categorías:
- Nivel 1 (N1): atiende por teléfono o  de forma remota.
- Nivel 2 (N2): se desplaza al local cuando hay que tocar el equipo o para instalaciones nuevas.

Las incidencias llegan por teléfono, web o email, o se abren solas cuando un equipo del cliente detecta un fallo grave. Cada incidencia tiene una prioridad y un plazo máximo de resolución (SLA):

| Prioridad | Ejemplo | SLA |
|---|---|---|
| P1 crítica | TPV caído en pleno servicio | 2 h |
| P2 alta | Datáfono que falla a ratos | 4 h |
| P3 media | Impresora de cocina atascada | 24 h |
| P4 baja | Consulta o formación | 72 h |

## 2. Por qué un sistema orientado a eventos

El servicio técnico es algo contaste ya que de forma constante ocurren incidencias en negocios, y se puede deber a demasiadas posibilidades, como manipulación del mismo, fallo del hardwore o del propio software. Una impresora que tras un apagón ha dejado de funcionar, un TPV pierde la conexión y no se puede comunicar con la impresora, entra una llamada, un técnico coge una incidencia o se cierra otra.

Además, un mismo hecho le interesa en el momento a varias partes:

| Quién | Qué necesita saber |
|---|---|
| Técnico | Qué incidencias tiene asignadas y cuáles son urgentes |
| Responsable de soporte | Qué incidencias se están pasando de plazo |
| Cliente | Cómo va su incidencia |
| Sistema de monitorización | Qué equipos están fallando, para actuar antes de que llame el cliente |
| Dirección | Tiempos de resolución, satisfacción, zonas con más averías |

En caso de hacerlo con una base de datos simple, se tendría que hacer de forma constante y permanente consultas para que se vayan viendo las novedades. Gracias a Kafka el sistema publica el evento una vez y quienes quieran recibirlo podrán hacerlo y lo procesan como lo tengan que hacer y sin dependencias. Si por algun casual queremos añadir un nuevo sistemas por ejemplo avisos mediante WhatsApp solo lo conectamos al topic y no hay que tocar nada ya existente.

## 3. Topics de Kafka

| Topic | Quién lo genera | Qué representa | Clave |
|---|---|---|---|
| `alertas-dispositivos` | Los equipos de los clientes de forma automatica | Avisos de TPV, impresoras y datáfonos: sin conexión, sin papel, disco lleno... | `dispositivo_id` |
| `incidencias-creadas` | Centralita, web, email o el sistema automático | Se abre una incidencia nueva | `incidencia_id` |
| `incidencias-estado` | Los técnicos | La incidencia avanza: asignada, en curso, escalada, resuelta, cerrada, reabierta | `incidencia_id` |
| `encuestas-satisfaccion` | El cliente | Valoración del servicio al cerrar la incidencia | `incidencia_id` |
| `alertas-sla` | NiFi (salida) | Incidencias que se han pasado de plazo | `incidencia_id` |

Por qué estas claves: Ya que Kafka solo asegura su partición, los mensajes con la misma clave van siempre a la misma partición. Usando `incidencia_id` como clave, todos los eventos de una incidencia se leen en el orden en que ocurrieron. Así nunca se procesa un "RESUELTA" antes que su "ASIGNADA".

Ciclo de vida de una incidencia:
- Camino normal: `ABIERTA → ASIGNADA → EN_CURSO → (ESCALADA) → (ESPERANDO_CLIENTE) → RESUELTA → CERRADA`
- Si el problema vuelve, la incidencia pasa a `REABIERTA` y vuelve a trabajarse.

## 4. Diseño de los JSON

Todos los eventos comparten una cabecera común:
- `evento_id`: identificador único del evento (UUID). Sirve para detectar duplicados.
- `tipo_evento`: qué ha pasado.
- `timestamp`: cuándo ocurrió, en formato ISO 8601 con zona horaria.

Después, cada topic lleva sus propios campos.

### alertas-dispositivos
```json
{
  "evento_id": "8f1c2a4e-1b7d-4c1e-9a3f-2d5b6c7e8f90",
  "tipo_evento": "ALERTA_DISPOSITIVO",
  "timestamp": "2026-12-10T13:05:12.345+01:00",
  "cliente_id": "CLI-01234",
  "provincia": "Sevilla",
  "dispositivo_id": "IMP-01234-02",
  "tipo_dispositivo": "IMPRESORA",
  "codigo_alerta": "SIN_PAPEL",
  "severidad": "AVISO",
  "valor": null
}
```
- `tipo_dispositivo`: TPV, IMPRESORA, DATAFONO, CAJON, PDA, RED
- `severidad`: INFO, AVISO, CRITICA, MEDIA, LEVE
- `valor`: dato numérico cuando aplica (por ejemplo, el % de disco)

### incidencias-creadas
```json
{
  "evento_id": "3a9d7c1b-5e2f-4a8b-b6c4-1f0e9d8c7b6a",
  "tipo_evento": "INCIDENCIA_CREADA",
  "timestamp": "2026-12-10T13:05:14.020+01:00",
  "incidencia_id": "INC-000123",
  "cliente_id": "CLI-01234",
  "tipo_negocio": "BAR",
  "provincia": "Sevilla",
  "canal": "AUTOMATICA",
  "categoria": "HARDWARE",
  "prioridad": "P1",
  "sla_minutos": 120,
  "dispositivo_id": "TPV-01234-01",
  "alerta_origen_id": "8f1c2a4e-1b7d-4c1e-9a3f-2d5b6c7e8f90",
  "contacto_email": "encargado@barlosarcos.com",
  "descripcion": "TPV sin conexión con el servidor"
}
```
- `canal`: TELEFONO, WEB, EMAIL, AUTOMATICA
- `categoria`: HARDWARE, SOFTWARE, RED, PAGOS, CONSULTA
- `alerta_origen_id`: solo en las incidencias automáticas; enlaza con la alerta que la provocó
- `contacto_email`: dato personal; NiFi lo anonimizará antes de guardarlo

### incidencias-estado
```json
{
  "evento_id": "c4e8a2f6-9b1d-4e7a-8c3f-5d2b1a0e9f87",
  "tipo_evento": "CAMBIO_ESTADO",
  "timestamp": "2026-12-10T14:40:02.511+01:00",
  "incidencia_id": "INC-000123",
  "prioridad": "P1",
  "estado_anterior": "EN_CURSO",
  "estado_nuevo": "ESCALADA",
  "tecnico_id": "TEC-N2-04",
  "nivel_soporte": "N2",
  "minutos_desde_apertura": 95,
  "sla_minutos": 120
}
```
- Lleva `minutos_desde_apertura` y `sla_minutos` para que NiFi pueda detectar si se ha incumplido el plazo sin consultar ninguna otra fuente.

### encuestas-satisfaccion
```json
{
  "evento_id": "e1f2a3b4-c5d6-4e7f-8a9b-0c1d2e3f4a5b",
  "tipo_evento": "ENCUESTA",
  "timestamp": "2026-12-10T16:12:45.900+01:00",
  "incidencia_id": "INC-000123",
  "cliente_id": "CLI-01234",
  "tecnico_id": "TEC-N2-04",
  "puntuacion": 4,
  "resuelta_primer_contacto": false
}
```
- `puntuacion`: de 1 a 5
- `resuelta_primer_contacto`: indicador clásico de calidad en soporte (se resolvió sin escalar ni reabrir)