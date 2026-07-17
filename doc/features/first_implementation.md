
# Especificación Funcional - nova-event-bus v1.0.0

## Objetivo

Desarrollar una librería común denominada `nova-event-bus` que abstraiga completamente el acceso al bus de eventos de Nova.

Su objetivo es proporcionar una API sencilla, estable y desacoplada de la tecnología de mensajería utilizada internamente.

Los consumidores de la librería no deberán conocer ni depender de la implementación concreta del broker de eventos.

En la versión 1.0.0 la implementación utilizará NATS, aunque este detalle deberá permanecer completamente oculto para los servicios consumidores.

---

# Motivación

Nova incorpora un bus de eventos como tercer mecanismo de comunicación entre servicios.

Mientras que:

- REST se utilizará para comunicaciones síncronas.
- El filesystem continuará empleándose para determinados procesos asíncronos persistentes.

El Event Bus permitirá la publicación de hechos del dominio de forma desacoplada, facilitando la incorporación de nuevos consumidores sin modificar los productores.

---

# Alcance

La versión 1.0.0 incluye:

- conexión con el broker
- desconexión
- publicación de eventos
- suscripción a eventos
- serialización JSON
- deserialización automática
- registro de tipos de eventos
- reconexión automática

No incluye:

- Request / Reply
- JetStream
- Persistencia
- Consumer Groups
- ACK manuales
- Middleware
- Métricas
- Trazabilidad
- Eventos versionados

---

# API pública

La librería expondrá únicamente una clase principal denominada:

```python
EventBus
```

Será el punto de entrada para toda interacción con el bus.

---

## RF-1. Creación del EventBus

Será posible crear una instancia mediante:

```python
bus = EventBus()
```

o proporcionando una configuración explícita:

```python
config = EventBusConfig(...)
bus = EventBus(config)
```

---

## RF-2. Configuración

Si no se proporciona configuración, la librería deberá construirla automáticamente a partir de variables de entorno.

Se definirán inicialmente las siguientes:

| Variable | Valor por defecto |
|------------|------------------|
| NATS_URL | nats://nats:4222 |
| NATS_CONNECTION_TIMEOUT | 5 |
| NATS_RECONNECT_TIME | 2 |
| NATS_MAX_RECONNECTS | -1 |

---

## RF-3. Conexión

La librería deberá proporcionar:

```python
await bus.connect()
```

que abrirá la conexión con el broker.

La conexión será reutilizada por todas las operaciones posteriores.

---

## RF-4. Desconexión

La librería proporcionará:

```python
await bus.disconnect()
```

para liberar correctamente los recursos.

---

## RF-5. Publicación

Será posible publicar eventos mediante:

```python
await bus.publish(event)
```

La librería resolverá automáticamente:

- subject
- serialización
- envío

---

## RF-6. Suscripción

Será posible suscribirse a un tipo de evento mediante:

```python
await bus.subscribe(
    EventType,
    callback
)
```

El callback recibirá directamente una instancia tipada del evento.

---

## RF-7. Eventos tipados

Todos los eventos deberán heredar de una clase base común.

```python
class Event
```

No estará permitido publicar diccionarios arbitrarios.

---

## RF-8. Registro de eventos

Cada tipo de evento deberá declarar el subject asociado mediante un decorador.

Ejemplo:

```python
@event("response.generated")
@dataclass
class ResponseGeneratedEvent(Event):

    ...
```

La librería mantendrá automáticamente el registro entre:

- tipo de evento
- subject

---

## RF-9. Serialización

Los eventos se serializarán automáticamente en JSON.

Formato general:

```json
{
  "type": "ResponseGeneratedEvent",
  "payload": {
    ...
  }
}
```

---

## RF-10. Deserialización

Al recibir un mensaje:

- se identificará el tipo de evento
- se reconstruirá la clase correspondiente
- se invocará el callback tipado

El consumidor nunca trabajará con JSON.

---

# Configuración

Se definirá una clase:

```python
EventBusConfig
```

responsable de encapsular toda la configuración de conexión.

También proporcionará:

```python
EventBusConfig.from_env()
```

---

# Arquitectura interna

La librería quedará organizada aproximadamente como:

```
nova_event_bus/

    event_bus.py

    connection.py

    event.py

    serializer.py

    registry.py

    config.py

    exceptions.py
```

La estructura interna podrá evolucionar siempre que no se modifique la API pública.

---

# Eventos

Todos los eventos publicados en Nova deberán representar hechos del dominio.

No deberán representar:

- llamadas internas
- detalles de implementación
- estados transitorios

Ejemplo correcto:

```
ResponseGeneratedEvent
```

Ejemplo incorrecto:

```
PluginExecutedEvent
```

---

# Primer evento

La primera implementación utilizará:

```
ResponseGeneratedEvent
```

publicado por el Orchestrator inmediatamente antes de devolver la respuesta al llamante.

El evento contendrá como mínimo:

- response
- plugin
- confidence
- timestamp
- correlation_id
- execution_time_ms
- channel
- metadata

---

# Requisitos no funcionales

## RNF-1

La API pública deberá permanecer independiente de NATS.

Los servicios consumidores no deberán importar ninguna clase perteneciente a la librería oficial del broker.

---

## RNF-2

La librería deberá permitir sustituir el broker en futuras versiones sin modificar el código de los servicios consumidores.

---

## RNF-3

La librería deberá mantener una única conexión por proceso.

---

## RNF-4

La librería deberá soportar reconexión automática.

---

## RNF-5

Toda la complejidad relacionada con:

- serialización
- reconexión
- subjects
- configuración
- registro de eventos

deberá permanecer completamente encapsulada.

---

# Criterios de aceptación

La implementación se considerará finalizada cuando sea posible:

- crear un EventBus
- conectarlo al broker
- publicar un evento tipado
- recibir un evento tipado desde otro proceso
- reconstruir automáticamente la clase correspondiente
- mantener la conexión ante pérdidas temporales del broker
- utilizar la librería sin importar directamente ninguna dependencia de NATS

# Anexo A - Propuesta de ADR-018

## Título

ADR-018 - Comunicación Asíncrona Basada en Eventos

---

## Estado

Propuesto

---

## Contexto

La arquitectura de Nova utiliza actualmente dos mecanismos principales de comunicación entre servicios:

- Comunicación síncrona mediante APIs REST.
- Comunicación asíncrona basada en filesystem para determinados procesos persistentes.

La evolución del ecosistema introduce nuevos escenarios donde resulta deseable desacoplar completamente productores y consumidores.

Ejemplos:

- Sensores
- Context Service
- Métricas
- Auditoría
- Historial de conversaciones
- Workflows
- Temporizadores
- Analítica

Mantener estas integraciones mediante llamadas REST produciría un fuerte acoplamiento entre servicios.

---

## Decisión

Nova incorpora un Event Bus como mecanismo estándar para la comunicación basada en eventos.

El Event Bus se utilizará exclusivamente para publicar hechos que ya han ocurrido dentro del dominio.

La implementación inicial utilizará NATS, aunque la arquitectura permanecerá desacoplada mediante la librería `nova-event-bus`.

Los servicios consumidores no dependerán directamente de ninguna tecnología concreta de mensajería.

---

## Tipos de comunicación en Nova

### REST

Utilizar REST cuando:

- sea necesaria una respuesta inmediata;
- exista una relación cliente-servidor;
- el llamador necesite conocer el resultado de la operación.

Ejemplos:

- Obtener la previsión meteorológica.
- Consultar la identidad del usuario.
- Recuperar eventos del calendario.

---

### Event Bus

Utilizar el Event Bus cuando:

- un hecho ya haya ocurrido;
- puedan existir múltiples consumidores;
- el productor no deba conocer quién consume el evento;
- la operación sea fire-and-forget.

Ejemplos:

- ResponseGeneratedEvent
- MicStartedEvent
- CountdownFinishedEvent

---

### Filesystem

Continuará utilizándose para aquellos procesos donde resulte necesaria persistencia temporal mediante archivos.

---

## Consecuencias

### Positivas

- Menor acoplamiento.
- Mayor extensibilidad.
- Incorporación de nuevos consumidores sin modificar productores.
- Mejor separación de responsabilidades.
- Arquitectura preparada para crecimiento horizontal.

### Negativas

- Mayor complejidad arquitectónica.
- Necesidad de definir contratos de eventos.
- Necesidad de gestionar la evolución del modelo de eventos.

---

## Principios

1. Los eventos representan hechos del dominio.
2. Los eventos son inmutables.
3. Los productores desconocen a los consumidores.
4. Los consumidores son independientes entre sí.
5. Publicar un evento nunca implica esperar una respuesta.
6. Los eventos deben ser autocontenidos.
7. La tecnología de mensajería permanece oculta tras `nova-event-bus`.

---

## Ejemplo

Incorrecto

PluginExecutedEvent

Correcto

ResponseGeneratedEvent

El segundo representa un hecho del dominio de Nova y no un detalle de implementación del Orchestrator.

# Skill: event-driven-architecture

## Objetivo

Definir las reglas arquitectónicas para el diseño, publicación y consumo de eventos dentro del ecosistema Nova.

Esta skill deberá aplicarse en cualquier implementación relacionada con el Event Bus.

---

# Regla 1

Los eventos representan hechos.

Nunca representan órdenes.

Correcto

- ResponseGeneratedEvent
- CountdownFinishedEvent
- MicStartedEvent

Incorrecto

- ExecutePluginEvent
- SpeakNowEvent
- PlayAudioEvent

---

# Regla 2

Los eventos describen el dominio.

No describen detalles internos de implementación.

Preferir:

ResponseGeneratedEvent

frente a:

PluginExecutedEvent

---

# Regla 3

Los eventos son inmutables.

Una vez publicados:

- no se modifican;
- no se cancelan;
- no se actualizan.

Si cambia el estado deberá publicarse un nuevo evento.

---

# Regla 4

Los eventos deben ser autocontenidos.

El consumidor debe disponer de toda la información necesaria para comprender el hecho ocurrido.

Evitar eventos que obliguen a realizar consultas adicionales.

---

# Regla 5

Los productores nunca conocen a los consumidores.

El productor publica un evento y continúa su ejecución.

Nunca debe asumir:

- cuántos consumidores existen;
- quién consume;
- si alguien consume.

---

# Regla 6

Los consumidores son independientes.

Cada consumidor procesa el evento de forma autónoma.

El fallo de un consumidor no debe afectar al resto.

---

# Regla 7

Los servicios nunca utilizarán directamente la librería del broker.

Toda comunicación deberá realizarse exclusivamente mediante `nova-event-bus`.

---

# Regla 8

Todos los eventos deberán ser clases tipadas.

No se publicarán diccionarios arbitrarios.

Todos los eventos heredarán de la clase base `Event`.

---

# Regla 9

El subject será responsabilidad exclusiva de la librería.

Los servicios nunca construirán manualmente nombres de subjects.

---

# Regla 10

Toda comunicación basada en eventos deberá ser asíncrona.

Nunca se utilizará el Event Bus cuando el llamador necesite una respuesta inmediata.

En ese caso deberá utilizarse REST.

---

# Filosofía

REST responde preguntas.

El Event Bus comunica hechos.

Los servicios colaboran compartiendo hechos del dominio, nunca mediante el conocimiento directo entre ellos.