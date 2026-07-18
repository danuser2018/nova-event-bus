# Documento de Refinamiento: Primera Implementación de nova-event-bus

- **Documento de Origen**: [first_implementation.md](file:///home/danuser2018/workspace/nova-event-bus/doc/features/first_implementation.md)
- **Estado**: Refinado / Listo para revisión de DoR

---
## 1. Resumen y Contexto de Negocio

El ecosistema Nova-2 requiere un mecanismo de comunicación asíncrona de alto rendimiento que desacople los servicios que corren en Docker (como `orchestrator`, `calendar-service`, `identity-service`, etc.) sin introducir un acoplamiento directo a un broker de mensajería específico. Tras la adopción de NATS (ADR-017) como message broker, se decide construir la librería **nova-event-bus** (`nova-event-bus`).

El objetivo principal de esta librería es actuar como una capa de abstracción unificada de mensajería basada en eventos del dominio. A diferencia de un pub/sub genérico y de bajo nivel, la librería impone una arquitectura guiada por eventos tipados (`Event`). Al importar esta librería, los servicios podrán emitir (`publish`) y suscribirse (`subscribe`) a clases de eventos concretas de forma transparente. Esto facilitará enormemente la mantenibilidad y garantizará la portabilidad del código, permitiendo cambiar el motor subyacente (por ejemplo, a RabbitMQ, Apache Kafka o Redis Streams) en el futuro sin modificar la lógica de negocio de los servicios clientes.

Esta librería es puramente de software (Python) y se distribuirá como un paquete reutilizable para el resto de microservicios de la red Docker. Se mantiene el filesystem-bus (ADR-001/ADR-006) en paralelo de forma exclusiva para interactuar con los daemons que residen directamente en el host (como `mic-daemon` y `speaker-watchdog`) para garantizar el aislamiento físico y de hardware.

---

## 2. Análisis de Servicios e Impacto

| Servicio | Tipo de Cambio | Descripción del Impacto |
| :--- | :--- | :--- |
| `nova-event-bus` | **[NEW]** | Implementación inicial de la librería: estructura de empaquetado Python, interfaces abstractas (`EventBusInterface`), clase de configuración `EventBusConfig`, clase base `Event`, decorador `@event`, cliente NATS (`NatsEventBus`), gestión de excepciones, suite de pruebas unitarias, documentación inicial (`README.md`) y workflow de GitHub Actions para CI. |
| Otros servicios de Nova | **Ninguno** | En esta fase inicial, la librería sólo se define y testea de forma aislada. Su integración en otros servicios de dominio (como `orchestrator` u `identity-service`) se planificará en fases posteriores. |

---

## 3. Especificación de Comportamiento (Criterios de Aceptación)

### Escenario 1: Publicación exitosa de eventos tipados
```gherkin
Scenario: Publish typed event successfully
  Given that the EventBus is connected to NATS broker at "nats://localhost:4222" using EventBusConfig
  And a custom event class "UserIdentityUpdatedEvent" inheriting from "Event" is registered with subject "user.identity.updated"
  When the client calls publish() with an instance of "UserIdentityUpdatedEvent" containing payload {"user_id": "usr_99", "action": "update"}
  Then the EventBus must serialize the event to JSON with format {"type": "UserIdentityUpdatedEvent", "payload": {"user_id": "usr_99", "action": "update"}}
  And publish the message to NATS broker under the registered subject "user.identity.updated"
```

### Escenario 2: Suscripción y recepción de eventos tipados
```gherkin
Scenario: Subscribe and receive typed events
  Given that the EventBus is connected to NATS broker
  And a custom event class "CalendarEventCreatedEvent" inheriting from "Event" is registered with subject "calendar.event.created"
  And a subscription is registered for event class "CalendarEventCreatedEvent" with a callback function
  When another client publishes a serialized JSON event on NATS subject "calendar.event.created" with {"type": "CalendarEventCreatedEvent", "payload": {"event_id": "cal_101"}}
  Then the EventBus must intercept the NATS message
  And deserialize the JSON payload
  And reconstruct the instance of "CalendarEventCreatedEvent" using the payload {"event_id": "cal_101"}
  And invoke the registered callback function passing the reconstructed event instance
```

### Escenario 3: Reconexión automática ante caídas del broker
```gherkin
Scenario: Automatic client reconnection on broker failure
  Given that the EventBus is actively connected to NATS broker
  And has active subscriptions registered for event types
  When the connection to NATS broker is lost (raising an EventBusConnectionError)
  Then the EventBus must log the connection loss
  And attempt to reconnect automatically using backoff retries based on EventBusConfig
  When the connection to NATS broker is restored
  Then the EventBus must restore all previously registered active subscriptions for event classes
  And resume event listening without requiring client re-subscription
```

### Escenario 4: Fallo de serialización en el evento
```gherkin
Scenario: Serialization failure on invalid event structure
  Given that the EventBus is connected to NATS broker
  And a custom event class "TestEvent" inheriting from "Event" is registered with subject "test.topic"
  When the client calls publish() with an instance of "TestEvent" containing non-serializable data (e.g. a Python object reference)
  Then the EventBus must raise an EventBusPayloadError
  And the message must NOT be published to the broker
```

### Escenario 5: Intento de publicación de evento no registrado
```gherkin
Scenario: Publish event without registration
  Given that the EventBus is connected to NATS broker
  And a custom event class "UnregisteredEvent" inheriting from "Event" has NOT been decorated or registered
  When the client calls publish() with an instance of "UnregisteredEvent"
  Then the EventBus must raise an EventBusRegistryError
```

---

## 4. Diseño Técnico y Contratos

### Estructura de Directorios (English)

```text
nova-event-bus/
├── README.md                    # Project documentation (Spanish)
├── CONTRIBUTING.md              # AI-assisted dev & git workflow rules (Spanish)
├── CHANGELOG.md                 # Keep a Changelog (Spanish)
├── LICENSE                      # MIT License
├── pyproject.toml               # Package build configuration & dependencies
├── requirements.txt             # Direct production dependencies (nats-py)
├── .gitignore                   # Git exclusion rules
│
├── .github/
│   └── workflows/
│       └── pr-tests.yml         # GitHub Actions CI workflow for pull requests
│
├── doc/
│   ├── features/
│   │   └── first_implementation.md # Original feature document
│   └── refinements/
│       └── first_implementation_refinement.md # This refinement document
│
├── src/
│   └── nova_event_bus/
│       ├── __init__.py          # Exports EventBusInterface, NatsEventBus, Event, event, EventBusConfig, and exceptions
│       ├── exceptions.py        # Library-specific custom exceptions
│       ├── interface.py         # Abstract base class (ABC) interface definition
│       ├── config.py            # Configuration class loading variables from environment
│       ├── event.py             # Event base class and @event registration decorator
│       └── client.py            # NATS concrete implementation wrapper
│
└── tests/
    ├── __init__.py
    ├── test_client.py           # Unit tests for NatsEventBus using mock clients
    ├── test_interface.py        # Interface compliance and API signature tests
    └── test_event.py            # Event decorator, base class and registry tests
```

### Contratos Lógicos de Clases y Métodos (English)

#### Excepciones Personalizadas (`src/nova_event_bus/exceptions.py`):
```python
class EventBusError(Exception):
    """Base exception for all event bus library errors."""
    pass

class EventBusConnectionError(EventBusError):
    """Raised when connection to the message broker fails or is lost."""
    pass

class EventBusPayloadError(EventBusError):
    """Raised when the message payload is invalid or cannot be serialized/deserialized."""
    pass

class EventBusRegistryError(EventBusError):
    """Raised when an event class is not registered or its mapping cannot be resolved."""
    pass
```

#### Clase de Configuración (`src/nova_event_bus/config.py`):
```python
from typing import Optional

class EventBusConfig:
    def __init__(
        self,
        nats_url: str = "nats://nats:4222",
        connection_timeout: int = 5,
        reconnect_time_wait: int = 2,
        max_reconnect_attempts: int = -1,
    ) -> None:
        self.nats_url = nats_url
        self.connection_timeout = connection_timeout
        self.reconnect_time_wait = reconnect_time_wait
        self.max_reconnect_attempts = max_reconnect_attempts

    @classmethod
    def from_env(cls) -> "EventBusConfig":
        import os
        return cls(
            nats_url=os.getenv("NATS_URL", "nats://nats:4222"),
            connection_timeout=int(os.getenv("NATS_CONNECTION_TIMEOUT", "5")),
            reconnect_time_wait=int(os.getenv("NATS_RECONNECT_TIME", "2")),
            max_reconnect_attempts=int(os.getenv("NATS_MAX_RECONNECTS", "-1")),
        )
```

#### Clase Base y Registro de Eventos (`src/nova_event_bus/event.py`):
```python
from dataclasses import dataclass
from typing import Any, Type, Dict, Callable

@dataclass
class Event:
    """Base class for all domain events."""
    pass

# Internal registry mapping subjects to Event classes and vice versa
_subject_to_event_class: Dict[str, Type[Event]] = {}
_event_class_to_subject: Dict[Type[Event], str] = {}

def event(subject: str) -> Callable[[Type[Event]], Type[Event]]:
    """Decorator to register a custom Event class associated with a NATS subject."""
    def decorator(cls: Type[Event]) -> Type[Event]:
        if not issubclass(cls, Event):
            raise TypeError(f"Class {cls.__name__} must inherit from Event to be decorated.")
        _subject_to_event_class[subject] = cls
        _event_class_to_subject[cls] = subject
        return cls
    return decorator

def get_subject_for_event(event_class: Type[Event]) -> str:
    """Retrieves the NATS subject associated with an Event class."""
    if event_class not in _event_class_to_subject:
        raise ValueError(f"Event class {event_class.__name__} is not registered. Use @event(subject).")
    return _event_class_to_subject[event_class]

def get_event_class_for_subject(subject: str) -> Type[Event]:
    """Retrieves the Event class associated with a NATS subject."""
    if subject not in _subject_to_event_class:
        raise ValueError(f"Subject '{subject}' is not registered to any Event class.")
    return _subject_to_event_class[subject]
```

#### Interfaz Base Abstracta (`src/nova_event_bus/interface.py`):
```python
from abc import ABC, abstractmethod
from typing import Any, Callable, Awaitable, Type, Optional
from nova_event_bus.config import EventBusConfig
from nova_event_bus.event import Event

class EventBusInterface(ABC):
    @abstractmethod
    async def connect(self, config: Optional[EventBusConfig] = None) -> None:
        """
        Establishes a connection to the message broker.
        
        Args:
            config: Optional EventBusConfig instance. If None, it is loaded from environment.
            
        Raises:
            EventBusConnectionError: If connection cannot be established.
        """
        pass

    @abstractmethod
    async def disconnect(self) -> None:
        """
        Closes the connection to the message broker.
        """
        pass

    @abstractmethod
    async def publish(self, event: Event) -> None:
        """
        Publishes a typed event to its registered subject.
        
        Args:
            event: An instance of Event.
            
        Raises:
            EventBusPayloadError: If the event cannot be serialized to JSON.
            EventBusRegistryError: If the event class is not registered with @event.
            EventBusConnectionError: If client is not connected.
        """
        pass

    @abstractmethod
    async def subscribe(self, event_class: Type[Event], callback: Callable[[Any], Awaitable[None]]) -> str:
        """
        Subscribes to an event type and registers a callback.
        
        Args:
            event_class: The Event subclass to subscribe to.
            callback: Async function to process the received Event instance.
            
        Returns:
            A unique subscription identifier (string) to manage lifecycle.
            
        Raises:
            EventBusRegistryError: If the event class is not registered.
            EventBusConnectionError: If client is not connected.
        """
        pass

    @abstractmethod
    async def unsubscribe(self, subscription_id: str) -> None:
        """
        Cancels an active subscription by its identifier.
        
        Args:
            subscription_id: Unique subscription ID returned by subscribe().
            
        Raises:
            EventBusError: If subscription is invalid or not found.
            EventBusConnectionError: If client is not connected.
        """
        pass
```

#### Implementación NATS (`src/nova_event_bus/client.py`):
```python
import json
import logging
import uuid
from typing import Any, Callable, Awaitable, Dict, Type, Optional
from dataclasses import asdict
from nats.aio.client import Client as NatsClient
from nova_event_bus.interface import EventBusInterface
from nova_event_bus.config import EventBusConfig
from nova_event_bus.event import Event, get_subject_for_event, get_event_class_for_subject
from nova_event_bus.exceptions import (
    EventBusConnectionError,
    EventBusPayloadError,
    EventBusRegistryError,
    EventBusError
)

logger = logging.getLogger("nova_event_bus")

class NatsEventBus(EventBusInterface):
    def __init__(self) -> None:
        self._client: NatsClient = NatsClient()
        self._subscriptions: Dict[str, Any] = {}  # Maps subscription IDs to NATS subscription objects
        self._callbacks: Dict[str, Callable[[Any], Awaitable[None]]] = {} # Maps sub_id to callback

    async def connect(self, config: Optional[EventBusConfig] = None) -> None:
        if config is None:
            config = EventBusConfig.from_env()
            
        try:
            # We enforce auto_reconnect=True by default and configure reconnection parameters
            await self._client.connect(
                servers=[config.nats_url],
                connect_timeout=config.connection_timeout,
                reconnect_time_wait=config.reconnect_time_wait,
                max_reconnect_attempts=config.max_reconnect_attempts,
                allow_reconnect=True
            )
        except Exception as e:
            raise EventBusConnectionError(f"Failed to connect to NATS server: {config.nats_url}") from e

    async def disconnect(self) -> None:
        await self._client.close()

    async def publish(self, event: Event) -> None:
        if not self._client.is_connected:
            raise EventBusConnectionError("Client is not connected to NATS broker")
        
        event_class = type(event)
        try:
            subject = get_subject_for_event(event_class)
        except ValueError as e:
            raise EventBusRegistryError(str(e)) from e

        try:
            event_data = {
                "type": event_class.__name__,
                "payload": asdict(event)
            }
            serialized_payload = json.dumps(event_data).encode("utf-8")
        except (TypeError, OverflowError) as e:
            raise EventBusPayloadError(f"Payload serialization failed for: {event}") from e
        
        try:
            await self._client.publish(subject, serialized_payload)
        except Exception as e:
            raise EventBusConnectionError(f"Failed to publish message to subject: {subject}") from e

    async def subscribe(self, event_class: Type[Event], callback: Callable[[Any], Awaitable[None]]) -> str:
        if not self._client.is_connected:
            raise EventBusConnectionError("Client is not connected to NATS broker")
        
        try:
            subject = get_subject_for_event(event_class)
        except ValueError as e:
            raise EventBusRegistryError(str(e)) from e
        
        async def nats_handler(msg: Any) -> None:
            try:
                data = json.loads(msg.data.decode("utf-8"))
                event_type_name = data.get("type")
                payload = data.get("payload", {})
                
                expected_class = get_event_class_for_subject(subject)
                if event_type_name != expected_class.__name__:
                    logger.warning(f"Received event type '{event_type_name}' does not match registered class '{expected_class.__name__}' on subject '{subject}'")
                    return
                
                event_instance = expected_class(**payload)
            except Exception as e:
                logger.error(f"Failed to decode or reconstruct event on subject {subject}: {e}")
                return
            
            try:
                await callback(event_instance)
            except Exception as e:
                logger.error(f"Error executing callback for subject {subject}: {e}")

        try:
            sub = await self._client.subscribe(subject, cb=nats_handler)
            subscription_id = str(uuid.uuid4())
            self._subscriptions[subscription_id] = sub
            self._callbacks[subscription_id] = callback
            return subscription_id
        except Exception as e:
            raise EventBusConnectionError(f"Failed to subscribe to subject: {subject}") from e

    async def unsubscribe(self, subscription_id: str) -> None:
        if not self._client.is_connected:
            raise EventBusConnectionError("Client is not connected to NATS broker")
        if subscription_id not in self._subscriptions:
            raise EventBusPayloadError(f"Subscription ID '{subscription_id}' does not exist")
        
        try:
            sub = self._subscriptions.pop(subscription_id)
            self._callbacks.pop(subscription_id, None)
            await sub.unsubscribe()
        except Exception as e:
            raise EventBusConnectionError(f"Failed to unsubscribe: {subscription_id}") from e
```

---

## 5. Casos de Borde y Manejo de Errores

1.  **Fallo de Conexión Inicial (NATS Caído)**:
    - Si el broker NATS no está disponible cuando se invoca `connect()`, se capturará la excepción interna de `nats-py` y se elevará `EventBusConnectionError`. El servicio importador decidirá si reintentar de forma manual o terminar la ejecución.
2.  **Desconexiones Intermedias y Auto-reconexión**:
    - `nats-py` soporta auto-reconexión por defecto. La librería configura `allow_reconnect=True`. En caso de reconexión exitosa, las suscripciones previas registradas en NATS se vuelven a registrar de forma nativa por el cliente interno de NATS, garantizando que el servicio cliente siga recibiendo mensajes en los callbacks previamente vinculados.
3.  **Serialización de Datos Corruptos**:
    - Si se pasa un evento que contiene tipos de datos no serializables en JSON (como bytes raw, conjuntos u objetos de clase no estructurados), `asdict()` o `json.dumps` lanzará una excepción que será envuelta en `EventBusPayloadError`, deteniendo la emisión antes de enviar basura al bus de eventos.
4.  **Deserialización de Eventos Recibidos Corruptos**:
    - Si llega un mensaje corrupto (no JSON válido) o que no se corresponde con la estructura y tipo de evento esperado registrado para ese subject, la función interna `nats_handler` registrará una advertencia/error en el logger (`logger.warning`/`logger.error`) e ignorará el mensaje, evitando que el hilo de escucha falle catastróficamente.
5.  **Excepciones en los Callbacks del Cliente**:
    - Si la función callback inyectada por el servicio cliente lanza una excepción durante el procesamiento de un evento, `nats_handler` la captura, registra el error y continúa procesando futuros eventos de forma segura.
6.  **Uso de Clases No Registradas**:
    - Si se intenta publicar o suscribir a una clase que no hereda de `Event` o que carece del decorador `@event` (por lo que no existe mapeo en el registro), la librería lanzará inmediatamente `EventBusRegistryError`.

---

## 6. Estrategia de Testing

-   **Tests Unitarios de Interfaz y Registro (`tests/test_interface.py` & `tests/test_event.py`)**:
    - Comprobar que `NatsEventBus` hereda correctamente de `EventBusInterface` y cumple con la firma de todos sus métodos abstractos.
    - Probar el decorador `@event` y validar que levanta `TypeError` si la clase decorada no hereda de `Event`.
    - Probar las funciones del registro interno (`get_subject_for_event` y `get_event_class_for_subject`), asegurando que levantan excepciones adecuadas ante clases o subjects no registrados.
-   **Tests Unitarios con Mocks (`tests/test_client.py`)**:
    - Utilizar mocks de `nats.aio.client.Client` para probar de manera aislada que `connect`, `disconnect`, `publish`, `subscribe` y `unsubscribe` llaman a los métodos correctos del driver subyacente de NATS.
    - Probar que se eleva `EventBusConnectionError` cuando el mock de NATS falla en la conexión o publicación.
    - Probar que `EventBusPayloadError` es lanzado cuando se intenta publicar un evento con valores no serializables.
    - Simular la llegada de un mensaje llamando directamente al callback de NATS inyectado en `subscribe` y comprobar que se deserializa y reconstruye correctamente la instancia del evento tipado, invocando el callback del usuario final.
    - Probar que la desuscripción utilizando UUIDs gestionados internamente funciona y elimina correctamente el callback del registro.
-   **Integración Continua (CI)**:
    - Creación de una GitHub Action `.github/workflows/pr-tests.yml` que en cada PR:
        1. Inicialice un entorno Python (versión 3.10 o superior).
        2. Instale dependencias del proyecto (`requirements.txt`) y de desarrollo (`pytest`, `pytest-asyncio`).
        3. Ejecute `pytest tests/` e informe sobre el estado de salida.

---

## 7. Plan de Implementación

-   `[ ]` **Tarea 1: Estructura de Proyecto y Configuración**
    - Crear la estructura de directorios y el fichero `pyproject.toml` indicando el empaquetado moderno mediante `setuptools` o `flit`.
    - Crear `requirements.txt` indicando la dependencia de `nats-py>=2.7.0` y dependencias de testing (`pytest>=8.0.0`, `pytest-asyncio>=0.23.0`).
-   `[ ]` **Tarea 2: Documentación del README.md inicial**
    - Redactar un `README.md` completo en castellano explicando:
        - Objetivo de la librería y su posicionamiento arquitectónico.
        - Instrucciones de instalación local.
        - Ejemplo de uso completo de publicación y suscripción asíncrona mediante clases `Event` y el decorador `@event`.
-   `[ ]` **Tarea 3: Implementación de Excepciones, Configuración y Registro Base**
    - Desarrollar `src/nova_event_bus/exceptions.py`.
    - Desarrollar `src/nova_event_bus/config.py` con el cargador de variables de entorno.
    - Desarrollar `src/nova_event_bus/event.py` que declare `Event`, el decorador `@event` y las funciones del registro.
    - Desarrollar `src/nova_event_bus/interface.py` con las definiciones abstractas que utilizan tipado fuerte.
-   `[ ]` **Tarea 4: Implementación del Cliente NatsEventBus**
    - Desarrollar `src/nova_event_bus/client.py` encapsulando la librería `nats-py` y aplicando la serialización JSON estructurada, el registro de eventos, auto-reconexión a partir de la configuración, control de errores y generación de UUIDs para suscripciones.
    - Exponer las clases clave en `src/nova_event_bus/__init__.py`.
-   `[ ]` **Tarea 5: Implementación de Pruebas Unitarias**
    - Crear `tests/test_interface.py`, `tests/test_event.py` y `tests/test_client.py` con mock de NATS.
    - Ejecutar los tests de manera local y verificar su correcto funcionamiento con `pytest`.
-   `[ ]` **Tarea 6: Automatización de Pruebas en PRs (GitHub Action)**
    - Crear `.github/workflows/pr-tests.yml` configurando la instalación automática y ejecución de la suite en runners Ubuntu.
-   `[ ]` **Tarea 7: Registro en Changelog**
    - Actualizar `CHANGELOG.md` del repositorio `nova-event-bus` añadiendo la versión inicial y los elementos correspondientes en `[Sin publicar]`.
-   `[ ]` **Tarea 8: Registro de ADR-018**
    - Crear el archivo `adr-018-libreria-nova-event-bus.md` en `home-assistant/docs/adr/` justificando formalmente la decisión de diseño de comunicación basada en eventos fuertemente tipados.
-   `[ ]` **Tarea 9: Creación de la Skill transversal "event-driven-architecture"**
    - Crear la skill en `home-assistant/.agent/skills/transversal/event-driven-architecture/SKILL.md` documentando las directrices de diseño de eventos, inmutabilidad, el uso de la librería `nova-event-bus` y el decorador `@event`.
-   `[ ]` **Tarea 10: Actualización de la Documentación Global en home-assistant**
    - Revisar e incorporar el plano de mensajería asíncrona mediante el Event Bus en `home-assistant/docs/architecture.md` y `home-assistant/docs/services.md` para reflejar el diseño establecido por el ADR-018.
-   `[ ]` **Tarea 11: Sincronización y Actualización de Referencias de Skills**
    - Revisar y actualizar las skills existentes (`service-responsibilities`, `communication-patterns`, y `development-workflow`) para añadir referencias al nuevo ADR-018 y a la skill transversal `event-driven-architecture`.

---

## Anexo A: Propuesta de ADR-018

### ADR-018: Creación de la Librería de Abstracción nova-event-bus para Comunicaciones Asíncronas Basadas en Eventos Tipados

- **Fecha**: 17-07-2026
- **Estado**: Propuesto
- **Contexto**:
  Tras la aceptación de ADR-017, el message broker NATS se ha integrado en la infraestructura de contenedores de Docker. Diversos servicios requerirán intercambiar eventos de forma asíncrona de manera eficiente. Sin embargo, acoplar directamente el código fuente de los microservicios de dominio (como `calendar-service`, `identity-service`, etc.) a la API de la librería `nats-py` introduce una dependencia muy rígida. Si en el futuro se requiriera escalar la infraestructura a un broker de mensajería diferente, el esfuerzo de reescritura de los servicios sería muy elevado. Además, permitir el envío de payloads arbitrarios (e.g. diccionarios genéricos) y la construcción manual de subjects por parte de los desarrolladores debilita la consistencia y la seguridad del contrato de mensajería del ecosistema.

- **Decisión**:
  1. Desarrollar una librería cliente unificada en Python llamada `nova-event-bus`.
  2. Todos los microservicios de dominio desarrollados en Python que requieran comunicarse asíncronamente a través del message broker deberán importar esta librería de manera exclusiva, prohibiendo la importación directa y el uso directo de `nats-py`.
  3. La librería definirá una interfaz abstracta (`EventBusInterface`), una clase base de eventos (`Event`) y un decorador de registro (`@event`).
  4. Los consumidores interactuarán estrictamente mediante clases tipadas que heredan de `Event` e instancias de las mismas. La librería resolverá de forma opaca el subject (utilizando el metadato del decorador) y la serialización JSON structured.
  5. En el futuro, si se decide migrar de message broker, se desarrollará una nueva clase concreta (ej: `KafkaEventBus`) dentro de esta misma librería, requiriendo únicamente cambiar la inyección o inicialización en el punto de entrada de los servicios, sin alterar la lógica de negocio ni las llamadas a `publish` y `subscribe`.
  6. Coexistencia: El filesystem-bus basado en archivos JSON (ADR-001/006) seguirá operando en exclusiva para la comunicación con los daemons nativos instalados directamente en el host (como `mic-daemon` y `speaker-watchdog`), asegurando el aislamiento del hardware.

- **Alternativas consideradas**:
  - **Uso directo de nats-py**: Enfoque rechazado, ya que provocaría vendor lock-in a NATS y dificultaría futuras migraciones.
  - **Uso de diccionarios planos y subjects manuales**: Rechazado, ya que debilita el contrato de diseño, aumenta la probabilidad de bugs y no garantiza la consistencia de esquemas de datos del dominio entre servicios.

- **Consecuencias**:
  - **Desacoplamiento**: Mayor portabilidad de la lógica de negocio frente a cambios de infraestructura.
  - **Robustez y consistencia**: Se impone un contrato tipado fuerte que impide el envío de esquemas aleatorios o incorrectos en el bus.
  - **Estandarización**: Un único punto donde gestionar reconexiones automáticas, logs de fallos de mensajería, carga de variables de entorno y serialización JSON.

---

## Anexo B: Propuesta de Skill (event-driven-architecture)

### event-driven-architecture

#### Objetivo
Garantizar el uso uniforme, consistente y fuertemente tipado de la comunicación asíncrona basada en eventos en el ecosistema Nova-2, protegiendo a los servicios de dependencias específicas de brokers y de esquemas de datos inconsistentes.

#### Cuándo aplicar esta skill
- Al implementar flujos de publicación o suscripción a eventos en cualquier microservicio de dominio basado en Python.

#### Responsabilidades
Integración de la librería `nova-event-bus`, definición de eventos que heredan de `Event`, tópicos en decorador `@event` e inyección de callbacks asíncronos tipados.

#### Invariantes (Leyes — 🔴 Críticas — Hard Constraints)
- **Prohibición de importación directa de nats-py**: Ningún microservicio de dominio puede importar `nats` o `nats.aio.client` de forma directa en su código. Toda interacción con el broker debe realizarse a través de `nova-event-bus`.
- **Modelado obligatorio mediante Event tipados**: Todos los mensajes que se publiquen o consuman a través del bus deben ser instancias de subclases de `Event`. Se prohíbe explícitamente el envío de diccionarios arbitrarios o payloads no serializables en JSON estándar.
- **Asociación al ciclo de vida del servicio**: La conexión (`connect`) y desconexión (`disconnect`) del event bus deben vincularse de forma explícita al arranque y parada de la aplicación (por ejemplo, mediante los hooks de startup/shutdown en frameworks como FastAPI o sockets de daemons).

#### Reglas (Procedimientos — 🟡 Recomendadas — Soft Constraints)
- **Nomenclatura estructurada de subjects**: Los subjects registrados mediante el decorador `@event` deben escribirse en inglés y seguir una estructura jerárquica de puntos: `service.domain.event` (ej. `identity.user.created` o `calendar.event.updated`).
- **Control y captura en callbacks**: Las funciones callback de suscripción deben ser asíncronas (`async def`) y manejar de forma interna cualquier excepción de negocio que ocurra durante el procesamiento para evitar interrumpir el bucle de eventos del EventBus.

#### Buenas prácticas (Recomendaciones — 🟢 Opcionales)
- Ejemplo básico de uso en un servicio:
```python
from dataclasses import dataclass
from nova_event_bus import NatsEventBus, Event, event

# 1. Definición del evento tipado
@event("identity.user.created")
@dataclass
class UserCreatedEvent(Event):
    user_id: str
    username: str
    email: str

event_bus = NatsEventBus()

async def handle_user_created(evt: UserCreatedEvent):
    # El callback recibe una instancia tipada de la clase del evento
    print(f"New user created: {evt.username} ({evt.user_id})")

async def start_service():
    # Inicialización del bus al arrancar el servicio (carga configuración desde env)
    await event_bus.connect()
    
    # Registro de suscripción tipada
    await event_bus.subscribe(UserCreatedEvent, handle_user_created)

async def publish_sample_event():
    # Publicación de evento tipado
    new_user_evt = UserCreatedEvent(user_id="usr_123", username="jdoe", email="jdoe@example.com")
    await event_bus.publish(new_user_evt)

async def stop_service():
    await event_bus.disconnect()
```

#### Antipatrones (Errores conocidos)
- ❌ Publicar diccionarios de datos planos directamente sin envolverlos en una clase `Event` decorada.
- ❌ Crear subjects de forma dinámica concatenando variables en la llamada a `publish` en lugar de declararlos estáticamente en el decorador `@event`.
- ❌ No capturar excepciones dentro del callback, delegando el control de flujo al bucle interno de mensajería.

