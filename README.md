# nova-event-bus

Librería común de abstracción de mensajería basada en eventos para el ecosistema Nova-2.

## Objetivo y Posicionamiento Arquitectónico

`nova-event-bus` actúa como una capa de abstracción unificada de mensajería para los microservicios del ecosistema Nova-2 que residen en contenedores Docker (como `orchestrator`, `calendar-service`, `identity-service`, etc.).

Su propósito es desacoplar el código fuente de los microservicios del dominio de la tecnología concreta del broker de mensajería utilizado (NATS en la versión 1.0.0). Esto asegura la portabilidad y facilita futuras migraciones a otros brokers (como RabbitMQ, Kafka o Redis Streams) sin impactar la lógica de negocio de los clientes.

> [!NOTE]
> La comunicación con los daemons nativos instalados en el host (`mic-daemon`, `speaker-watchdog`) continúa utilizando de manera exclusiva el filesystem-bus (ADR-001/ADR-006) para garantizar el aislamiento físico del hardware de audio.

## Instalación Local

Para desarrollo local, puedes clonar el repositorio e instalar la librería y sus dependencias en tu entorno virtual:

```bash
pip install -r requirements.txt
pip install -e .
```

## Ejemplo de Uso

### 1. Definición y Registro de un Evento Tipado

Los eventos son clases fuertemente tipadas que heredan de `Event` y son decoradas con `@event` indicando el subject asociado:

```python
from dataclasses import dataclass
from nova_event_bus import Event, event

@event("identity.user.created")
@dataclass
class UserCreatedEvent(Event):
    user_id: str
    username: str
    email: str
```

### 2. Publicación de Eventos

```python
import asyncio
from nova_event_bus import EventBus

async def main():
    # Inicializa el cliente (carga la configuración desde las variables de entorno)
    bus = EventBus()
    
    # Conecta al broker de mensajería
    await bus.connect()
    
    # Publica un evento tipado
    evt = UserCreatedEvent(user_id="usr_123", username="jdoe", email="jdoe@example.com")
    await bus.publish(evt)
    
    # Desconecta
    await bus.disconnect()

if __name__ == "__main__":
    asyncio.run(main())
```

### 3. Suscripción y Consumo de Eventos

El callback de suscripción debe ser asíncrono y recibirá una instancia reconstruida y tipada del evento.

```python
import asyncio
from nova_event_bus import EventBus

async def handle_user_created(evt: UserCreatedEvent):
    print(f"Usuario creado detectado: {evt.username} ({evt.email})")

async def main():
    bus = EventBus()
    await bus.connect()
    
    # Suscripción pasándole la clase del evento y el callback asíncrono
    sub_id = await bus.subscribe(UserCreatedEvent, handle_user_created)
    print(f"Suscripción realizada con ID: {sub_id}")
    
    # Espera para recibir mensajes
    await asyncio.sleep(10)
    
    # Desuscripción y desconexión
    await bus.unsubscribe(sub_id)
    await bus.disconnect()

if __name__ == "__main__":
    asyncio.run(main())
```
