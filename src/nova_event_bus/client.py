import json
import logging
import uuid
from typing import Any, Callable, Awaitable, Dict, Type, Optional
from dataclasses import asdict
from datetime import datetime, date
import dataclasses
import typing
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
    def __init__(self, config: Optional[EventBusConfig] = None) -> None:
        self._client: NatsClient = NatsClient()
        self._config: Optional[EventBusConfig] = config
        self._subscriptions: Dict[str, Any] = {}  # Maps subscription IDs to NATS subscription objects
        self._callbacks: Dict[str, Callable[[Any], Awaitable[None]]] = {} # Maps sub_id to callback

    async def connect(self, config: Optional[EventBusConfig] = None) -> None:
        if config is None:
            config = self._config or EventBusConfig.from_env()
            
        async def disconnected_cb():
            logger.warning("Connection to NATS broker was lost")

        async def reconnected_cb():
            logger.info("Connection to NATS broker was restored")

        try:
            # We enforce auto_reconnect=True by default and configure reconnection parameters
            await self._client.connect(
                servers=[config.nats_url],
                connect_timeout=config.connection_timeout,
                reconnect_time_wait=config.reconnect_time_wait,
                max_reconnect_attempts=config.max_reconnect_attempts,
                allow_reconnect=True,
                disconnected_cb=disconnected_cb,
                reconnected_cb=reconnected_cb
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
            def json_serial(obj):
                if isinstance(obj, (datetime, date)):
                    return obj.isoformat()
                raise TypeError(f"Type {type(obj)} not serializable")
            serialized_payload = json.dumps(event_data, default=json_serial).encode("utf-8")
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
                
                # Convert string fields back to datetime/date objects if the dataclass fields expect them
                if dataclasses.is_dataclass(expected_class):
                    for field in dataclasses.fields(expected_class):
                        field_name = field.name
                        if field_name in payload:
                            field_value = payload[field_name]
                            if isinstance(field_value, str):
                                type_hint = field.type
                                target_type = None
                                if type_hint is datetime:
                                    target_type = datetime
                                elif type_hint is date:
                                    target_type = date
                                else:
                                    origin = getattr(type_hint, "__origin__", None)
                                    if origin is typing.Union:
                                        for arg in getattr(type_hint, "__args__", []):
                                            if arg is datetime:
                                                target_type = datetime
                                                break
                                            elif arg is date:
                                                target_type = date
                                                break
                                    elif type(type_hint).__name__ == "UnionType":
                                        for arg in getattr(type_hint, "__args__", []):
                                            if arg is datetime:
                                                target_type = datetime
                                                break
                                            elif arg is date:
                                                target_type = date
                                                break
                                
                                if target_type is datetime:
                                    try:
                                        val_str = field_value
                                        if val_str.endswith("Z"):
                                            val_str = val_str[:-1] + "+00:00"
                                        payload[field_name] = datetime.fromisoformat(val_str)
                                    except ValueError:
                                        pass
                                elif target_type is date:
                                    try:
                                        payload[field_name] = date.fromisoformat(field_value)
                                    except ValueError:
                                        pass
                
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
            raise EventBusError(f"Subscription ID '{subscription_id}' does not exist")
        
        try:
            sub = self._subscriptions.pop(subscription_id)
            self._callbacks.pop(subscription_id, None)
            await sub.unsubscribe()
        except Exception as e:
            raise EventBusConnectionError(f"Failed to unsubscribe: {subscription_id}") from e
