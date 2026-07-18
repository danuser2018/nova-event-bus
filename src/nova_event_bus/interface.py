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
