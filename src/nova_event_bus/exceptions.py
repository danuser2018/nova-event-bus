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
