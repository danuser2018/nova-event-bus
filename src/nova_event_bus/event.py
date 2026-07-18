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
        # Handle the case where someone passes a non-class or something that does not inherit from Event
        if not isinstance(cls, type) or not issubclass(cls, Event):
            raise TypeError(f"Class {cls.__name__ if hasattr(cls, '__name__') else cls} must inherit from Event to be decorated.")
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
