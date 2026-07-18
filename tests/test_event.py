import pytest
from dataclasses import dataclass
from nova_event_bus.event import (
    Event,
    event,
    get_subject_for_event,
    get_event_class_for_subject
)

def test_event_decorator_valid():
    @event("test.subject.valid")
    @dataclass
    class ValidTestEvent(Event):
        name: str
        value: int

    # Assert registration works
    assert get_subject_for_event(ValidTestEvent) == "test.subject.valid"
    assert get_event_class_for_subject("test.subject.valid") == ValidTestEvent

def test_event_decorator_invalid():
    # Decorator should raise TypeError if target class does not inherit from Event
    with pytest.raises(TypeError):
        @event("test.subject.invalid")
        @dataclass
        class InvalidTestEvent:  # No inheritance from Event
            name: str

def test_unregistered_event_class():
    @dataclass
    class UnregisteredEvent(Event):
        pass

    with pytest.raises(ValueError) as excinfo:
        get_subject_for_event(UnregisteredEvent)
    assert "is not registered" in str(excinfo.value)

def test_unregistered_subject():
    with pytest.raises(ValueError) as excinfo:
        get_event_class_for_subject("non.existent.subject")
    assert "is not registered" in str(excinfo.value)
