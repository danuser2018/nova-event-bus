import inspect
from nova_event_bus.interface import EventBusInterface
from nova_event_bus.client import NatsEventBus
from nova_event_bus import EventBus

def test_inheritance():
    assert issubclass(NatsEventBus, EventBusInterface)
    assert issubclass(EventBus, EventBusInterface)

def test_interface_methods():
    # Verify that all abstract methods from the interface are implemented
    interface_methods = [name for name, _ in inspect.getmembers(EventBusInterface, predicate=inspect.isfunction)]
    client_methods = [name for name, _ in inspect.getmembers(NatsEventBus, predicate=inspect.isfunction)]
    
    for method in interface_methods:
        assert method in client_methods, f"Method {method} from EventBusInterface is not implemented in NatsEventBus"
