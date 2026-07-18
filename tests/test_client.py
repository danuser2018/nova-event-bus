import pytest
import json
import asyncio
from unittest.mock import AsyncMock, MagicMock, patch, ANY
from typing import Any
from dataclasses import dataclass
from nova_event_bus import (
    EventBus,
    Event,
    event,
    EventBusConfig,
    EventBusConnectionError,
    EventBusPayloadError,
    EventBusRegistryError,
    EventBusError
)

@event("test.client.event")
@dataclass
class ClientTestEvent(Event):
    user_id: str
    action: str

@pytest.mark.asyncio
async def test_connect_default():
    # Mock the internal NatsClient
    with patch("nova_event_bus.client.NatsClient") as MockNatsClient:
        mock_client_instance = MockNatsClient.return_value
        mock_client_instance.connect = AsyncMock()
        
        bus = EventBus()
        await bus.connect()
        
        mock_client_instance.connect.assert_called_once_with(
            servers=["nats://nats:4222"],
            connect_timeout=5,
            reconnect_time_wait=2,
            max_reconnect_attempts=-1,
            allow_reconnect=True,
            disconnected_cb=ANY,
            reconnected_cb=ANY
        )

@pytest.mark.asyncio
async def test_connect_with_config():
    config = EventBusConfig(
        nats_url="nats://localhost:4222",
        connection_timeout=10,
        reconnect_time_wait=5,
        max_reconnect_attempts=3
    )
    with patch("nova_event_bus.client.NatsClient") as MockNatsClient:
        mock_client_instance = MockNatsClient.return_value
        mock_client_instance.connect = AsyncMock()
        
        bus = EventBus(config)
        await bus.connect()
        
        mock_client_instance.connect.assert_called_once_with(
            servers=["nats://localhost:4222"],
            connect_timeout=10,
            reconnect_time_wait=5,
            max_reconnect_attempts=3,
            allow_reconnect=True,
            disconnected_cb=ANY,
            reconnected_cb=ANY
        )

@pytest.mark.asyncio
async def test_connect_callbacks():
    with patch("nova_event_bus.client.NatsClient") as MockNatsClient, \
         patch("nova_event_bus.client.logger") as mock_logger:
        mock_client_instance = MockNatsClient.return_value
        mock_client_instance.connect = AsyncMock()
        
        bus = EventBus()
        await bus.connect()
        
        mock_client_instance.connect.assert_called_once()
        args, kwargs = mock_client_instance.connect.call_args
        
        disconnected_cb = kwargs.get("disconnected_cb")
        reconnected_cb = kwargs.get("reconnected_cb")
        
        assert callable(disconnected_cb)
        assert callable(reconnected_cb)
        
        # Test executing them
        await disconnected_cb()
        mock_logger.warning.assert_called_once_with("Connection to NATS broker was lost")
        
        await reconnected_cb()
        mock_logger.info.assert_called_once_with("Connection to NATS broker was restored")

@pytest.mark.asyncio
async def test_connect_failure():
    with patch("nova_event_bus.client.NatsClient") as MockNatsClient:
        mock_client_instance = MockNatsClient.return_value
        mock_client_instance.connect = AsyncMock(side_effect=Exception("Connection refused"))
        
        bus = EventBus()
        with pytest.raises(EventBusConnectionError) as excinfo:
            await bus.connect()
        assert "Failed to connect to NATS server" in str(excinfo.value)

@pytest.mark.asyncio
async def test_disconnect():
    with patch("nova_event_bus.client.NatsClient") as MockNatsClient:
        mock_client_instance = MockNatsClient.return_value
        mock_client_instance.close = AsyncMock()
        
        bus = EventBus()
        await bus.disconnect()
        mock_client_instance.close.assert_called_once()

@pytest.mark.asyncio
async def test_publish_success():
    with patch("nova_event_bus.client.NatsClient") as MockNatsClient:
        mock_client_instance = MockNatsClient.return_value
        mock_client_instance.is_connected = True
        mock_client_instance.connect = AsyncMock()
        mock_client_instance.publish = AsyncMock()
        
        bus = EventBus()
        await bus.connect()
        
        evt = ClientTestEvent(user_id="usr_99", action="update")
        await bus.publish(evt)
        
        # Verify serialized payload
        expected_payload = {
            "type": "ClientTestEvent",
            "payload": {"user_id": "usr_99", "action": "update"}
        }
        
        # publish was called
        mock_client_instance.publish.assert_called_once()
        args, kwargs = mock_client_instance.publish.call_args
        assert args[0] == "test.client.event"
        assert json.loads(args[1].decode("utf-8")) == expected_payload

@pytest.mark.asyncio
async def test_publish_not_connected():
    with patch("nova_event_bus.client.NatsClient") as MockNatsClient:
        mock_client_instance = MockNatsClient.return_value
        mock_client_instance.is_connected = False
        
        bus = EventBus()
        evt = ClientTestEvent(user_id="usr_99", action="update")
        with pytest.raises(EventBusConnectionError) as excinfo:
            await bus.publish(evt)
        assert "not connected" in str(excinfo.value)

@pytest.mark.asyncio
async def test_publish_unregistered_event():
    with patch("nova_event_bus.client.NatsClient") as MockNatsClient:
        mock_client_instance = MockNatsClient.return_value
        mock_client_instance.is_connected = True
        
        bus = EventBus()
        @dataclass
        class UnregisteredEvent(Event):
            pass
            
        evt = UnregisteredEvent()
        with pytest.raises(EventBusRegistryError) as excinfo:
            await bus.publish(evt)
        assert "is not registered" in str(excinfo.value)

@pytest.mark.asyncio
async def test_publish_serialization_failure():
    with patch("nova_event_bus.client.NatsClient") as MockNatsClient:
        mock_client_instance = MockNatsClient.return_value
        mock_client_instance.is_connected = True
        
        bus = EventBus()
        @event("test.non_serializable")
        @dataclass
        class NonSerializableEvent(Event):
            data: Any
            
        # Try to publish with non-serializable object
        evt = NonSerializableEvent(data=object())
        with pytest.raises(EventBusPayloadError) as excinfo:
            await bus.publish(evt)
        assert "serialization failed" in str(excinfo.value)

@pytest.mark.asyncio
async def test_subscribe_and_callback():
    with patch("nova_event_bus.client.NatsClient") as MockNatsClient:
        mock_client_instance = MockNatsClient.return_value
        mock_client_instance.is_connected = True
        mock_client_instance.connect = AsyncMock()
        mock_client_instance.subscribe = AsyncMock()
        
        bus = EventBus()
        callback_called = asyncio.Event()
        received_evt = None
        
        async def callback(evt):
            nonlocal received_evt
            received_evt = evt
            callback_called.set()
            
        await bus.connect()
        sub_id = await bus.subscribe(ClientTestEvent, callback)
        
        assert sub_id is not None
        mock_client_instance.subscribe.assert_called_once()
        
        # Extract the handler function registered to NATS client
        args, kwargs = mock_client_instance.subscribe.call_args
        nats_handler = kwargs.get("cb") or args[1]
        
        # Simulate receiving a message
        msg_mock = MagicMock()
        msg_mock.data = json.dumps({
            "type": "ClientTestEvent",
            "payload": {"user_id": "usr_99", "action": "update"}
        }).encode("utf-8")
        
        # Call the handler
        await nats_handler(msg_mock)
        
        # Wait for callback execution
        await asyncio.wait_for(callback_called.wait(), timeout=1.0)
        assert received_evt is not None
        assert received_evt.user_id == "usr_99"
        assert received_evt.action == "update"
        assert isinstance(received_evt, ClientTestEvent)

@pytest.mark.asyncio
async def test_unsubscribe_success():
    with patch("nova_event_bus.client.NatsClient") as MockNatsClient:
        mock_client_instance = MockNatsClient.return_value
        mock_client_instance.is_connected = True
        mock_client_instance.connect = AsyncMock()
        mock_sub = AsyncMock()
        mock_client_instance.subscribe = AsyncMock(return_value=mock_sub)
        
        bus = EventBus()
        async def dummy_callback(evt):
            pass
            
        await bus.connect()
        sub_id = await bus.subscribe(ClientTestEvent, dummy_callback)
        
        await bus.unsubscribe(sub_id)
        mock_sub.unsubscribe.assert_called_once()
        
        # Verify it raises if trying to unsubscribe again
        with pytest.raises(EventBusError) as excinfo:
            await bus.unsubscribe(sub_id)
        assert "does not exist" in str(excinfo.value)
