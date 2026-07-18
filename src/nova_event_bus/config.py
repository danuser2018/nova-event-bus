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
