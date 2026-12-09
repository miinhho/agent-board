from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from threading import Lock
from typing import Generic, TypeVar

import grpc
from google.protobuf.duration_pb2 import Duration
from google.protobuf.timestamp_pb2 import Timestamp


@dataclass(frozen=True)
class RoleOptions:
    """Override selected settings for one role; None inherits the application default."""

    target: str | None = None
    token: str | None = field(default=None, repr=False)
    insecure: bool | None = None
    credentials: grpc.ChannelCredentials | None = field(default=None, repr=False)
    root_certificates: bytes | None = None
    timeout: float | None = None


@dataclass(frozen=True)
class _Connection:
    target: str
    token: str = field(repr=False)
    insecure: bool
    credentials: grpc.ChannelCredentials | None
    root_certificates: bytes | None

    def __post_init__(self) -> None:
        if not self.token:
            raise ValueError("empty Agent Board token")
        if self.insecure and (
            self.credentials is not None or self.root_certificates is not None
        ):
            raise ValueError("cannot configure TLS trust with insecure transport")
        if self.credentials is not None and self.root_certificates is not None:
            raise ValueError("choose TLS credentials or root certificates, not both")

    def override(self, options: RoleOptions) -> "_Connection":
        tls_override = (
            options.credentials is not None or options.root_certificates is not None
        )
        trust_override = tls_override or options.insecure is True
        return _Connection(
            self.target if options.target is None else options.target,
            self.token if options.token is None else options.token,
            (False if tls_override else self.insecure)
            if options.insecure is None
            else options.insecure,
            options.credentials if trust_override else self.credentials,
            options.root_certificates if trust_override else self.root_certificates,
        )

    def open(self) -> grpc.Channel:
        if self.insecure:
            return grpc.insecure_channel(self.target)
        credentials = self.credentials
        if credentials is None:
            credentials = grpc.ssl_channel_credentials(self.root_certificates)
        return grpc.secure_channel(self.target, credentials)


class _Channels:
    def __init__(self, namespace: str) -> None:
        self._namespace = namespace
        self._lock = Lock()
        self._channels: dict[_Connection, grpc.Channel] | None = {}

    @property
    def namespace(self) -> str:
        return self._namespace

    def get(self, connection: _Connection) -> grpc.Channel:
        with self._lock:
            if self._channels is None:
                raise RuntimeError("AgentBoard is closed")
            channel = self._channels.get(connection)
            if channel is None:
                channel = connection.open()
                self._channels[connection] = channel
            return channel

    def close(self) -> None:
        with self._lock:
            channels, self._channels = self._channels, None
        if channels is not None:
            for channel in channels.values():
                channel.close()


_Stub = TypeVar("_Stub")


class _Role(Generic[_Stub]):
    def __init__(
        self,
        channels: _Channels,
        connection: _Connection,
        timeout: float | None,
        stub: Callable[[grpc.Channel], _Stub],
    ) -> None:
        self._channels = channels
        self._connection = connection
        self._stub = stub
        self.metadata = (("authorization", f"Bearer {connection.token}"),)
        self.timeout = timeout
        self._bound: _Stub | None = None

    @property
    def namespace(self) -> str:
        return self._channels.namespace

    def with_token(self, token: str) -> "_Role[_Stub]":
        return _Role(
            self._channels,
            replace(self._connection, token=token),
            self.timeout,
            self._stub,
        )

    @property
    def rpc(self) -> _Stub:
        channel = self._channels.get(self._connection)
        if self._bound is None:
            self._bound = self._stub(channel)
        return self._bound


@dataclass(frozen=True)
class Instant:
    """UTC timestamp with wire-level nanosecond precision."""

    seconds: int
    nanos: int = 0

    def to_datetime(self) -> datetime:
        """Return an aware UTC datetime, truncating sub-microsecond precision."""
        return datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(
            seconds=self.seconds, microseconds=self.nanos // 1000
        )


def _instant(value: Timestamp) -> Instant:
    return Instant(value.seconds, value.nanos)


def _duration(value: timedelta | None) -> Duration | None:
    if value is None:
        return None
    result = Duration()
    result.FromTimedelta(value)
    return result
