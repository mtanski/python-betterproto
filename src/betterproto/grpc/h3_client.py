import asyncio
import contextlib
from collections.abc import AsyncIterator, Collection, Mapping
from typing import Any, Callable, Optional, Protocol, Type, TypeVar, Union, cast

import grpclib.const
import grpclib.exceptions
import grpclib.metadata
from aioquic.h3.connection import H3_ALPN, H3Connection
from aioquic.h3.events import DataReceived, Headers, HeadersReceived
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.connection import NetworkAddress, QuicConnection
from aioquic.quic.events import ConnectionTerminated, HandshakeCompleted, QuicEvent

from .. import Message


T = TypeVar("T", bound=Message)
Value = Union[str, bytes]
MetadataLike = Union[Mapping[str, Value], Collection[tuple[str, Value]]]
GrpcHeaders = tuple[tuple[bytes, bytes], ...]

_GRPC_FRAME_HEADER_SIZE = 5


class PacketTransport(Protocol):
    """QUIC packet transport used by the HTTP/3 gRPC channel.

    Implementations may be a UDP socket, a tunnel, or any other unordered
    datagram path that can carry QUIC packets without inspecting them.
    """

    async def send(self, data: bytes) -> None:
        raise NotImplementedError

    async def recv(self) -> bytes:
        raise NotImplementedError

    async def close(self) -> None:
        raise NotImplementedError


class _DatagramProtocol(asyncio.DatagramProtocol):
    def __init__(self) -> None:
        self.queue: asyncio.Queue[Union[bytes, Exception]] = asyncio.Queue()

    def datagram_received(self, data: bytes, addr: NetworkAddress) -> None:
        self.queue.put_nowait(data)

    def error_received(self, exc: Exception) -> None:
        self.queue.put_nowait(exc)


class UDPPacketTransport:
    """Connected UDP transport for ordinary QUIC/H3 client connections."""

    def __init__(
        self,
        transport: asyncio.DatagramTransport,
        protocol: _DatagramProtocol,
    ) -> None:
        self._transport = transport
        self._protocol = protocol

    @classmethod
    async def connect(cls, host: str, port: int) -> "UDPPacketTransport":
        loop = asyncio.get_running_loop()
        transport, protocol = await loop.create_datagram_endpoint(
            _DatagramProtocol,
            remote_addr=(host, port),
        )
        return cls(
            cast(asyncio.DatagramTransport, transport),
            cast(_DatagramProtocol, protocol),
        )

    async def send(self, data: bytes) -> None:
        self._transport.sendto(data)

    async def recv(self) -> bytes:
        item = await self._protocol.queue.get()
        if isinstance(item, Exception):
            raise ConnectionError("UDP transport reported an error") from item
        return item

    async def close(self) -> None:
        self._transport.close()


def _encode_grpc_message(message: Message) -> bytes:
    payload = bytes(message)
    return b"\x00" + len(payload).to_bytes(4, "big") + payload


def _http_status_to_grpc_status(status: int) -> grpclib.const.Status:
    if status == 400:
        return grpclib.const.Status.INTERNAL
    if status == 401:
        return grpclib.const.Status.UNAUTHENTICATED
    if status == 403:
        return grpclib.const.Status.PERMISSION_DENIED
    if status == 404:
        return grpclib.const.Status.UNIMPLEMENTED
    if status in {429, 502, 503, 504}:
        return grpclib.const.Status.UNAVAILABLE
    return grpclib.const.Status.UNKNOWN


def _header_dict(headers: Headers) -> dict[bytes, bytes]:
    return {key.lower(): value for key, value in headers}


def _parse_grpc_status(
    headers: Headers,
    *,
    http_status: Optional[int],
) -> tuple[grpclib.const.Status, Optional[str]]:
    values = _header_dict(headers)
    raw_status = values.get(b"grpc-status")
    if raw_status is None:
        if http_status is not None and http_status != 200:
            return _http_status_to_grpc_status(http_status), None
        return grpclib.const.Status.UNKNOWN, "missing grpc-status"

    try:
        status = grpclib.const.Status(int(raw_status.decode("ascii")))
    except (ValueError, UnicodeDecodeError) as exc:
        raise grpclib.exceptions.GRPCError(
            grpclib.const.Status.UNKNOWN,
            "invalid grpc-status",
        ) from exc

    raw_message = values.get(b"grpc-message")
    message = (
        grpclib.metadata.decode_grpc_message(raw_message.decode("ascii"))
        if raw_message is not None
        else None
    )
    return status, message


def _normalize_metadata(metadata: Optional[MetadataLike]) -> list[tuple[str, Value]]:
    if metadata is None:
        return []
    if isinstance(metadata, Mapping):
        return list(metadata.items())
    return list(metadata)


def _metadata_headers(metadata: Optional[MetadataLike]) -> list[tuple[bytes, bytes]]:
    headers: list[tuple[bytes, bytes]] = []
    for key, value in _normalize_metadata(metadata):
        lower_key = key.lower()
        if lower_key.startswith(":") or lower_key in {
            "content-type",
            "grpc-timeout",
            "te",
        }:
            raise ValueError(f"reserved gRPC metadata key: {key}")

        if isinstance(value, bytes):
            if not lower_key.endswith("-bin"):
                raise ValueError(f"binary gRPC metadata key must end in -bin: {key}")
            header_value = grpclib.metadata.encode_bin_value(value)
        else:
            header_value = value.encode("ascii")

        headers.append((lower_key.encode("ascii"), header_value))
    return headers


class H3Channel:
    """A grpclib-compatible client channel for gRPC over HTTP/3.

    By default the channel opens a normal UDP-backed QUIC connection to
    ``host:port``. A custom ``packet_transport`` can be supplied to carry the
    same QUIC packets over another datagram substrate, such as a proxy tunnel.
    """

    def __init__(
        self,
        host: str,
        port: int = 443,
        *,
        authority: Optional[str] = None,
        server_name: Optional[str] = None,
        packet_transport: Optional[PacketTransport] = None,
        configuration: Optional[QuicConfiguration] = None,
        keepalive_interval: Optional[float] = None,
        max_datagram_size: int = 1200,
        remote_addr: Optional[NetworkAddress] = None,
    ) -> None:
        self.host = host
        self.port = port
        self.authority = authority or f"{host}:{port}"
        self.server_name = server_name or host
        self._packet_transport = packet_transport
        self._configuration = configuration
        self._keepalive_interval = keepalive_interval
        self._max_datagram_size = max_datagram_size
        self._remote_addr = remote_addr or (host, port)
        self._connection: Optional[_H3ClientConnection] = None
        self._connect_lock = asyncio.Lock()

    async def close(self) -> None:
        connection = self._connection
        self._connection = None
        if connection is not None:
            await connection.close()

    def request(
        self,
        name: str,
        cardinality: grpclib.const.Cardinality,
        request_type: Type[Message],
        reply_type: Type[T],
        *,
        timeout: Optional[float] = None,
        deadline: Optional[grpclib.metadata.Deadline] = None,
        metadata: Optional[MetadataLike] = None,
    ) -> "H3Stream[T]":
        if timeout is not None and deadline is None:
            deadline = grpclib.metadata.Deadline.from_timeout(timeout)
        elif timeout is not None and deadline is not None:
            deadline = min(grpclib.metadata.Deadline.from_timeout(timeout), deadline)

        return H3Stream(
            channel=self,
            route=name,
            reply_type=reply_type,
            metadata=metadata,
            deadline=deadline,
        )

    async def _request_stream(
        self,
        stream: "H3Stream[T]",
        *,
        end_stream: bool,
    ) -> None:
        connection = await self._ensure_connected()
        stream._stream_id = await connection.open_grpc_stream(
            stream=stream,
            route=stream.route,
            authority=self.authority,
            metadata=stream.metadata,
            deadline=stream.deadline,
            end_stream=end_stream,
        )

    async def _send_data(
        self,
        stream_id: int,
        data: bytes,
        *,
        end_stream: bool,
    ) -> None:
        connection = await self._ensure_connected()
        await connection.send_data(stream_id, data, end_stream=end_stream)

    async def _ensure_connected(self) -> "_H3ClientConnection":
        async with self._connect_lock:
            if self._connection is not None and not self._connection.closed:
                return self._connection

            configuration = self._configuration
            if configuration is None:
                configuration = QuicConfiguration(
                    alpn_protocols=H3_ALPN,
                    is_client=True,
                    max_datagram_size=self._max_datagram_size,
                    server_name=self.server_name,
                )
            elif configuration.server_name is None:
                configuration.server_name = self.server_name

            packet_transport = self._packet_transport
            if packet_transport is None:
                packet_transport = await UDPPacketTransport.connect(
                    self.host, self.port
                )

            connection = _H3ClientConnection(
                packet_transport=packet_transport,
                configuration=configuration,
                keepalive_interval=self._keepalive_interval,
                remote_addr=self._remote_addr,
            )
            await connection.connect()
            self._connection = connection
            return connection


class H3Stream(AsyncIterator[T]):
    def __init__(
        self,
        *,
        channel: H3Channel,
        route: str,
        reply_type: Type[T],
        metadata: Optional[MetadataLike],
        deadline: Optional[grpclib.metadata.Deadline],
    ) -> None:
        self.channel = channel
        self.route = route
        self.reply_type = reply_type
        self.metadata = metadata
        self.deadline = deadline
        self._stream_id: Optional[int] = None
        self._request_sent = False
        self._send_ended = False
        self._initial_headers: Optional[GrpcHeaders] = None
        self._http_status: Optional[int] = None
        self._status: Optional[grpclib.const.Status] = None
        self._status_message: Optional[str] = None
        self._response_buffer = bytearray()
        self._messages: asyncio.Queue[Optional[T]] = asyncio.Queue()
        self._on_close: Optional[Callable[["H3Stream[T]"], None]] = None

    async def __aenter__(self) -> "H3Stream[T]":
        return self

    async def __aexit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc: Optional[BaseException],
        tb: Optional[Any],
    ) -> None:
        if exc_type is None:
            await self.wait_closed()

    def __aiter__(self) -> "H3Stream[T]":
        return self

    async def __anext__(self) -> T:
        message = await self.recv_message()
        if message is None:
            raise StopAsyncIteration
        return message

    async def send_request(self) -> None:
        await self._ensure_request_sent(end_stream=False)

    async def send_message(self, message: Message, end: bool = False) -> None:
        await self._ensure_request_sent(end_stream=False)
        stream_id = self._require_stream_id()
        await self.channel._send_data(
            stream_id,
            _encode_grpc_message(message),
            end_stream=end,
        )
        self._send_ended = self._send_ended or end

    async def end(self) -> None:
        if self._send_ended:
            return
        await self._ensure_request_sent(end_stream=False)
        stream_id = self._require_stream_id()
        await self.channel._send_data(stream_id, b"", end_stream=True)
        self._send_ended = True

    async def recv_message(self) -> Optional[T]:
        message = await self._next_message()
        if message is None:
            self._raise_for_status()
        return message

    async def wait_closed(self) -> None:
        while self._status is None:
            message = await self._next_message()
            if message is None:
                break
        self._raise_for_status()

    def handle_headers(self, event: HeadersReceived) -> None:
        headers = tuple(event.headers)
        if self._initial_headers is None:
            self._initial_headers = headers
            self._http_status = self._parse_http_status(headers)
            self._validate_initial_headers(headers)
        else:
            self._finish_with_headers(headers)

        if event.stream_ended and self._status is None:
            self._finish_with_headers(headers)

    def handle_data(self, event: DataReceived) -> None:
        if event.data:
            self._response_buffer.extend(event.data)
            self._consume_response_buffer()
        if event.stream_ended and self._status is None:
            self._finish_with_headers([])

    async def _ensure_request_sent(self, *, end_stream: bool) -> None:
        if self._request_sent:
            return
        await self.channel._request_stream(self, end_stream=end_stream)
        self._request_sent = True
        self._send_ended = self._send_ended or end_stream

    def _require_stream_id(self) -> int:
        if self._stream_id is None:
            raise RuntimeError("request stream is not open")
        return self._stream_id

    async def _next_message(self) -> Optional[T]:
        if self.deadline is None:
            return await self._messages.get()
        if not self._messages.empty():
            return self._messages.get_nowait()

        timeout = self.deadline.time_remaining()
        if timeout <= 0:
            self._finish_with_deadline_exceeded()
            self._raise_for_status()

        try:
            return await asyncio.wait_for(self._messages.get(), timeout=timeout)
        except asyncio.TimeoutError:
            self._finish_with_deadline_exceeded()
            self._raise_for_status()
            raise

    def _finish_with_deadline_exceeded(self) -> None:
        self._finish_with_error(
            grpclib.const.Status.DEADLINE_EXCEEDED,
            "deadline exceeded",
        )

    def _consume_response_buffer(self) -> None:
        while len(self._response_buffer) >= _GRPC_FRAME_HEADER_SIZE:
            compressed = self._response_buffer[0]
            length = int.from_bytes(self._response_buffer[1:5], "big")
            frame_size = _GRPC_FRAME_HEADER_SIZE + length
            if len(self._response_buffer) < frame_size:
                return

            if compressed:
                self._finish_with_error(
                    grpclib.const.Status.UNIMPLEMENTED,
                    "compressed gRPC messages are not supported",
                )
                return

            payload = bytes(self._response_buffer[_GRPC_FRAME_HEADER_SIZE:frame_size])
            del self._response_buffer[:frame_size]
            self._messages.put_nowait(self.reply_type().parse(payload))

    def _finish_with_headers(self, headers: Headers) -> None:
        status, message = _parse_grpc_status(headers, http_status=self._http_status)
        self._finish_with_error(status, message)

    def _finish_with_error(
        self,
        status: grpclib.const.Status,
        message: Optional[str],
    ) -> None:
        if self._status is not None:
            return
        self._status = status
        self._status_message = message
        self._messages.put_nowait(None)
        if self._on_close is not None:
            self._on_close(self)

    def _raise_for_status(self) -> None:
        status = self._status
        if status is None:
            return
        if status is not grpclib.const.Status.OK:
            raise grpclib.exceptions.GRPCError(status, self._status_message)

    @staticmethod
    def _parse_http_status(headers: GrpcHeaders) -> Optional[int]:
        values = _header_dict(list(headers))
        raw_status = values.get(b":status")
        if raw_status is None:
            return None
        try:
            return int(raw_status.decode("ascii"))
        except (ValueError, UnicodeDecodeError) as exc:
            raise grpclib.exceptions.GRPCError(
                grpclib.const.Status.UNKNOWN,
                "invalid HTTP status",
            ) from exc

    def _validate_initial_headers(self, headers: GrpcHeaders) -> None:
        if self._http_status is not None and self._http_status != 200:
            return

        values = _header_dict(list(headers))
        content_type = values.get(b"content-type", b"")
        if not content_type.startswith(b"application/grpc"):
            self._finish_with_error(
                grpclib.const.Status.UNKNOWN,
                "missing or invalid gRPC content-type",
            )


class _H3ClientConnection:
    def __init__(
        self,
        *,
        packet_transport: PacketTransport,
        configuration: QuicConfiguration,
        keepalive_interval: Optional[float],
        remote_addr: NetworkAddress,
    ) -> None:
        self._loop = asyncio.get_running_loop()
        self._packet_transport = packet_transport
        self._quic = QuicConnection(configuration=configuration)
        self._h3 = H3Connection(self._quic)
        self._keepalive_interval = keepalive_interval
        self._remote_addr = remote_addr
        self._streams: dict[int, H3Stream[Any]] = {}
        self._connected = asyncio.Event()
        self._closed = asyncio.Event()
        self._timer_wakeup = asyncio.Event()
        self._ping_uid = 0
        self._receive_task: Optional[asyncio.Task[None]] = None
        self._timer_task: Optional[asyncio.Task[None]] = None
        self._keepalive_task: Optional[asyncio.Task[None]] = None
        self._connect_error: Optional[Exception] = None

    @property
    def closed(self) -> bool:
        return self._closed.is_set()

    async def connect(self) -> None:
        self._receive_task = self._loop.create_task(self._receive_loop())
        self._timer_task = self._loop.create_task(self._timer_loop())
        if self._keepalive_interval is not None and self._keepalive_interval > 0:
            self._keepalive_task = self._loop.create_task(self._keepalive_loop())
        self._quic.connect(self._remote_addr, now=self._loop.time())
        await self._transmit()
        await self._connected.wait()
        if self._connect_error is not None:
            raise self._connect_error

    async def close(self) -> None:
        if not self._closed.is_set():
            self._quic.close()
            await self._transmit()
        self._closed.set()
        await self._close_packet_transport()
        await self._cancel_and_wait_tasks()

    async def open_grpc_stream(
        self,
        *,
        stream: H3Stream[Any],
        route: str,
        authority: str,
        metadata: Optional[MetadataLike],
        deadline: Optional[grpclib.metadata.Deadline],
        end_stream: bool,
    ) -> int:
        stream_id = self._quic.get_next_available_stream_id()
        stream._stream_id = stream_id
        stream._on_close = self._remove_stream
        self._streams[stream_id] = stream
        self._h3.send_headers(
            stream_id,
            self._request_headers(
                route=route,
                authority=authority,
                metadata=metadata,
                deadline=deadline,
            ),
            end_stream=end_stream,
        )
        await self._transmit()
        return stream_id

    async def send_data(self, stream_id: int, data: bytes, *, end_stream: bool) -> None:
        self._h3.send_data(stream_id, data, end_stream=end_stream)
        await self._transmit()

    async def _receive_loop(self) -> None:
        failure: Optional[Exception] = None
        try:
            while not self._closed.is_set():
                data = await self._packet_transport.recv()
                self._quic.receive_datagram(
                    data, self._remote_addr, now=self._loop.time()
                )
                self._process_events()
                await self._transmit()
        except Exception as exc:
            failure = exc
            self._mark_connection_failed(exc)
        finally:
            if failure is not None or self._closed.is_set():
                await self._close_packet_transport()
                self._cancel_background_tasks()

    async def _timer_loop(self) -> None:
        while not self._closed.is_set():
            self._timer_wakeup.clear()
            timer_at = self._quic.get_timer()
            if timer_at is None:
                await self._timer_wakeup.wait()
                continue

            delay = max(0, timer_at - self._loop.time())
            try:
                await asyncio.wait_for(self._timer_wakeup.wait(), delay)
                continue
            except asyncio.TimeoutError:
                self._quic.handle_timer(now=self._loop.time())
                self._process_events()
                await self._transmit()

    async def _keepalive_loop(self) -> None:
        assert self._keepalive_interval is not None
        while not self._closed.is_set():
            await asyncio.sleep(self._keepalive_interval)
            if self._closed.is_set() or not self._connected.is_set():
                continue
            self._quic.send_ping(self._ping_uid)
            self._ping_uid += 1
            await self._transmit()

    def _process_events(self) -> None:
        event = self._quic.next_event()
        while event is not None:
            self._handle_quic_event(event)
            event = self._quic.next_event()

    def _handle_quic_event(self, event: QuicEvent) -> None:
        if isinstance(event, HandshakeCompleted):
            self._connected.set()
        elif isinstance(event, ConnectionTerminated):
            exc = ConnectionError(event.reason_phrase or "QUIC connection terminated")
            if not self._connected.is_set():
                self._connect_error = exc
                self._connected.set()
            self._closed.set()
            self._fail_streams(exc)

        for h3_event in self._h3.handle_event(event):
            stream = self._streams.get(h3_event.stream_id)
            if stream is None:
                continue
            if isinstance(h3_event, HeadersReceived):
                stream.handle_headers(h3_event)
            elif isinstance(h3_event, DataReceived):
                stream.handle_data(h3_event)

    async def _transmit(self) -> None:
        for data, _addr in self._quic.datagrams_to_send(now=self._loop.time()):
            await self._packet_transport.send(data)
        self._timer_wakeup.set()

    def _fail_streams(self, exc: Exception) -> None:
        for stream in list(self._streams.values()):
            if stream._status is None:
                stream._finish_with_error(grpclib.const.Status.UNAVAILABLE, str(exc))
        self._streams.clear()

    def _mark_connection_failed(self, exc: Exception) -> None:
        if not self._connected.is_set():
            self._connect_error = exc
            self._connected.set()
        self._fail_streams(exc)
        self._closed.set()

    def _remove_stream(self, stream: H3Stream[Any]) -> None:
        stream_id = stream._stream_id
        if stream_id is not None and self._streams.get(stream_id) is stream:
            del self._streams[stream_id]

    async def _close_packet_transport(self) -> None:
        with contextlib.suppress(Exception):
            await self._packet_transport.close()

    def _cancel_background_tasks(self) -> None:
        current_task = asyncio.current_task()
        for task in (self._timer_task, self._keepalive_task):
            if task is not None and task is not current_task:
                task.cancel()

    async def _cancel_and_wait_tasks(self) -> None:
        current_task = asyncio.current_task()
        for task in (self._receive_task, self._timer_task, self._keepalive_task):
            if task is not None and task is not current_task:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

    @staticmethod
    def _request_headers(
        *,
        route: str,
        authority: str,
        metadata: Optional[MetadataLike],
        deadline: Optional[grpclib.metadata.Deadline],
    ) -> Headers:
        headers: Headers = [
            (b":method", b"POST"),
            (b":scheme", b"https"),
            (b":authority", authority.encode("ascii")),
            (b":path", route.encode("ascii")),
            (b"content-type", b"application/grpc"),
            (b"te", b"trailers"),
            (b"user-agent", b"betterproto-h3"),
        ]
        if deadline is not None:
            headers.append(
                (
                    b"grpc-timeout",
                    grpclib.metadata.encode_timeout(deadline.time_remaining()).encode(
                        "ascii"
                    ),
                )
            )
        headers.extend(_metadata_headers(metadata))
        return headers
