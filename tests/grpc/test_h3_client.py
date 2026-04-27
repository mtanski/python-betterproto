import asyncio
from dataclasses import dataclass
from unittest.mock import AsyncMock

import betterproto
import grpclib.const
import grpclib.exceptions
import grpclib.metadata
import pytest
from aioquic.h3.events import DataReceived, HeadersReceived
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.events import ConnectionTerminated

from betterproto.grpc import h3_client
from betterproto.grpc.h3_client import H3Stream, _H3ClientConnection


@dataclass(eq=False, repr=False)
class EchoRequest(betterproto.Message):
    value: str = betterproto.string_field(1)


@dataclass(eq=False, repr=False)
class EchoResponse(betterproto.Message):
    value: str = betterproto.string_field(1)


def _grpc_frame(message: betterproto.Message) -> bytes:
    payload = bytes(message)
    return b"\x00" + len(payload).to_bytes(4, "big") + payload


class FakeChannel:
    def __init__(self) -> None:
        self.opened: list[bool] = []
        self.sent_data: list[tuple[int, bytes, bool]] = []

    async def _request_stream(self, stream: H3Stream, *, end_stream: bool) -> None:
        self.opened.append(end_stream)
        stream._stream_id = 4

    async def _send_data(
        self,
        stream_id: int,
        data: bytes,
        *,
        end_stream: bool,
    ) -> None:
        self.sent_data.append((stream_id, data, end_stream))


class FakeConnection:
    instances: list["FakeConnection"] = []

    def __init__(
        self,
        *,
        packet_transport,
        configuration,
        keepalive_interval,
        remote_addr,
    ) -> None:
        self.packet_transport = packet_transport
        self.configuration = configuration
        self.keepalive_interval = keepalive_interval
        self.remote_addr = remote_addr
        self.closed = False
        self.connected = False
        self.instances.append(self)

    async def connect(self) -> None:
        self.connected = True


class FakeDatagramTransport:
    def sendto(self, data: bytes) -> None:
        pass

    def close(self) -> None:
        pass


class FakePacketTransport:
    def __init__(self) -> None:
        self.sent: list[bytes] = []
        self.closed = False

    async def send(self, data: bytes) -> None:
        self.sent.append(data)

    async def recv(self) -> bytes:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    async def close(self) -> None:
        self.closed = True


class FailingPacketTransport(FakePacketTransport):
    async def recv(self) -> bytes:
        raise ConnectionError("packet path failed")


def _h3_connection(packet_transport) -> _H3ClientConnection:
    return _H3ClientConnection(
        packet_transport=packet_transport,
        configuration=QuicConfiguration(
            alpn_protocols=["h3"],
            is_client=True,
            server_name="service.example",
        ),
        keepalive_interval=None,
        remote_addr=("service.example", 443),
    )


def _prime_quic_path(connection: _H3ClientConnection) -> None:
    connection._quic.connect(
        ("service.example", 443),
        now=asyncio.get_running_loop().time(),
    )


@pytest.mark.asyncio
async def test_h3_stream_decodes_data_and_ok_trailers() -> None:
    stream = H3Stream(
        channel=FakeChannel(),
        route="/test.Echo/Echo",
        reply_type=EchoResponse,
        metadata=None,
        deadline=None,
    )

    stream.handle_headers(
        HeadersReceived(
            headers=[
                (b":status", b"200"),
                (b"content-type", b"application/grpc"),
            ],
            stream_id=4,
            stream_ended=False,
        )
    )
    stream.handle_data(
        DataReceived(
            data=_grpc_frame(EchoResponse(value="ok")),
            stream_id=4,
            stream_ended=False,
        )
    )
    stream.handle_headers(
        HeadersReceived(
            headers=[(b"grpc-status", b"0")],
            stream_id=4,
            stream_ended=True,
        )
    )

    assert await stream.recv_message() == EchoResponse(value="ok")
    assert await stream.recv_message() is None


@pytest.mark.asyncio
async def test_udp_packet_transport_uses_host_port_remote_addr(monkeypatch) -> None:
    class FakeLoop:
        def __init__(self) -> None:
            self.remote_addr = None

        async def create_datagram_endpoint(self, protocol_factory, *, remote_addr):
            self.remote_addr = remote_addr
            return FakeDatagramTransport(), protocol_factory()

    loop = FakeLoop()
    monkeypatch.setattr(h3_client.asyncio, "get_running_loop", lambda: loop)

    await h3_client.UDPPacketTransport.connect("127.0.0.1", 50056)

    assert loop.remote_addr == ("127.0.0.1", 50056)


@pytest.mark.asyncio
async def test_h3_stream_raises_grpc_status_from_trailers() -> None:
    stream = H3Stream(
        channel=FakeChannel(),
        route="/test.Echo/Echo",
        reply_type=EchoResponse,
        metadata=None,
        deadline=None,
    )

    stream.handle_headers(
        HeadersReceived(
            headers=[
                (b":status", b"200"),
                (b"content-type", b"application/grpc"),
            ],
            stream_id=4,
            stream_ended=False,
        )
    )
    stream.handle_headers(
        HeadersReceived(
            headers=[
                (b"grpc-status", b"16"),
                (b"grpc-message", b"auth%20required"),
            ],
            stream_id=4,
            stream_ended=True,
        )
    )

    with pytest.raises(grpclib.exceptions.GRPCError) as error:
        await stream.recv_message()
    assert error.value.status is grpclib.const.Status.UNAUTHENTICATED
    assert error.value.message == "auth required"


@pytest.mark.asyncio
async def test_h3_stream_recv_message_enforces_deadline() -> None:
    stream = H3Stream(
        channel=FakeChannel(),
        route="/test.Echo/Echo",
        reply_type=EchoResponse,
        metadata=None,
        deadline=grpclib.metadata.Deadline.from_timeout(0.01),
    )

    with pytest.raises(grpclib.exceptions.GRPCError) as error:
        await stream.recv_message()

    assert error.value.status is grpclib.const.Status.DEADLINE_EXCEEDED
    assert error.value.message == "deadline exceeded"


@pytest.mark.asyncio
async def test_h3_stream_wait_closed_enforces_deadline_and_closes_stream() -> None:
    stream = H3Stream(
        channel=FakeChannel(),
        route="/test.Echo/Echo",
        reply_type=EchoResponse,
        metadata=None,
        deadline=grpclib.metadata.Deadline.from_timeout(0.01),
    )
    closed_streams = []
    stream._on_close = closed_streams.append

    with pytest.raises(grpclib.exceptions.GRPCError) as error:
        await stream.wait_closed()

    assert error.value.status is grpclib.const.Status.DEADLINE_EXCEEDED
    assert error.value.message == "deadline exceeded"
    assert closed_streams == [stream]


@pytest.mark.asyncio
async def test_h3_stream_sends_standard_grpc_frame() -> None:
    channel = FakeChannel()
    stream = H3Stream(
        channel=channel,
        route="/test.Echo/Echo",
        reply_type=EchoResponse,
        metadata=None,
        deadline=None,
    )

    await stream.send_message(EchoRequest(value="hello"), end=True)

    assert channel.opened == [False]
    assert channel.sent_data == [
        (4, _grpc_frame(EchoRequest(value="hello")), True),
    ]


def test_h3_request_headers_preserve_metadata_and_deadline() -> None:
    deadline = grpclib.metadata.Deadline.from_timeout(5)

    headers = _H3ClientConnection._request_headers(
        route="/test.Echo/Echo",
        authority="service.example",
        metadata={
            "custom-metadata": "value",
            "trace-bin": b"\x01\x02",
        },
        deadline=deadline,
    )

    assert (b":method", b"POST") in headers
    assert (b":scheme", b"https") in headers
    assert (b":authority", b"service.example") in headers
    assert (b":path", b"/test.Echo/Echo") in headers
    assert (b"content-type", b"application/grpc") in headers
    assert (b"custom-metadata", b"value") in headers
    assert (b"trace-bin", grpclib.metadata.encode_bin_value(b"\x01\x02")) in headers
    assert any(key == b"grpc-timeout" for key, _value in headers)


@pytest.mark.asyncio
async def test_h3_channel_opens_default_udp_transport(monkeypatch) -> None:
    packet_transport = object()
    connect = AsyncMock(return_value=packet_transport)
    monkeypatch.setattr(h3_client.UDPPacketTransport, "connect", connect)
    monkeypatch.setattr(h3_client, "_H3ClientConnection", FakeConnection)
    FakeConnection.instances = []

    channel = h3_client.H3Channel("service.example", 8443)

    connection = await channel._ensure_connected()

    connect.assert_awaited_once_with("service.example", 8443)
    assert connection is FakeConnection.instances[0]
    assert connection.packet_transport is packet_transport
    assert connection.keepalive_interval is None
    assert connection.remote_addr == ("service.example", 8443)
    assert connection.connected


@pytest.mark.asyncio
async def test_h3_channel_accepts_custom_packet_transport(monkeypatch) -> None:
    packet_transport = object()
    connect = AsyncMock()
    monkeypatch.setattr(h3_client.UDPPacketTransport, "connect", connect)
    monkeypatch.setattr(h3_client, "_H3ClientConnection", FakeConnection)
    FakeConnection.instances = []

    channel = h3_client.H3Channel(
        "service.example",
        packet_transport=packet_transport,
        keepalive_interval=5.0,
        remote_addr=("proxy.local", 443),
    )

    connection = await channel._ensure_connected()

    connect.assert_not_awaited()
    assert connection is FakeConnection.instances[0]
    assert connection.packet_transport is packet_transport
    assert connection.keepalive_interval == 5.0
    assert connection.remote_addr == ("proxy.local", 443)
    assert connection.connected


@pytest.mark.asyncio
async def test_h3_connection_recv_failure_unblocks_connect() -> None:
    transport = FailingPacketTransport()
    connection = _h3_connection(transport)

    with pytest.raises(ConnectionError, match="packet path failed"):
        await asyncio.wait_for(connection.connect(), timeout=1)

    assert transport.closed
    assert connection.closed


@pytest.mark.asyncio
async def test_h3_connection_termination_before_handshake_unblocks_connect() -> None:
    transport = FakePacketTransport()
    connection = _h3_connection(transport)

    connect_task = asyncio.create_task(connection.connect())
    await asyncio.sleep(0)
    connection._handle_quic_event(
        ConnectionTerminated(error_code=0, frame_type=0, reason_phrase="closed")
    )

    with pytest.raises(ConnectionError, match="closed"):
        await asyncio.wait_for(connect_task, timeout=1)

    await connection.close()
    assert transport.closed


@pytest.mark.asyncio
async def test_h3_connection_removes_stream_after_ok_trailers() -> None:
    transport = FakePacketTransport()
    connection = _h3_connection(transport)
    _prime_quic_path(connection)
    stream = H3Stream(
        channel=FakeChannel(),
        route="/test.Echo/Echo",
        reply_type=EchoResponse,
        metadata=None,
        deadline=None,
    )

    stream_id = await connection.open_grpc_stream(
        stream=stream,
        route="/test.Echo/Echo",
        authority="service.example",
        metadata=None,
        deadline=None,
        end_stream=True,
    )
    assert connection._streams[stream_id] is stream

    stream.handle_headers(
        HeadersReceived(
            headers=[
                (b":status", b"200"),
                (b"content-type", b"application/grpc"),
            ],
            stream_id=stream_id,
            stream_ended=False,
        )
    )
    stream.handle_headers(
        HeadersReceived(
            headers=[(b"grpc-status", b"0")],
            stream_id=stream_id,
            stream_ended=True,
        )
    )

    assert stream_id not in connection._streams


@pytest.mark.asyncio
async def test_h3_connection_removes_stream_after_connection_failure() -> None:
    transport = FakePacketTransport()
    connection = _h3_connection(transport)
    _prime_quic_path(connection)
    stream = H3Stream(
        channel=FakeChannel(),
        route="/test.Echo/Echo",
        reply_type=EchoResponse,
        metadata=None,
        deadline=None,
    )
    stream_id = await connection.open_grpc_stream(
        stream=stream,
        route="/test.Echo/Echo",
        authority="service.example",
        metadata=None,
        deadline=None,
        end_stream=True,
    )

    connection._mark_connection_failed(ConnectionError("network down"))

    assert stream_id not in connection._streams
    with pytest.raises(grpclib.exceptions.GRPCError) as error:
        await stream.recv_message()
    assert error.value.status is grpclib.const.Status.UNAVAILABLE
