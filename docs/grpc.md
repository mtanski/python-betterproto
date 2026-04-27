# gRPC Transports

Betterproto generates Protobuf message classes and async service stubs. The
generated stubs are transport-neutral within the `grpclib` client interface:
they call `channel.request(...)` and can run over any compatible channel.

This guide shows the common transport choices:

- HTTP/1.x: ordinary Protobuf-over-HTTP that you define yourself. This is not
  gRPC.
- HTTP/2: gRPC over `grpclib.client.Channel`.
- HTTP/3: gRPC over `betterproto.grpc.h3_client.H3Channel`.

## Example Service

The examples below assume this service:

```proto
syntax = "proto3";

package echo;

message EchoRequest {
  string value = 1;
}

message EchoResponse {
  string value = 1;
}

service Echo {
  rpc Echo(EchoRequest) returns (EchoResponse);
}
```

Generate Python code with:

```sh
python -m grpc_tools.protoc \
  -I . \
  --python_betterproto_out=. \
  echo.proto
```

## HTTP/1.x

gRPC itself requires HTTP/2 or newer semantics. Betterproto does not provide a
gRPC-over-HTTP/1.x transport, and gRPC-Web is a separate protocol layer.

You can still use generated betterproto messages with ordinary HTTP/1.x if you
own both sides of the protocol. In that case you serialize messages yourself and
choose your own URL, headers, status codes, and error model.

Client:

```python
from urllib.request import Request, urlopen

import echo


request = echo.EchoRequest(value="hello")
http_request = Request(
    "http://127.0.0.1:8080/echo",
    data=bytes(request),
    headers={
        "content-type": "application/x-protobuf",
        "accept": "application/x-protobuf",
    },
    method="POST",
)

with urlopen(http_request) as response:
    body = response.read()

reply = echo.EchoResponse().parse(body)
print(reply.value)
```

Minimal HTTP/1.x server:

```python
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import echo


class Handler(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        if self.path != "/echo":
            self.send_error(404)
            return

        length = int(self.headers.get("content-length", "0"))
        request = echo.EchoRequest().parse(self.rfile.read(length))
        reply = echo.EchoResponse(value=request.value)
        body = bytes(reply)

        self.send_response(200)
        self.send_header("content-type", "application/x-protobuf")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


ThreadingHTTPServer(("127.0.0.1", 8080), Handler).serve_forever()
```

Use this pattern only for application protocols you control. It will not
interoperate with standard gRPC clients or servers.

## HTTP/2

Generated service stubs work with `grpclib.client.Channel`, which carries gRPC
over HTTP/2.

Client:

```python
import asyncio

from grpclib.client import Channel

import echo


async def main() -> None:
    channel = Channel("127.0.0.1", 50051)
    try:
        stub = echo.EchoStub(channel)
        reply = await stub.echo(echo.EchoRequest(value="hello"))
        print(reply.value)
    finally:
        channel.close()


asyncio.run(main())
```

Server:

```python
import asyncio

from grpclib.server import Server

import echo


class EchoService(echo.EchoBase):
    async def echo(self, request: echo.EchoRequest) -> echo.EchoResponse:
        return echo.EchoResponse(value=request.value)


async def main() -> None:
    server = Server([EchoService()])
    await server.start("127.0.0.1", 50051)
    await server.wait_closed()


asyncio.run(main())
```

## HTTP/3

Install the optional HTTP/3 dependencies:

```sh
python -m pip install "betterproto[http3]"
```

Then pass an `H3Channel` to the same generated stub. The RPC surface remains the
same as the HTTP/2 example; only the channel changes.

```python
import asyncio

from betterproto.grpc.h3_client import H3Channel

import echo


async def main() -> None:
    channel = H3Channel("api.example.com", 443)
    try:
        stub = echo.EchoStub(channel)
        reply = await stub.echo(echo.EchoRequest(value="hello"))
        print(reply.value)
    finally:
        await channel.close()


asyncio.run(main())
```

`H3Channel` supports unary and streaming generated-client calls over gRPC
framing on HTTP/3. The remote endpoint must be a gRPC/HTTP3 server.

### Custom Packet Transports

`H3Channel` can also run QUIC packets over a custom datagram path. This is useful
for tunnels, proxies, or test transports that need to carry QUIC packets without
inspecting gRPC messages.

```python
from betterproto.grpc.h3_client import H3Channel


class MyPacketTransport:
    async def send(self, data: bytes) -> None:
        ...

    async def recv(self) -> bytes:
        ...

    async def close(self) -> None:
        ...


packet_transport = MyPacketTransport()
channel = H3Channel(
    "service.example.com",
    443,
    packet_transport=packet_transport,
    server_name="service.example.com",
)
```

The custom transport is responsible for delivering complete QUIC packets as
datagrams. It should not parse HTTP/3, gRPC frames, Protobuf messages, or QUIC
connection IDs.

## Transport Checklist

- [x] HTTP/1.x message serialization with generated betterproto messages
- [x] HTTP/2 gRPC generated clients and servers through `grpclib`
- [x] HTTP/3 gRPC generated clients through `betterproto[http3]`
- [ ] HTTP/3 gRPC generated servers
- [ ] gRPC-Web over HTTP/1.x
