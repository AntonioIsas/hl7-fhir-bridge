"""TCP listener: read frames, hand each message to Kafka, reply with an ACK.

When to ACK, and what to reply in each case, is decided in
``docs/adr/0001-when-to-ack.md``; the concurrency model, in ``docs/adr/0003-asyncio-listener.md``.
Expected behaviour: ``tests/spec/test_listener.py``.

Open questions:
- Connection limits.
"""

import asyncio
import contextlib
from collections.abc import Awaitable, Callable

from hl7.ack import AckCode, AckError, ErrorCode

from hl7_fhir_bridge.ack import build_ack, build_unreadable_ack
from hl7_fhir_bridge.config import Settings
from hl7_fhir_bridge.header import UnreadableHeaderError, read_header
from hl7_fhir_bridge.mllp.framing import FramingError, MllpDecoder, frame
from hl7_fhir_bridge.producer import StoreError


async def process_message(
    message: bytes, store_message: Callable[[bytes], Awaitable[None]], timeout_seconds: float
) -> tuple[bytes, bool]:
    """Returns the ACK, and whether to close the connection after sending it."""

    try:
        header = read_header(message)
    except UnreadableHeaderError:
        return build_unreadable_ack(), True

    error: AckError | None = None
    if not header.control_id:
        error = AckError(
            code=ErrorCode.REQUIRED_FIELD_MISSING,
            location="MSH-10",
            text="Missing control id MSH-10",
        )

    elif header.processing_id not in ["T", "P"]:
        error = AckError(
            code=ErrorCode.UNSUPPORTED_PROCESSING_ID,
            location="MSH-11",
            text=ErrorCode.UNSUPPORTED_PROCESSING_ID.text,
        )
    elif header.version not in ["2.5", "2.5.1"]:
        error = AckError(
            code=ErrorCode.UNSUPPORTED_VERSION_ID,
            location="MSH-12",
            text=ErrorCode.UNSUPPORTED_VERSION_ID.text,
        )
    elif header.message_type != "ADT":
        error = AckError(
            code=ErrorCode.UNSUPPORTED_MESSAGE_TYPE,
            location="MSH-9.1",
            text=ErrorCode.UNSUPPORTED_MESSAGE_TYPE.text,
        )

    elif header.trigger_event not in ["A01", "A03", "A08"]:
        error = AckError(
            code=ErrorCode.UNSUPPORTED_EVENT_CODE,
            location="MSH-9.2",
            text=ErrorCode.UNSUPPORTED_EVENT_CODE.text,
        )

    if not error:
        try:
            async with asyncio.timeout(timeout_seconds):
                await store_message(message)
        except (TimeoutError, StoreError):
            error = AckError(
                code=ErrorCode.APPLICATION_INTERNAL_ERROR,
                text=ErrorCode.APPLICATION_INTERNAL_ERROR.text,
            )

    if error:
        return build_ack(
            message,
            AckCode.AR,
            error,
        ), False

    return build_ack(message, AckCode.AA), False


class MllpListener:
    def __init__(self, config: Settings, message_store: Callable[[bytes], Awaitable[None]]) -> None:
        self.host = config.mllp_host
        self.port = config.mllp_port
        self.message_limit = config.mllp_max_message_bytes
        self.frame_timeout = config.mllp_frame_timeout_seconds
        self.write_timeout = config.kafka_write_timeout_seconds
        self.message_store = message_store
        self._server: asyncio.Server | None = None

    async def start(self) -> tuple[str, int]:
        """Start accepting connections and return the address bound.

        With port 0 the OS picks a free port, so the address can differ from the settings.
        """
        self._server = await asyncio.start_server(self.on_connect, self.host, self.port)
        host, port = self._server.sockets[0].getsockname()[:2]
        return host, port

    async def serve_forever(self) -> None:
        """Run until cancelled. Call ``start`` first."""
        if self._server is None:
            raise RuntimeError("call start() first")
        async with self._server:
            await self._server.serve_forever()

    async def on_connect(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        decoder = MllpDecoder()
        deadline = None
        try:
            while True:
                async with asyncio.timeout_at(deadline):
                    data = await reader.read(1024)
                if not data:
                    break

                messages = decoder.feed(data)
                if not decoder.msg_started:
                    deadline = None
                elif deadline is None or messages:
                    deadline = asyncio.get_running_loop().time() + self.frame_timeout

                for msg in messages:
                    if len(msg) > self.message_limit:
                        return
                    ack, close_connection = await process_message(
                        msg, self.message_store, self.write_timeout
                    )
                    writer.write(frame(ack))
                    await writer.drain()
                    if close_connection:
                        return

                if decoder.message_size() > self.message_limit:
                    return

        except TimeoutError:
            print("Timeout Error")
        except FramingError:
            print("Framing Error")
        except ConnectionError:
            print("Connection Error")
        finally:
            writer.close()
            with contextlib.suppress(ConnectionError):
                await writer.wait_closed()


async def serve_listener(
    config: Settings, message_store: Callable[[bytes], Awaitable[None]]
) -> None:
    listener = MllpListener(config, message_store)
    await listener.start()
    await listener.serve_forever()
