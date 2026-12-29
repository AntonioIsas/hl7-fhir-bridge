"""TCP listener: read frames, hand each message to Kafka, reply with an ACK.

When to ACK, and what to reply in each case, is decided in
``docs/adr/0001-when-to-ack.md``; the concurrency model, in ``docs/adr/0003-asyncio-listener.md``.
Expected behaviour: ``tests/spec/test_listener.py``.

Open questions:
- Connection limits.
"""

import asyncio
import contextlib
import uuid

from hl7.ack import AckCode, AckError, ErrorCode

from hl7_fhir_bridge.ack import build_ack, build_unreadable_ack
from hl7_fhir_bridge.config import Settings
from hl7_fhir_bridge.header import UnreadableHeaderError, read_header
from hl7_fhir_bridge.mllp.framing import FramingError, MllpDecoder, frame
from hl7_fhir_bridge.patient_key import MissingPatientKeyError, read_patient_key
from hl7_fhir_bridge.producer import MessageStore, StoreError


async def process_message(
    message: bytes, store_message: MessageStore, timeout_seconds: float
) -> tuple[bytes, bool]:
    """Returns the ACK, and whether to close the connection after sending it."""

    correlation_id = str(uuid.uuid4())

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
            patient_key = read_patient_key(message)
            async with asyncio.timeout(timeout_seconds):
                await store_message(message, patient_key, correlation_id)
        except MissingPatientKeyError:
            error = AckError(
                code=ErrorCode.REQUIRED_FIELD_MISSING,
                text=ErrorCode.REQUIRED_FIELD_MISSING.text,
                location="PID-3",
            )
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
    def __init__(self, config: Settings, message_store: MessageStore) -> None:
        self.host = config.mllp_host
        self.port = config.mllp_port
        self.message_limit = config.mllp_max_message_bytes
        self.frame_timeout = config.mllp_frame_timeout_seconds
        self.write_timeout = config.kafka_write_timeout_seconds
        self.message_store = message_store
        self._server: asyncio.Server | None = None
        self._stopping: bool = False
        self._running_tasks: set[asyncio.Task[None]] = set()
        self._reading_tasks: set[asyncio.Task[None]] = set()

    async def start(self) -> tuple[str, int]:
        """Start accepting connections and return the address bound.

        With port 0 the OS picks a free port, so the address can differ from the settings.
        """
        self._server = await asyncio.start_server(self.on_connect, self.host, self.port)
        host, port = self._server.sockets[0].getsockname()[:2]
        return host, port

    async def stop(self) -> None:
        """Stop accepting connections, and return once the open ones have closed (ADR 0001).

        Connections waiting to read close immediately, even with a message half received: it was
        never acknowledged, so the sender will resend it. A message being processed gets its reply
        first.
        """
        if self._server is None:
            return

        self._stopping = True
        self._server.close()
        for task in self._reading_tasks:
            task.cancel()
        if self._running_tasks:
            await asyncio.wait(self._running_tasks)

    async def serve_forever(self) -> None:
        """Run until cancelled. Call ``start`` first."""
        if self._server is None:
            raise RuntimeError("call start() first")
        async with self._server:
            await self._server.serve_forever()

    async def on_connect(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        decoder = MllpDecoder()
        deadline = None
        current_task = asyncio.current_task()
        assert current_task is not None
        self._running_tasks.add(current_task)
        try:
            while not self._stopping:
                async with asyncio.timeout_at(deadline):
                    try:
                        self._reading_tasks.add(current_task)
                        data = await reader.read(1024)
                    finally:
                        self._reading_tasks.remove(current_task)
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
                    if close_connection or self._stopping:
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
            self._running_tasks.remove(current_task)


async def serve_listener(config: Settings, message_store: MessageStore) -> None:
    listener = MllpListener(config, message_store)
    await listener.start()
    await listener.serve_forever()
