from __future__ import annotations

import struct
from typing import Iterator

from google.protobuf.message import Message


def encode_message(message: Message) -> bytes:
    payload = message.SerializeToString()
    return b"\x00" + struct.pack(">I", len(payload)) + payload


def iter_frames(data: bytes) -> Iterator[tuple[int, bytes]]:
    offset = 0
    size = len(data)
    while offset + 5 <= size:
        flag = data[offset]
        length = int.from_bytes(data[offset + 1 : offset + 5], "big")
        if offset + 5 + length > size:
            return
        yield flag, data[offset + 5 : offset + 5 + length]
        offset += 5 + length


def parse_response(data: bytes, message_type: type[Message]) -> Message:
    for flag, payload in iter_frames(data):
        if flag == 0:
            return message_type.FromString(payload)
        if flag == 0x80:
            break
    raise ValueError(f"no DATA frame found in {len(data)} bytes")
