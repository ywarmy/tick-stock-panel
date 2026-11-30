"""服务器文件 0x06B9（zhb.zip 等资源下载）。"""

from __future__ import annotations

from dataclasses import dataclass

TYPE_FILE_CONTENT = 0x06B9
FILE_PATH_FIELD_SIZE = 300
MAX_FILE_CHUNK_SIZE = 60000


def payload_file_content(path: str, offset: int, size: int) -> bytes:
    if not 0 < size <= MAX_FILE_CHUNK_SIZE:
        raise ValueError(f"size must be 1..{MAX_FILE_CHUNK_SIZE}")
    data = offset.to_bytes(4, "little") + size.to_bytes(4, "little")
    return data + path.encode("ascii").ljust(FILE_PATH_FIELD_SIZE, b"\x00")


@dataclass
class FileContentChunk:
    chunk_len: int
    content: bytes


def parse_file_content_payload(body: bytes) -> FileContentChunk:
    if len(body) < 4:
        raise ValueError("invalid file content payload")
    chunk_len = int.from_bytes(body[:4], "little")
    content = body[4 : 4 + chunk_len]
    return FileContentChunk(chunk_len=chunk_len, content=content)
