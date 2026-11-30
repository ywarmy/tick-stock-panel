"""公司信息 0x02CF/0x02D0 与板块元信息 0x02C5（源自 eltdx PR#20 协议规格）。"""

from __future__ import annotations

from dataclasses import dataclass

from .quotes import MARKET_ID

TYPE_COMPANY_INFO_CATEGORY = 0x02CF
TYPE_COMPANY_INFO_CONTENT = 0x02D0
TYPE_BLOCK_META = 0x02C5

COMPANY_INFO_NAME_SIZE = 64
COMPANY_INFO_FILENAME_SIZE = 80
COMPANY_INFO_RECORD_SIZE = COMPANY_INFO_NAME_SIZE + COMPANY_INFO_FILENAME_SIZE + 8
COMPANY_INFO_CONTENT_HEADER_SIZE = 12
COMPANY_INFO_CONTENT_FILENAME_SIZE = 80

BLOCK_META_FILENAME_SIZE = 40
BLOCK_META_HASH_SIZE = 32
BLOCK_META_PAYLOAD_SIZE = 38


def _gbk(data: bytes) -> str:
    return data.decode("gbk", errors="replace").replace("\x00", "").rstrip()


def _gbk_encode(value: str) -> bytes:
    return value.encode("gbk")


# ---- 公司信息目录 0x02CF ----


def payload_company_info_category(market: str, code: str) -> bytes:
    return (
        MARKET_ID[market].to_bytes(2, "little")
        + code[-6:].encode()
        + b"\x00" * 4
    )


@dataclass
class CompanyInfoCategory:
    name: str
    filename: str
    start: int
    length: int


def parse_company_info_category_payload(body: bytes) -> list[CompanyInfoCategory]:
    if len(body) < 2:
        raise ValueError("invalid company info category payload")
    count = int.from_bytes(body[:2], "little")
    expected = 2 + count * COMPANY_INFO_RECORD_SIZE
    if len(body) < expected:
        raise ValueError("truncated company info category payload")
    items = []
    for i in range(count):
        rec = body[2 + i * COMPANY_INFO_RECORD_SIZE : 2 + (i + 1) * COMPANY_INFO_RECORD_SIZE]
        items.append(
            CompanyInfoCategory(
                name=_gbk(rec[:COMPANY_INFO_NAME_SIZE]),
                filename=_gbk(
                    rec[COMPANY_INFO_NAME_SIZE : COMPANY_INFO_NAME_SIZE + COMPANY_INFO_FILENAME_SIZE]
                ),
                start=int.from_bytes(rec[144:148], "little"),
                length=int.from_bytes(rec[148:152], "little"),
            )
        )
    return items


# ---- 公司信息正文 0x02D0 ----


def payload_company_info_content(
    market: str, code: str, filename: str, offset: int, length: int
) -> bytes:
    fn_raw = _gbk_encode(filename.strip())
    if not fn_raw:
        raise ValueError("company info filename is required")
    if len(fn_raw) > COMPANY_INFO_CONTENT_FILENAME_SIZE:
        raise ValueError("filename too long")
    if length <= 0:
        raise ValueError("length must be > 0")
    data = (
        MARKET_ID[market].to_bytes(2, "little")
        + code[-6:].encode()
        + (0).to_bytes(2, "little")
    )
    data += fn_raw.ljust(COMPANY_INFO_CONTENT_FILENAME_SIZE, b"\x00")
    data += offset.to_bytes(4, "little") + length.to_bytes(4, "little") + b"\x00" * 4
    return data


def parse_company_info_content_payload(body: bytes) -> str:
    if len(body) < COMPANY_INFO_CONTENT_HEADER_SIZE:
        raise ValueError("invalid company info content payload")
    length = int.from_bytes(body[10:12], "little")
    end = COMPANY_INFO_CONTENT_HEADER_SIZE + length
    if len(body) < end:
        raise ValueError("truncated company info content payload")
    return _gbk(body[COMPANY_INFO_CONTENT_HEADER_SIZE : end])


# ---- 板块元信息 0x02C5 ----


def payload_block_meta(filename: str) -> bytes:
    name = filename.strip()
    if not name or not name.isascii() or len(name) > BLOCK_META_FILENAME_SIZE:
        raise ValueError("block meta filename must be ASCII <= 40 bytes")
    return name.encode("ascii").ljust(BLOCK_META_FILENAME_SIZE, b"\x00")


@dataclass
class BlockMeta:
    size: int
    md5: str


def parse_block_meta_payload(body: bytes) -> BlockMeta:
    if len(body) < BLOCK_META_PAYLOAD_SIZE:
        raise ValueError("invalid block meta payload")
    size = int.from_bytes(body[:4], "little")
    md5 = body[5 : 5 + BLOCK_META_HASH_SIZE].split(b"\x00")[0].decode("ascii", errors="replace").strip()
    return BlockMeta(size=size, md5=md5)
