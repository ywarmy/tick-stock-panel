"""股本变迁 0x000F / 财务 0x0010。"""

from __future__ import annotations

import struct
from dataclasses import dataclass, field
from typing import Sequence

TYPE_CAPITAL_CHANGES = 0x000F
TYPE_FINANCE_BATCH = 0x0010

CAPITAL_CHANGE_RECORD_SIZE = 29
FINANCE_RECORD_SIZE = 143
FINANCE_INFO_SIZE = 136

MARKET_ID = {"sz": 0, "sh": 1, "bj": 2}

_SHARE_COUNT_CATEGORIES = {2, 3, 5, 7, 8, 9, 10}


def payload_code_batch(codes: list[str]) -> bytes:
    """codes: ['sz000001', ...]；0x000F 与 0x0010 共用。"""
    data = len(codes).to_bytes(2, "little")
    for code in codes:
        data += bytes([MARKET_ID[code[:2]]]) + code[2:].encode()
    return data


def _is_share_count_category(value: int) -> bool:
    return value in _SHARE_COUNT_CATEGORIES


@dataclass
class CapitalChangeRecord:
    market_id: int
    code: str
    date_raw: int
    category_raw: int
    c1: float
    c2: float
    c3: float
    c4: float


@dataclass
class CapitalChangeBlock:
    market_id: int
    code: str
    records: list[CapitalChangeRecord] = field(default_factory=list)
    block_count: int = 0


def parse_capital_changes_payload(body: bytes) -> list[CapitalChangeBlock]:
    if len(body) < 2:
        raise ValueError("invalid capital changes payload")
    blocks: list[CapitalChangeBlock] = []
    offset = 2
    while offset < len(body):
        header_end = offset + 9
        if header_end > len(body):
            raise ValueError("truncated capital-change block header")
        header = body[offset:header_end]
        market_id = header[0]
        code = header[1:7].decode("ascii")
        record_count = int.from_bytes(header[7:9], "little")
        records_end = header_end + record_count * CAPITAL_CHANGE_RECORD_SIZE
        if len(body) < records_end:
            raise ValueError("truncated capital-change block records")
        records = []
        for pos in range(header_end, records_end, CAPITAL_CHANGE_RECORD_SIZE):
            rec = body[pos : pos + CAPITAL_CHANGE_RECORD_SIZE]
            c1 = struct.unpack("<f", rec[13:17])[0]
            c2 = struct.unpack("<f", rec[17:21])[0]
            c3 = struct.unpack("<f", rec[21:25])[0]
            c4 = struct.unpack("<f", rec[25:29])[0]
            category_raw = rec[12]
            if _is_share_count_category(category_raw):
                c1, c2, c3, c4 = (v * 10000 for v in (c1, c2, c3, c4))
            elif category_raw == 6:
                c3 *= 10000
            records.append(
                CapitalChangeRecord(
                    market_id=rec[0],
                    code=rec[1:7].decode("ascii"),
                    date_raw=int.from_bytes(rec[8:12], "little"),
                    category_raw=category_raw,
                    c1=c1,
                    c2=c2,
                    c3=c3,
                    c4=c4,
                )
            )
        blocks.append(
            CapitalChangeBlock(market_id=market_id, code=code, records=records)
        )
        offset = records_end
    for block in blocks:
        block.block_count = len(blocks)
    return blocks


FINANCE_FIELDS = (
    "liu_tong_gu_ben",
    "province",
    "industry",
    "updated_date",
    "ipo_date",
    "zong_gu_ben",
    "guo_jia_gu",
    "fa_qi_ren_fa_ren_gu",
    "fa_ren_gu",
    "b_gu",
    "h_gu",
    "eps",
    "zong_zi_chan",
    "liu_dong_zi_chan",
    "gu_ding_zi_chan",
    "wu_xing_zi_chan",
    "gu_dong_ren_shu",
    "liu_dong_fu_zhai",
    "chang_qi_fu_zhai",
    "zi_ben_gong_ji_jin",
    "jing_zi_chan",
    "zhu_ying_shou_ru",
    "zhu_ying_li_run",
    "ying_shou_zhang_kuan",
    "ying_ye_li_run",
    "tou_zi_shou_yu",
    "jing_ying_xian_jin_liu",
    "zong_xian_jin_liu",
    "cun_huo",
    "li_run_zong_he",
    "shui_hou_li_run",
    "jing_li_run",
    "wei_fen_li_run",
    "mei_gu_jing_zi_chan",
    "bao_liu_2",
)


@dataclass
class FinanceRecord:
    market_id: int
    code: str
    info_raw: bytes
    values: dict = field(default_factory=dict)


def parse_finance_batch_payload(
    body: bytes,
    requested: Sequence[str] | None = None,
    *,
    return_dropped: bool = False,
):
    """解析 ``0x0010`` 批量财务。

    ``requested``（可选）= 本次请求的代码（``sh600519`` 形式）。给了就**只用它做白名单**：
    过滤掉「请求外记录」「NUL 占位/非 ASCII 代码」「非法市场 id」三类脏记录，并按
    ``(market_id, code)`` 去重（同一只重复返回只保留第一条）。ELTDX 3.3.2 同款语义。

    为什么必须过滤：``liu_tong_gu_ben`` 等字段会进入换手率/市值类计算，一条脏记录
    就能把某个代码的股本写错且**不报错**。

    ``return_dropped=True`` → 返回 ``(records, dropped)``，``dropped`` 是
    ``[(market_id, code_repr, reason), ...]``（排障用）。
    """
    if len(body) < 2:
        raise ValueError("invalid finance batch payload")
    record_count = int.from_bytes(body[:2], "little")
    allowed: set[tuple[int, str]] | None = None
    if requested is not None:
        allowed = set()
        for full in requested:
            num = full[-6:]
            mkt = {"sh": 1, "sz": 0, "bj": 2}.get(full[:2].lower())
            if mkt is not None and num.isdigit():
                allowed.add((mkt, num))
    records: list[FinanceRecord] = []
    dropped: list[tuple[int, str, str]] = []
    seen: set[tuple[int, str]] = set()
    for i in range(record_count):
        rec = body[2 + i * FINANCE_RECORD_SIZE : 2 + (i + 1) * FINANCE_RECORD_SIZE]
        if len(rec) != FINANCE_RECORD_SIZE:
            raise ValueError("invalid finance record length")
        market_id = rec[0]
        code_raw = rec[1:7]
        # ① NUL 占位 / 非 ASCII 数字代码：主站偶尔回的空槽
        if b"\x00" in code_raw:
            dropped.append((market_id, code_raw.hex(), "nul_code"))
            continue
        try:
            code = code_raw.decode("ascii")
        except UnicodeDecodeError:
            dropped.append((market_id, code_raw.hex(), "non_ascii_code"))
            continue
        if not code.isdigit():
            dropped.append((market_id, code, "non_digit_code"))
            continue
        # ② 非法市场 id（0=sz / 1=sh / 2=bj）
        if market_id not in (0, 1, 2):
            dropped.append((market_id, code, "bad_market"))
            continue
        # ③ 请求外记录
        if allowed is not None and (market_id, code) not in allowed:
            dropped.append((market_id, code, "not_requested"))
            continue
        # ④ 过量重复记录
        if (market_id, code) in seen:
            dropped.append((market_id, code, "duplicate"))
            continue
        seen.add((market_id, code))

        info = rec[7:143]
        values: dict = {}
        values["liu_tong_gu_ben"] = struct.unpack("<f", info[0:4])[0]
        values["province"] = int.from_bytes(info[4:6], "little")
        values["industry"] = int.from_bytes(info[6:8], "little")
        values["updated_date"] = int.from_bytes(info[8:12], "little")
        values["ipo_date"] = int.from_bytes(info[12:16], "little")
        names = FINANCE_FIELDS[5:]
        for j, name in enumerate(names):
            values[name] = struct.unpack_from("<f", info, 16 + j * 4)[0]
        records.append(
            FinanceRecord(
                market_id=market_id,
                code=code,
                info_raw=info,
                values=values,
            )
        )
    if return_dropped:
        return records, dropped
    return records

