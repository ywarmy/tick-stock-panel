"""证券分类：按 ``市场 + 代码前缀`` 判定品种类别与所属板块。

规则与上游 eltdx 的 ``classify_security_details`` / ``classify_board``
（``crates/eltdx-protocol/src/commands/security.rs``）逐条对齐，
用于 ``codes.*`` 系列筛选（``a_shares`` / ``etfs`` / ``indices`` …）。

**必须带市场**：``sh000001`` 是上证指数，``sz000001`` 是平安银行。
"""

from __future__ import annotations

from typing import Literal

Market = Literal["sh", "sz", "bj"]

#: 品种类别（与 eltdx 的字符串取值一致）
CATEGORY_INDEX = "index"
CATEGORY_ETF = "etf"
CATEGORY_A_SHARE = "a_share"
CATEGORY_B_SHARE = "b_share"
CATEGORY_PRIVATE_CONVERTIBLE_BOND = "private_convertible_bond"
CATEGORY_BOND = "bond"
CATEGORY_UNKNOWN = "unknown"

CATEGORIES = (
    CATEGORY_A_SHARE,
    CATEGORY_B_SHARE,
    CATEGORY_ETF,
    CATEGORY_INDEX,
    CATEGORY_BOND,
    CATEGORY_PRIVATE_CONVERTIBLE_BOND,
    CATEGORY_UNKNOWN,
)

#: 板块归属
BOARD_SSE_MAIN = "sse_main_board"
BOARD_SSE_STAR = "sse_star_market"
BOARD_SZSE_MAIN = "szse_main_board"
BOARD_SZSE_CHINEXT = "szse_chinext"
BOARD_BSE = "bse_listed_stock"
BOARD_NONE = "none"

BOARDS = (
    BOARD_SSE_MAIN,
    BOARD_SSE_STAR,
    BOARD_SZSE_MAIN,
    BOARD_SZSE_CHINEXT,
    BOARD_BSE,
    BOARD_NONE,
)

# 指数前缀：沪市 000/880/881/999（上证指数、板块指数、中证指数）
#          深市 399（深证成指、创业板指）
#          北交所 899（北证50）
_INDEX_PREFIXES: dict[str, tuple[str, ...]] = {
    "sh": ("000", "880", "881", "999"),
    "sz": ("399",),
    "bj": ("899",),
}

# ETF 前缀：沪市 51x/56x/588，深市 158/159
# 500/501/502/506 为沪市封基/LOF 号段（eltdx v3.3.0 起在代码识别层补齐 5xxxxx，
# 上游 classify 表未含；此处按同一「基金」语义并入 ETF 类别，供 get_all_etfs 覆盖）
_ETF_PREFIXES: dict[str, tuple[str, ...]] = {
    "sh": (
        "500", "501", "502", "506",
        "510", "511", "512", "513", "515", "516", "517", "518",
        "520", "560", "561", "562", "563", "588",
    ),
    "sz": ("158", "159"),
}

# A 股前缀
_A_SHARE_PREFIXES: dict[str, tuple[str, ...]] = {
    "sh": ("600", "601", "603", "605", "688", "689"),
    "sz": ("000", "001", "002", "003", "004"),
    "bj": ("92",),
}


def normalize_market(value: str | int) -> str:
    """把 ``"SH"`` / ``"上海"`` / ``1`` 之类统一成 ``"sh"``/``"sz"``/``"bj"``。"""
    text = str(value).strip().lower()
    aliases = {
        "sh": "sh", "sse": "sh", "1": "sh", "上海": "sh", "沪": "sh",
        "sz": "sz", "szse": "sz", "0": "sz", "深圳": "sz", "深": "sz",
        "bj": "bj", "bse": "bj", "2": "bj", "北京": "bj", "北": "bj",
    }
    if text not in aliases:
        raise ValueError(f"unknown market: {value!r} (expected sh/sz/bj)")
    return aliases[text]


def split_code(code: str) -> tuple[str, str]:
    """``"sz000001"`` → ``("sz", "000001")``。无前缀时抛 ``ValueError``。"""
    text = str(code).strip().lower()
    if len(text) < 3:
        raise ValueError(f"invalid code: {code!r}")
    return normalize_market(text[:2]), text[2:]


def classify_security(market: str, code: str) -> tuple[str, str]:
    """返回 ``(category, reason)``。``reason`` 说明命中哪条规则，便于排查误判。"""
    mkt = normalize_market(market)
    number = str(code)

    def starts(*prefixes: str) -> bool:
        return number.startswith(prefixes)

    if starts(*_INDEX_PREFIXES.get(mkt, ())):
        return CATEGORY_INDEX, "index code prefix"
    if starts(*_ETF_PREFIXES.get(mkt, ())):
        return CATEGORY_ETF, "ETF code prefix"
    if mkt == "sh" and starts(*_A_SHARE_PREFIXES["sh"]):
        return CATEGORY_A_SHARE, "SSE A-share code prefix"
    if mkt == "sz" and (starts(*_A_SHARE_PREFIXES["sz"]) or starts("30")):
        return CATEGORY_A_SHARE, "SZSE A-share code prefix"
    if mkt == "bj" and starts(*_A_SHARE_PREFIXES["bj"]):
        return CATEGORY_A_SHARE, "BSE listed stock code prefix"

    # B 股：沪市 900xxx，深市 200xxx（第 3 位须是数字，排除 200 开头的其他品种）
    shenzhen_b_share = (
        mkt == "sz" and starts("20") and len(number) > 2 and number[2].isdigit()
    )
    if (mkt == "sh" and starts("900")) or shenzhen_b_share:
        return CATEGORY_B_SHARE, "B-share code prefix"
    if mkt == "bj" and starts("810"):
        return CATEGORY_PRIVATE_CONVERTIBLE_BOND, "BSE private convertible bond prefix"
    if mkt == "bj" and starts("821"):
        return CATEGORY_BOND, "BSE bond sample prefix"
    return CATEGORY_UNKNOWN, "no matched code prefix"


def classify_board(market: str, code: str, category: str | None = None) -> str:
    """返回板块归属。非 A 股一律 ``"none"``。"""
    mkt = normalize_market(market)
    number = str(code)
    if category is None:
        category = classify_security(mkt, number)[0]
    if category != CATEGORY_A_SHARE:
        return BOARD_NONE

    def starts(*prefixes: str) -> bool:
        return number.startswith(prefixes)

    if mkt == "sh":
        if starts("600", "601", "603", "605"):
            return BOARD_SSE_MAIN
        if starts("688", "689"):
            return BOARD_SSE_STAR
    if mkt == "sz":
        if starts("000", "001", "002", "003", "004"):
            return BOARD_SZSE_MAIN
        if starts("30"):
            return BOARD_SZSE_CHINEXT
    if mkt == "bj" and starts("92"):
        return BOARD_BSE
    return BOARD_NONE


def describe_security(code: str) -> dict[str, str]:
    """``"sz000001"`` → ``{"market", "number", "full_code", "category", "board"}``。"""
    market, number = split_code(code)
    category, reason = classify_security(market, number)
    return {
        "market": market,
        "number": number,
        "full_code": f"{market}{number}",
        "category": category,
        "category_reason": reason,
        "board": classify_board(market, number, category),
    }
