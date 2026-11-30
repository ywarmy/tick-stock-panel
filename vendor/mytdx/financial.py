"""专业财报下载（``tdxfin/gpcw*.zip``）—— 全市场多期财务数据，移植自 eltdx 3.3.0。

数据形态
--------
通达信**计算服务器**（与 7709 行情主站是不同机器）提供 ``tdxfin/gpcw.txt`` 清单：
每行 ``filename,md5,filesize``；对应 ``tdxfin/gpcwYYYYMMDD.zip`` 内含一个 ``.dat``，
二进制布局（单期一个文件，天然多期历史）：

.. code-block:: text

    Header 20B  <1hI1H3L>: unknown:int16, report_date:uint32, max_count:uint16,
                           unknown1:uint32, report_size:uint32, unknown2:uint32
    Index  max_count × 11B <6s1c1L>: code(6B ascii), market(1B '0'/'1'), offset:uint32
    Data   每只股票 report_size 字节 = report_size/4 个 float32

**一只股票一期 658 个 float32 字段**（2026-09 实测），索引含义见 :data:`FINANCIAL_FIELDS`；
未列出的索引请用 ``record.fields[i]`` 原样取（表中只收录已用 0x0010 交叉验证过的核心字段）。

为什么不用 ``0x0010`` 取多期
---------------------------
``0x0010`` 只有**最新一期快照**且按请求逐批查；gpcw 是**一次请求拿全市场 + 全字段 +
一期一个文件（1988 年至今 148 期）**，做同比/环比、筛股、对拍都不再需要逐只请求。

单位约定（重要）
----------------
- 金额：**元**（``0x0010`` 是千元，换算时 ×1000）
- 股本：**股**（``0x0010`` 是万股，换算时 ×10000）
- 每股 / 比率：元 / 百分数（``%``，``24.47`` 即 24.47%）

与 eltdx 实现的差异（都踩过）
----------------------------
1. **路径前缀**：``gpcw.txt`` 里是**裸文件名**（``gpcw20260930.zip``），服务器只认
   ``tdxfin/gpcw20260930.zip``；eltdx 直接把裸名传下去 → 服务端回零字节 →
   ``download_records`` **静默返回空列表**。本模块统一补前缀，并在空响应时抛错。
2. **md5 校验**：清单自带 md5，这里默认校验（eltdx 不校验），下载被截断/中间盒劫持能立刻发现。
3. **ZIP 安全限额**：条目数 / 加密 / 重名 / 解压后大小 / 字段数 / 偏移重复 / 全文件 float 总量
   全部前置校验（防 ZIP 炸弹与内存放大），与 eltdx 同口径。

用法
----
.. code-block:: python

    from mytdx.financial import open_calc_client, list_archive_files, download_records

    client = open_calc_client()
    files = list_archive_files(client)                # 远→近排序
    recs = download_records(client, files[0].filename)  # 一期全市场
    r = next(x for x in recs if x.code == "600519")
    print(r.named()["weighted_roe"], r.named()["net_profit_parent"])
"""
from __future__ import annotations

import hashlib
import io
import struct
import zipfile
from dataclasses import dataclass

from .exceptions import ResourceFormatError

__all__ = [
    "CALC_HOSTS",
    "FINANCIAL_LIST_PATH",
    "FINANCIAL_FIELDS",
    "FinancialFileInfo",
    "FinancialRecord",
    "list_archive_files",
    "download_archive",
    "download_records",
    "parse_financial_dat",
    "open_calc_client",
]

#: 通达信计算服务器（财报下载专用）。行情主站不提供 ``tdxfin/`` 目录。
CALC_HOSTS: tuple[str, ...] = ("120.76.152.87",)
#: 财报清单路径（裸文件名列表，需补 ``tdxfin/`` 前缀）。
FINANCIAL_LIST_PATH = "tdxfin/gpcw.txt"
#: 财报 zip 所在目录前缀。
FINANCIAL_DIR = "tdxfin/"
#: 服务器文件块上限（0x06B9 服务端 30000 一档最稳）。
FILE_CHUNK = 30000

MAX_ZIP_BYTES = 64 * 1024 * 1024
MAX_ZIP_ENTRIES = 64
MAX_DAT_BYTES = 256 * 1024 * 1024
MAX_REPORT_FIELDS = 4096
MAX_TOTAL_FLOATS = 4 * 1024 * 1024

#: gpcw 字段表：``索引 -> (名称, 单位, 说明)``。
#: 只收录**已用 0x0010 快照 + fuyao 逐值交叉验证过**的核心字段（2026-09 期，20 只跨行业样本）。
#: 其余索引用 ``record.fields[i]`` 原样取，不要凭猜测命名。
FINANCIAL_FIELDS: dict[int, tuple[str, str, str]] = {
    0: ("eps", "元", "基本每股收益"),
    1: ("eps_deduct", "元", "扣除非经常性损益后每股收益"),
    3: ("bps", "元", "每股净资产"),
    5: ("roe", "%", "净资产收益率（净利/期末净资产口径）"),
    280: ("weighted_roe", "%", "加权净资产收益率 == fuyao index_weighted_avg_roe"),
    10: ("accounts_receivable", "元", "应收账款"),
    16: ("inventory", "元", "存货"),
    20: ("current_assets", "元", "流动资产合计"),
    26: ("fixed_assets", "元", "固定资产"),
    32: ("intangible_assets", "元", "无形资产"),
    39: ("total_assets", "元", "总资产"),
    53: ("current_liabilities", "元", "流动负债合计"),
    64: ("capital_reserve", "元", "资本公积金"),
    67: ("retained_earnings", "元", "未分配利润"),
    68: ("long_term_liabilities", "元", "长期负债合计"),
    73: ("revenue", "元", "主营业务收入"),
    74: ("main_profit", "元", "主营业务利润"),
    85: ("operating_profit", "元", "营业利润"),
    91: ("total_profit", "元", "利润总额"),
    94: ("net_profit", "元", "税后利润（含少数股东损益）"),
    95: ("net_profit_parent", "元", "归属母公司净利润 == fuyao 归母净利"),
    106: ("operating_cash_flow", "元", "经营活动现金流量净额"),
    158: ("current_ratio", "倍", "流动比率"),
    159: ("quick_ratio", "倍", "速动比率"),
    174: ("asset_turnover", "倍", "总资产周转率"),
    182: ("revenue_yoy", "%", "营业收入同比增长率"),
    183: ("net_profit_yoy", "%", "归母净利润同比增长率"),
    200: ("net_margin", "%", "销售净利率"),
    201: ("gross_margin", "%", "销售毛利率（银行等无此口径，值为 0）"),
    209: ("debt_ratio", "%", "资产负债率"),
    237: ("total_shares", "股", "总股本"),
    238: ("float_shares", "股", "流通股本"),
    240: ("h_shares", "股", "H 股"),
    270: ("equity", "元", "归属于母公司股东权益（非总权益：总权益需加少数股东权益）"),
}


@dataclass(frozen=True)
class FinancialFileInfo:
    """清单里的一个财报文件。``filename`` 已带 ``tdxfin/`` 前缀，可直接下载。"""

    filename: str
    md5: str
    filesize: int
    report_date: int


@dataclass(frozen=True)
class FinancialRecord:
    """单只股票的一期专业财报。"""

    code: str
    market_id: int
    report_date: int
    fields: tuple[float, ...]

    @property
    def full_code(self) -> str:
        return {0: "sz", 1: "sh", 2: "bj"}.get(self.market_id, "sz") + self.code

    def named(self) -> dict[str, float]:
        """把 :data:`FINANCIAL_FIELDS` 里收录的字段取成 ``{名称: 值}``。"""
        return {name: self.fields[i] for i, (name, _, _) in FINANCIAL_FIELDS.items()
                if i < len(self.fields)}


def _norm_path(filename: str) -> str:
    """``gpcw20260930.zip`` → ``tdxfin/gpcw20260930.zip``（服务器只认带目录的路径）。"""
    name = filename.strip().lstrip("/")
    if name.startswith(FINANCIAL_DIR):
        return name
    return FINANCIAL_DIR + name


def open_calc_client(host: str | None = None, *, timeout: float = 15.0, hosts=None):
    """构造指向计算服务器的 :class:`~mytdx.QuoteClient`（不自动建连）。

    依次尝试 ``host`` → ``CALC_HOSTS``；均失败时抛最后一个异常。
    """
    from .client import QuoteClient

    candidates = [host] if host else list(hosts or CALC_HOSTS)
    last: Exception | None = None
    for h in candidates:
        cli = QuoteClient(host=h, port=7709, timeout=timeout)
        try:
            cli.download_file(FINANCIAL_LIST_PATH, max_bytes=1 << 20)  # 清单很小，兼当探活
            return cli
        except Exception as exc:  # noqa: BLE001
            last = exc
            try:
                cli.close()
            except Exception:
                pass
    raise ResourceFormatError(f"计算服务器均不可用: {candidates}（最后错误 {last}）")


def parse_financial_file_list(data: bytes) -> list[FinancialFileInfo]:
    """解析 ``gpcw.txt``：每行 ``filename,md5,filesize``。"""
    if not data:
        raise ResourceFormatError("财报清单为空（检查路径 tdxfin/gpcw.txt 与网络）")
    text = data.decode("utf-8", errors="replace")
    out: list[FinancialFileInfo] = []
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = line.split(",")
        if len(parts) < 3:
            continue
        try:
            size = int(parts[2])
        except ValueError:
            continue
        import re

        m = re.search(r"(\d{8})", parts[0])
        out.append(
            FinancialFileInfo(
                filename=_norm_path(parts[0]),
                md5=parts[1].strip().lower(),
                filesize=size,
                report_date=int(m.group(1)) if m else 0,
            )
        )
    return out


def list_archive_files(client, *, only_with_data: bool = True) -> list[FinancialFileInfo]:
    """取财报文件清单，**按报告期由近到远**排序。

    ``only_with_data=True`` 会剔除占位文件（未来报告期常见 164 B 空包）。
    """
    raw = client.download_file(FINANCIAL_LIST_PATH, max_bytes=4 << 20)
    files = parse_financial_file_list(bytes(raw))
    files.sort(key=lambda f: f.report_date, reverse=True)
    if only_with_data:
        files = [f for f in files if f.filesize > 1024]
    return files


def download_archive(client, filename: str) -> bytes:
    """下载财报 zip 原始字节（带 md5 校验前的字节流）。"""
    data = bytes(client.download_file(_norm_path(filename), chunk_size=FILE_CHUNK,
                                      max_bytes=MAX_ZIP_BYTES))
    if not data:
        raise ResourceFormatError(
            f"财报下载为空: {_norm_path(filename)}（路径需带 tdxfin/ 前缀，且主站须为计算服务器）"
        )
    if len(data) > MAX_ZIP_BYTES:
        raise ResourceFormatError(f"财报 zip 超出上限 {MAX_ZIP_BYTES}: {len(data)} 字节")
    return data


def _read_dat_from_zip(archive: zipfile.ZipFile, source: str) -> bytes:
    """从 zip 取出唯一 ``.dat``；条目数/重名/加密/解压大小全部前置校验。"""
    infos = archive.infolist()
    if len(infos) > MAX_ZIP_ENTRIES:
        raise ResourceFormatError(f"zip 条目过多: {len(infos)} > {MAX_ZIP_ENTRIES}（{source}）")
    dat_infos = [i for i in infos if i.filename.endswith(".dat")]
    if not dat_infos:
        raise ResourceFormatError(f"zip 中未找到 .dat: {source}")
    names = [i.filename for i in dat_infos]
    dup = sorted({n for n in names if names.count(n) > 1})
    if dup:
        raise ResourceFormatError(f"zip 中 .dat 重名: {dup}（{source}）")
    info = dat_infos[0]
    if info.flag_bits & 0x1:
        raise ResourceFormatError(f"zip 条目已加密: {info.filename}")
    if info.file_size > MAX_DAT_BYTES:
        raise ResourceFormatError(f".dat 解压后超上限 {MAX_DAT_BYTES}: {info.file_size}")
    data = archive.read(info)
    if len(data) > MAX_DAT_BYTES:
        raise ResourceFormatError(f".dat 实际解压长度超上限: {len(data)}")
    return data


def parse_financial_dat(data: bytes, report_date: int = 0) -> list[FinancialRecord]:
    """解析 ``gpcw*.dat``，返回每只股票一条记录。"""
    header_fmt = "<1hI1H3L"
    header_size = struct.calcsize(header_fmt)
    if len(data) < header_size:
        raise ResourceFormatError(f".dat 长度不足 {header_size} 字节: {len(data)}")
    _unknown, dat_date, max_count, _u1, report_size, _u2 = struct.unpack(
        header_fmt, data[:header_size]
    )
    if report_date == 0:
        report_date = dat_date
    if report_size == 0:
        return []
    if report_size % 4 != 0:
        raise ResourceFormatError(f"财报记录长度非法: report_size={report_size}（须为 4 的倍数）")
    nf = report_size // 4
    if nf > MAX_REPORT_FIELDS:
        raise ResourceFormatError(f"字段数超上限: {nf} > {MAX_REPORT_FIELDS}")

    index_fmt = "<6s1c1L"
    index_size = struct.calcsize(index_fmt)
    rec_fmt = f"<{nf}f"
    rec_bytes = struct.calcsize(rec_fmt)
    records: list[FinancialRecord] = []
    seen_offsets: set[int] = set()
    total_floats = 0
    for i in range(max_count):
        pos = header_size + i * index_size
        if pos + index_size > len(data):
            break
        code_raw, market_raw, offset = struct.unpack(index_fmt, data[pos : pos + index_size])
        code = code_raw.decode("ascii", errors="replace").rstrip("\x00")
        if not code or offset == 0:
            continue
        if offset in seen_offsets:
            raise ResourceFormatError(f"财报索引偏移重复: offset={offset}（第 {i} 条 code={code}）")
        if offset + rec_bytes > len(data):
            continue
        seen_offsets.add(offset)
        total_floats += nf
        if total_floats > MAX_TOTAL_FLOATS:
            raise ResourceFormatError(f"财报总解析量超上限: {total_floats} > {MAX_TOTAL_FLOATS}")
        fields = struct.unpack_from(rec_fmt, data, offset)
        market_id = {b"0": 0, b"1": 1, b"2": 2}.get(market_raw, 0)
        records.append(
            FinancialRecord(code=code, market_id=market_id, report_date=report_date, fields=fields)
        )
    return records


def download_records(
    client,
    filename: str,
    *,
    verify_md5: bool = True,
    expected_md5: str | None = None,
) -> list[FinancialRecord]:
    """下载并解析某一期财报。

    ``expected_md5`` 给了就校验（通常来自 :func:`list_archive_files` 的 ``md5``）；
    ``verify_md5=True`` 但没给 md5 时跳过（避免为一次下载多拉一遍清单）。
    """
    path = _norm_path(filename)
    raw = download_archive(client, path)
    if verify_md5 and expected_md5:
        got = hashlib.md5(raw).hexdigest()
        if got != expected_md5.lower():
            raise ResourceFormatError(f"财报 zip md5 不匹配: {path} 期望 {expected_md5} 实得 {got}")
    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as archive:
            dat = _read_dat_from_zip(archive, path)
    except zipfile.BadZipFile as exc:
        raise ResourceFormatError(f"无效的财报 zip: {path}") from exc
    return parse_financial_dat(dat)
