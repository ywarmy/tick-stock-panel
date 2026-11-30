"""F10 HTTP 网关（TQLEX :7615）。

单一物理端点 + 多个逻辑 Entry。请求形如::

    POST http://static.tdx.com.cn:7615/TQLEX?Entry=<entry>
    Content-Type: application/json
    {"Params": [...]}

两点关键（对照 eltdx 7615 规格）：

1. Entry 是 **查询参数**（``?Entry=``），不是路径段；写成 ``/TQLEX/<entry>``
   会被网关拒绝（HTTP 502）。
2. CWServ 系列 Entry 参数顺序各不相同；``Params`` 首参错位会得到
   ``ErrorCode: -1005 数据库执行失败``，请按下方各方法注释传参。

响应为 ``{"ErrorCode": 0, "ResultSets": [{"ResultSetKey","ColName","Content"}]}``。
未注册的 Entry 会返回非 JSON 文本（如 ``E|-7202|...功能未注册!``），本模块抛 ``F10Error``。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from .exceptions import F10Error
from .quotes import MARKET_ID

DEFAULT_TQLEX_BASE_URL = "http://static.tdx.com.cn:7615/TQLEX"
DEFAULT_QSID = "tdx"
DEFAULT_HEADERS = {
    "Content-Type": "application/json",
    "Accept": "application/json",
    "User-Agent": "mytdx/1.0",
}


@dataclass
class F10Table:
    key: str
    columns: list[str]
    rows: list[dict] = field(default_factory=list)

    @property
    def count(self) -> int:
        return len(self.rows)


@dataclass
class F10Response:
    entry: str
    request_body: Any
    error_code: int | None
    error_info: str | None
    tables: list[F10Table] = field(default_factory=list)
    raw: dict = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        """ErrorCode 为 0 或缺失时视为成功。"""
        return self.error_code in (None, 0)

    @property
    def rows(self) -> list[dict]:
        """第一张表的行，覆盖最常见单表结果。"""
        return self.tables[0].rows if self.tables else []

    @property
    def result_sets(self) -> list["F10Table"]:
        """tables 的 eltdx 同名别名（F10Table 同形：key/columns/rows），映射层零适配。"""
        return self.tables

    def raise_for_error(self) -> "F10Response":
        if not self.ok:
            raise F10Error(
                f"TQLEX {self.entry} ErrorCode={self.error_code} {self.error_info or ''}".strip(),
                entry=self.entry,
                error_code=self.error_code,
            )
        return self


class F10Client:
    def __init__(
        self,
        base_url: str = DEFAULT_TQLEX_BASE_URL,
        timeout: float = 8.0,
        qsid: str = DEFAULT_QSID,
        headers: dict[str, str] | None = None,
    ) -> None:
        self.base_url = base_url
        self.timeout = timeout
        self.qsid = qsid
        self.headers = dict(DEFAULT_HEADERS)
        if headers:
            self.headers.update(headers)

    # ---- 通用入口 ----

    def call(self, entry: str, params: list[Any] | None = None, body: Any | None = None) -> F10Response:
        """调用任意 TQLEX Entry。传 params（自动包成 ``{"Params": [...]}``）或自定义 body。"""
        if params is not None and body is not None:
            raise ValueError("pass either params or body, not both")
        if body is None:
            body = {"Params": list(params) if params is not None else []}
        return self._post(entry, body)

    def params(self, entry: str, *params: Any) -> F10Response:
        """CWServ 约定：body = {"Params": [...]}。"""
        return self.call(entry, params=list(params))

    def _post(self, entry: str, body: Any) -> F10Response:
        url = f"{self.base_url}?{urlencode({'Entry': entry})}"
        data = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        request = Request(url, data=data, headers=self.headers, method="POST")
        try:
            with urlopen(request, timeout=self.timeout) as response:
                payload = response.read()
        except (HTTPError, URLError, TimeoutError) as exc:
            raise F10Error(
                f"TQLEX request failed for {entry}: {exc}", entry=entry
            ) from exc
        try:
            raw = json.loads(payload.decode("utf-8-sig"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            # 网关对未注册 Entry 返回非 JSON 文本，例如 E|-7202|...功能未注册!
            snippet = payload[:200].decode("utf-8", errors="replace")
            raise F10Error(
                f"TQLEX returned non-JSON for {entry}: {snippet!r}",
                entry=entry,
            ) from exc
        if not isinstance(raw, dict):
            raise F10Error(f"TQLEX returned non-object JSON for {entry}", entry=entry)
        return _parse_response(entry, body, raw)

    # ---- 常用封装（Entry 与参数顺序对照 eltdx 7615 规格）----

    def stock_info(self, code: str) -> F10Response:
        """股票名称/代码/市场。Entry CWServ.tdxf10_gg_comreq, Params=["gpquery", code6]。"""
        return self.params("CWServ.tdxf10_gg_comreq", "gpquery", _code6(code))

    def company_profile(self, code: str, section: str = "8") -> F10Response:
        """公司概况。section=8 发行上市信息，9 指数调入调出。
        Entry CWServ.tdxf10_gg_gsgk, Params=[section, code6, ""]。"""
        return self.params("CWServ.tdxf10_gg_gsgk", str(section), _code6(code), "")

    def finance_report(self, code: str, report_type: str = "zcfzb") -> F10Response:
        """财务报表。report_type: zcfzb 资产负债表 / lrb 利润表 / xjllb 现金流量表。
        Entry CWServ.tdxf10_gg_cwfx, Params=[code6, report_type, ""]。"""
        return self.params("CWServ.tdxf10_gg_cwfx", _code6(code), report_type, "")

    def stock_score(self, code: str, section: str = "pf", arg: str = "") -> F10Response:
        """个股总评。section=pf 综合评分。Entry CWServ.tdxf10_gg_ggzp。"""
        return self.params("CWServ.tdxf10_gg_ggzp", section, _code6(code), arg, "")

    def profit_forecast(self, code: str) -> F10Response:
        """盈利预测评级统计。Entry CWServ.tdxf10_gg_ybpj, Params=[code6, "ylyctj"]。"""
        return self.params("CWServ.tdxf10_gg_ybpj", _code6(code), "ylyctj")

    def dividend_financing(self, code: str, section: str = "fh") -> F10Response:
        """分红融资。section=fh 分红方案历史。Entry CWServ.tdxf10_gg_fhrz。"""
        return self.params("CWServ.tdxf10_gg_fhrz", _code6(code), section)

    def finance_diagnosis(self, code: str, section: str = "yynl", scope: str = "") -> F10Response:
        """财务诊断。Entry CWServ.tdxf10_gg_cwzd, Params=[section, code6, scope]。"""
        return self.params("CWServ.tdxf10_gg_cwzd", section, _code6(code), scope)

    def topic_ids(self, code: str) -> F10Response:
        """股票关联题材 ID 列表。Entry CWServ.tdxf10_gg_comreq, Params=["rdtcgn", code6]。"""

        return self.params("CWServ.tdxf10_gg_comreq", "rdtcgn", _code6(code))

    def hot_topics(self, code: str, section: str = "zttzbkz") -> F10Response:
        """热点题材。Entry CWServ.tdxf10_gg_rdtc, Params=[code6, section]。"""
        return self.params("CWServ.tdxf10_gg_rdtc", _code6(code), section)

    def northbound_holding(
        self, code: str, section: str = "bszj", filter_value: str = "",
        page: int = 1, page_size: int = 20,
    ) -> F10Response:
        """沪深股通持股变化。Entry CWServ.tdxf10_gg_zlcc（page 参数需重复两次）。"""
        return self.params(
            "CWServ.tdxf10_gg_zlcc", _code6(code), section, filter_value,
            str(page), str(page), str(page_size),
        )

    def shareholder_change_plans(
        self, code: str, filter1: str = "", filter2: str = "",
        page: int = 1, page_size: int = 20,
    ) -> F10Response:
        """股东增减持计划。Entry CWServ.tdxf10_gg_gdyj（page 参数需重复两次）。"""
        return self.params(
            "CWServ.tdxf10_gg_gdyj", _code6(code), "gdzjcjh", filter1, filter2,
            str(page), str(page), str(page_size),
        )

    # ---- 个股总评（ggzp）/ 深度分析（sdfx）语义化封装 ----
    # 移植自 eltdx v3.4.7 (531ef52)：HQServ.hq_nlp_tcihq（题材/资金/排名）
    # 与 HQServ.hq_nlp_gpsj（估值/走势）两个 ReqId 式服务。
    # 上游实测（2026-10-22，平安 601318 / 茅台 600519）全部可用。

    def theme_market(
        self,
        code: str,
        req_id: str | int = "200743",
        *,
        page: int = -1,
        page_size: int = 10,
        zq_num: int | str = 30,
        extra: dict[str, Any] | None = None,
    ) -> F10Response:
        """题材概念行情。req_id=200743 为相关板块列表。"""
        payload: dict[str, Any] = {
            "ReqId": str(req_id),
            "setcode": str(_market_id(code)),
            "code": _code6(code),
            "Page": page,
            "PageSize": str(page_size),
            "modname": "mod_tcihq.dll",
        }
        if str(req_id) in {"200740", "200742", "200745", "200747"}:
            payload["zq_num"] = str(zq_num)
        if extra:
            payload.update(extra)
        return self.call("HQServ.hq_nlp_tcihq", body=[payload])

    def valuation(
        self,
        code: str,
        req_id: str | int = "200191",
        *,
        page: int = 0,
        page_size: int = 20,
        extra: dict[str, Any] | None = None,
    ) -> F10Response:
        """估值市场数据。req_id=200191 为估值表。"""
        market_id, _, code6 = _split_market_code(code)
        req_id_text = str(req_id)
        payload: dict[str, Any]
        if req_id_text in {"200191", "200192"}:
            payload = {
                "ReqId": req_id_text,
                "Code": f"{code6}|{market_id}",
                "BeginDate": "0",
                "EndDate": "0",
                "Page": str(page),
                "PageSize": str(page_size),
                "modname": "mod_gpsj.dll",
            }
            if req_id_text == "200192":
                payload.setdefault("Type", "0")
                payload["Page"] = str(page if page != 0 else -1)
                payload["PageSize"] = str(page_size if page_size != 20 else 5)
        elif req_id_text == "200135":
            payload = {
                "ReqId": req_id_text,
                "code": code6,
                "setcode": str(market_id),
                "modname": "mod_gpsj.dll",
            }
        elif req_id_text == "200124":
            payload = {
                "ReqId": req_id_text,
                "code": code6,
                "setcode": str(market_id),
                "sjfw": "1Y",
                "sdate": "",
                "edate": "",
                "zb": "0",
                "hqzq": "0",
                "cwppgz": 1,
                "jglx": 0,
                "Page": page if page != 0 else 1,
                "PageSize": str(page_size if page_size != 20 else 300),
                "modname": "mod_gpsj.dll",
            }
        else:
            payload = {
                "ReqId": req_id_text,
                "code": code6,
                "setcode": str(market_id),
                "modname": "mod_gpsj.dll",
            }
        if extra:
            payload.update(extra)
        return self.call("HQServ.hq_nlp_gpsj", body=[payload])

    def stock_stage_gain(self, code: str, *, days: int | str = 60, page_size: int = 10) -> F10Response:
        """个股阶段涨幅日线序列（hq_nlp_tcihq ReqId 200740）。

        t0 为区间统计（T011 区间涨幅 / T012 区间振幅），
        t1 为日线序列（N001 日期、N002~N010 价格与涨跌幅）。
        days 为回看天数（默认 60）。⚠️ ReqId 200740 必须携带 zq_num，
        否则服务端只返回 t0 统计行、t1 恒空（上游回归实测）。
        """
        return self.theme_market(code, 200740, page_size=page_size, zq_num=days)

    def stock_main_funds(self, code: str, *, days: int | str = 30, page_size: int = 10) -> F10Response:
        """个股主力资金流日序列（hq_nlp_tcihq ReqId 200742）。

        t1 每行：N001 行业名、N002 日期、N003~N006 主力流入/流出/净额/占比。
        """
        return self.theme_market(code, 200742, page_size=page_size, zq_num=days)

    def stock_industry_rank(self, code: str, *, days: int | str = 30, page_size: int = 10) -> F10Response:
        """个股所属行业与行业内排名（hq_nlp_tcihq ReqId 200745）。

        t0 为归属信息：hy_setcode / hy_code / hy_name / cfg_num（行业内标的数）/ rank（排名）；
        t1 为行业指数近期走势（N001 日期 / N002 点位）。
        """
        return self.theme_market(code, 200745, page_size=page_size, zq_num=days)

    def stock_industry_pct_rank(self, code: str, *, days: int | str = 30, page_size: int = 10) -> F10Response:
        """个股在所属行业内的日涨跌幅排名（hq_nlp_tcihq ReqId 200747）。

        t1 每行：N001 日期、N002 嵌套数组 [排名, setcode, code, name, 涨跌幅]。
        """
        return self.theme_market(code, 200747, page_size=page_size, zq_num=days)

    def stock_board_member_quotes(
        self, board_code: str, *, board_market: int = 1, page: int = -1, page_size: int = -1,
    ) -> F10Response:
        """关联板块的成分股行情（hq_nlp_tcihq ReqId 200744）。

        board_code / board_market 为板块代码与市场（如 881001 沪）；
        板块列表可由 theme_market(code, 200743) 获得。
        t1 每行：N001 setcode、N002 code、N003 name、N004/N005 涨跌幅与量比。
        """
        payload = {
            "ReqId": "200744",
            "setcode": str(board_market),
            "code": _code6(board_code),
            "Page": page,
            "PageSize": str(page_size),
            "modname": "mod_tcihq.dll",
        }
        return self.call("HQServ.hq_nlp_tcihq", body=[payload])

    def stock_valuation_percentile(
        self, code: str, kind: str = "0", *, page: int = -1, page_size: int = 5,
    ) -> F10Response:
        """个股估值历史分位（hq_nlp_gpsj ReqId 200192）。

        kind：0 PE(TTM) / 1 PB(MRQ) / 2 市现率 / 3 市销率。
        t1 每行：DATE 日期、value 估值、bfw 百分位。
        """
        return self.valuation(code, 200192, page=page, page_size=page_size, extra={"Type": kind})

    def stock_pepb_percentile(
        self, code: str, indicator: str = "0", *, window: str = "1Y", period: str = "0",
        page: int = 1, page_size: int = 300,
    ) -> F10Response:
        """个股 PE/PB 历史与分位（hq_nlp_gpsj ReqId 200124，深度分析估值带）。

        indicator：0 PE(TTM) / 1 PB(MRQ) / 2 市现率 / 3 市销率；
        window 时间范围（1Y/3Y/5Y/10Y）；period 行情周期（0 日 / 1 周 / 2 月）。
        t0 每行：N001 日期、N002 指标值、N003/N004 分位；
        t1 为区间统计（TotalNum / Min / Mid）。
        """
        return self.valuation(
            code, 200124, page=page, page_size=page_size,
            extra={"sjfw": window, "zb": indicator, "hqzq": period},
        )

    def stock_history_trend(self, code: str) -> F10Response:
        """个股年度历史走势（hq_nlp_gpsj ReqId 200135）。

        t0 每行一个年度（N001 年份、N002~N014 年度涨跌幅与估值）。
        """
        return self.valuation(code, 200135)

    def stock_finance_weights(self, code: str, section: str = "zcfzb") -> F10Response:
        """财务指标权重（CWServ.tdxf10_gg_zxtscwbq，最新提示页）。

        section 为财务报告期 key（由公司概况/财务概况列表给出）。
        实测部分 key 返回空——属数据缺失，调用前建议先取报告期列表。
        """
        return self.params("CWServ.tdxf10_gg_zxtscwbq", _code6(code), section)

    # ---- 兼容旧命名 ----

    def finance_summary(self, code: str, market: str | None = None) -> F10Response:
        """[兼容] 等价于 finance_report(code, "zcfzb")。market 参数已废弃。"""
        return self.finance_report(code)

    def shareholders(self, code: str, market: str | None = None) -> F10Response:
        """[兼容] 等价于 northbound_holding(code)。market 参数已废弃。"""
        return self.northbound_holding(code)


def _market_id(code: str) -> int:
    """A 股市场 ID：sz=0 / sh=1 / bj=2。裸 6 位码按号段推断。"""
    text = str(code).strip().lower()
    if len(text) >= 8 and text[:2] in MARKET_ID:
        return MARKET_ID[text[:2]]
    code6 = _code6(text)
    if code6.startswith(("6", "9")):
        return MARKET_ID["sh"]
    if code6.startswith(("4", "8")):
        return MARKET_ID["bj"]
    return MARKET_ID["sz"]


def _split_market_code(code: str) -> tuple[int, str, str]:
    """返回 (market_id, 前缀, code6)，供 hq_nlp_gpsj 的 Code 字段用。"""
    text = str(code).strip().lower()
    if len(text) >= 8 and text[:2] in MARKET_ID:
        return MARKET_ID[text[:2]], text[:2], _code6(text)
    prefix = {MARKET_ID["sz"]: "sz", MARKET_ID["sh"]: "sh", MARKET_ID["bj"]: "bj"}[_market_id(text)]
    return MARKET_ID[prefix], prefix, _code6(text)


def _code6(code: str) -> str:
    """取 6 位数字代码；兼容 'sz000001' 形式。"""
    text = str(code).strip()
    if len(text) >= 8 and text[:2].isalpha():
        text = text[2:]
    return text[-6:].zfill(6)


def _parse_response(entry: str, request_body: Any, raw: dict) -> F10Response:
    result_sets = raw.get("ResultSets") or []
    if not isinstance(result_sets, list):
        raise F10Error("TQLEX ResultSets must be an array")
    tables: list[F10Table] = []
    for index, item in enumerate(result_sets):
        if not isinstance(item, dict):
            continue
        columns = [str(c) for c in (item.get("ColName") or [])]
        content = item.get("Content") or []
        rows: list[dict] = []
        for row in content:
            values = list(row) if isinstance(row, (list, tuple)) else [row]
            rows.append(_row_dict(columns, values))
        tables.append(
            F10Table(
                key=str(item.get("ResultSetKey") or f"table{index}"),
                columns=columns,
                rows=rows,
            )
        )
    error_code_raw = raw.get("ErrorCode")
    try:
        error_code = int(error_code_raw) if error_code_raw is not None else None
    except (TypeError, ValueError):
        error_code = None
    return F10Response(
        entry=entry,
        request_body=request_body,
        error_code=error_code,
        error_info=raw.get("ErrorInfo"),
        tables=tables,
        raw=raw,
    )


def _row_dict(columns: list[str], values: list) -> dict:
    """重复列名保留后续列：T120, T120 -> T120, T120__2。"""
    out: dict = {}
    seen: dict[str, int] = {}
    for index, value in enumerate(values):
        name = columns[index] if index < len(columns) else f"col{index}"
        seen[name] = seen.get(name, 0) + 1
        if seen[name] > 1:
            name = f"{name}__{seen[name]}"
        out[name] = value
    return out
