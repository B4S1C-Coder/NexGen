from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from typing import Callable

LEVELS = {
    "TRACE": "DEBUG", "DEBUG": "DEBUG", "INFO": "INFO", "NOTICE": "INFO", "WARN": "WARN", "WARNING": "WARN",
    "ERR": "ERROR", "ERROR": "ERROR", "SEVERE": "ERROR", "FATAL": "FATAL", "CRIT": "FATAL", "CRITICAL": "FATAL",
    "PANIC": "FATAL", "ALERT": "FATAL", "EMERG": "FATAL", "FAILURE": "ERROR",
}
SEVERITY = {"DEBUG": 0, "INFO": 1, "WARN": 2, "ERROR": 3, "FATAL": 4}
MONTHS = {m: i for i, m in enumerate("Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split(), 1)}

ISO = r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:[.,]\d+)?(?:Z|[+-]\d{2}:?\d{2})?"
NEXGEN = re.compile(rf"^(?P<ts>{ISO})\s+\[?(?P<level>[A-Za-z]+)\]?\s+\[?(?P<service>[\w.-]+)\]?:?\s+(?P<msg>.*)$")
NEXGEN_ALT = re.compile(rf"^(?P<ts>{ISO})\s+(?P<service>[\w.-]+)\s+\[?(?P<level>[A-Z]+)\]?:?\s+(?P<msg>.*)$")
HDFS = re.compile(r"^(?P<date>\d{6})\s+(?P<time>\d{6})\s+(?P<pid>\d+)\s+(?P<level>[A-Z]+)\s+(?P<component>[\w.$]+):\s+(?P<msg>.*)$")
BGL = re.compile(r"^(?P<label>\S+)\s+(?P<epoch>\d{9,10})\s+\S+\s+(?P<node>\S+)\s+\S+\s+\S+\s+(?P<type>RAS|\w+)\s+(?P<component>\S+)\s+(?P<level>[A-Z]+)\s+(?P<msg>.*)$")
SYSLOG = re.compile(r"^(?P<mon>[A-Z][a-z]{2})\s+(?P<day>\d{1,2})\s+(?P<time>\d{2}:\d{2}:\d{2})\s+(?P<host>\S+)\s+(?P<proc>[\w./-]+)(?:\[(?P<pid>\d+)\])?:\s+(?P<msg>.*)$")
ACCESS = re.compile(r'^(?P<ip>\S+) \S+ \S+ \[(?P<ts>[^\]]+)\] "(?P<method>[A-Z]+) (?P<path>\S+)[^"]*" (?P<status>\d{3}) (?P<size>\S+)')
LEVEL_WORD = re.compile(r"\b(TRACE|DEBUG|INFO|NOTICE|WARN(?:ING)?|ERROR|ERR|SEVERE|FATAL|CRIT(?:ICAL)?|PANIC)\b", re.I)
TRACE = re.compile(r"\b(?:trace[_.-]?id|traceid|request[_.-]?id)[=:\s\"]+([\w-]{6,})", re.I)


def normalise_level(raw: str | None, message: str = "") -> str:
    if raw and raw.upper() in LEVELS:
        return LEVELS[raw.upper()]
    hit = LEVEL_WORD.search(message)
    if hit:
        return LEVELS[hit.group(1).upper()]
    if re.search(r"\b(exception|traceback|failed|failure|refused|timed? ?out|unreachable|denied)\b", message, re.I):
        return "ERROR"
    return "INFO"


def _iso(value: str) -> datetime:
    value = value.replace(",", ".").replace(" ", "T", 1)
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    parsed = datetime.fromisoformat(value)
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _record(ts: datetime | None, service: str | None, level: str, message: str, **extra) -> dict:
    record = {
        "@timestamp": (ts or datetime.now(timezone.utc)).astimezone(timezone.utc).isoformat(),
        "service.name": (service or "unknown").lower(),
        "log.level": level,
        "message": message.strip(),
    }
    trace = TRACE.search(message)
    if trace:
        record["trace.id"] = trace.group(1)
    record.update({k.replace("__", "."): v for k, v in extra.items() if v not in (None, "")})
    return record


def parse_json(line: str, service: str | None) -> dict | None:
    if not line.startswith("{"):
        return None
    try:
        data = json.loads(line)
    except ValueError:
        return None
    flat: dict = {}

    def walk(prefix: str, value) -> None:
        if isinstance(value, dict):
            for k, v in value.items():
                walk(f"{prefix}{k}.", v)
        else:
            flat[prefix[:-1]] = value

    walk("", data)
    message = str(flat.pop("message", flat.pop("msg", flat.pop("log", line))))
    ts_raw = flat.pop("@timestamp", None) or flat.pop("timestamp", None) or flat.pop("time", None) or flat.pop("ts", None)
    try:
        ts = _iso(str(ts_raw)) if ts_raw else None
    except ValueError:
        ts = None
    level = normalise_level(str(flat.pop("log.level", flat.pop("level", flat.pop("severity", ""))) or ""), message)
    svc = flat.pop("service.name", None) or flat.pop("service", None) or flat.pop("app", None) or service
    record = _record(ts, svc, level, message)
    for key, value in flat.items():
        if isinstance(value, (str, int, float, bool)) and key not in record:
            record[key] = value
    return record


def parse_nexgen(line: str, service: str | None) -> dict | None:
    m = NEXGEN.match(line)
    if m and m.group("level").upper() not in LEVELS:
        m = None
    m = m or NEXGEN_ALT.match(line)
    if not m or m.group("level").upper() not in LEVELS:
        return None
    return _record(_iso(m.group("ts")), service or m.group("service"), normalise_level(m.group("level")), m.group("msg"))


def parse_hdfs(line: str, service: str | None) -> dict | None:
    m = HDFS.match(line)
    if not m:
        return None
    ts = datetime.strptime(m.group("date") + m.group("time"), "%y%m%d%H%M%S").replace(tzinfo=timezone.utc)
    block = re.search(r"blk_-?\d+", m.group("msg"))
    return _record(ts, service or "hdfs", normalise_level(m.group("level"), m.group("msg")), m.group("msg"),
                   log__logger=m.group("component"), process__pid=int(m.group("pid")),
                   hdfs__block_id=block.group() if block else None)


def parse_bgl(line: str, service: str | None) -> dict | None:
    m = BGL.match(line)
    if not m:
        return None
    ts = datetime.fromtimestamp(int(m.group("epoch")), tz=timezone.utc)
    return _record(ts, service or "bgl", normalise_level(m.group("level"), m.group("msg")), m.group("msg"),
                   host__name=m.group("node"), log__logger=m.group("component"),
                   label__anomaly=m.group("label") != "-")


def parse_syslog(line: str, service: str | None) -> dict | None:
    m = SYSLOG.match(line)
    if not m:
        return None
    now = datetime.now(timezone.utc)
    hh, mm, ss = map(int, m.group("time").split(":"))
    ts = datetime(now.year, MONTHS.get(m.group("mon"), 1), int(m.group("day")), hh, mm, ss, tzinfo=timezone.utc)
    return _record(ts, service or m.group("proc"), normalise_level(None, m.group("msg")), m.group("msg"),
                   host__name=m.group("host"), process__pid=int(m.group("pid")) if m.group("pid") else None)


def parse_access(line: str, service: str | None) -> dict | None:
    m = ACCESS.match(line)
    if not m:
        return None
    ts = datetime.strptime(m.group("ts"), "%d/%b/%Y:%H:%M:%S %z")
    status = int(m.group("status"))
    level = "ERROR" if status >= 500 else "WARN" if status >= 400 else "INFO"
    message = f'{m.group("method")} {m.group("path")} {status}'
    return _record(ts, service or "web", level, message, http__status_code=status,
                   http__method=m.group("method"), url__path=m.group("path"), client__ip=m.group("ip"))


def parse_generic(line: str, service: str | None) -> dict:
    ts = None
    found = re.search(ISO, line)
    if found:
        try:
            ts = _iso(found.group())
        except ValueError:
            ts = None
    return _record(ts, service, normalise_level(None, line), line)


PARSERS: dict[str, Callable[[str, str | None], dict | None]] = {
    "json": parse_json, "nexgen": parse_nexgen, "hdfs": parse_hdfs, "bgl": parse_bgl,
    "syslog": parse_syslog, "access": parse_access,
}


def detect_format(lines: list[str]) -> str:
    sample = [l for l in lines if l.strip()][:20]
    best, best_hits = "generic", 0
    for name, parser in PARSERS.items():
        hits = 0
        for line in sample:
            try:
                hits += parser(line.strip(), None) is not None
            except ValueError:
                pass
        if hits > best_hits:
            best, best_hits = name, hits
    return best


def parse_lines(lines: list[str], service: str | None = None, fmt: str = "auto") -> tuple[str, list[dict]]:
    fmt = detect_format(lines) if fmt == "auto" else fmt
    parser = PARSERS.get(fmt)
    records = []
    for raw in lines:
        line = raw.rstrip("\n")
        if not line.strip():
            continue
        record = None
        if parser:
            try:
                record = parser(line.strip(), service)
            except ValueError:
                record = None
        records.append(record or parse_generic(line.strip(), service))
    return fmt, records
