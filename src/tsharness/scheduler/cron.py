"""Schedules: a 5-field cron expression (names, ranges, lists, steps and @macros) or a plain interval ("15m", "6h",
"1d"), evaluated in an IANA timezone. Also converts a schedule to Quartz (what Databricks Jobs use) and describes it in
plain words for the UI and the agent."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

MONTHS = {n: i for i, n in enumerate(["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"], 1)}
DAYS = {n: i for i, n in enumerate(["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"])}
DAY_NAMES = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"]
MACROS = {"@hourly": "0 * * * *", "@daily": "0 0 * * *", "@midnight": "0 0 * * *", "@weekly": "0 0 * * 0",
          "@monthly": "0 0 1 * *", "@yearly": "0 0 1 1 *", "@annually": "0 0 1 1 *"}
FIELDS = [("minute", 0, 59, {}), ("hour", 0, 23, {}), ("day of month", 1, 31, {}), ("month", 1, 12, MONTHS), ("day of week", 0, 7, DAYS)]
INTERVAL_RE = re.compile(r"^\s*(?:every\s+)?(\d+)\s*(m|min|mins|minutes?|h|hrs?|hours?|d|days?)\s*$", re.I)


class ScheduleError(ValueError):
    """A schedule that cannot be parsed, never fires, or cannot be expressed on the chosen backend."""


def zone(tz: str | None) -> ZoneInfo:
    try:
        return ZoneInfo(tz or "UTC")
    except (ZoneInfoNotFoundError, ValueError) as e:
        raise ScheduleError(f"unknown timezone {tz!r} (use an IANA name like 'UTC', 'Europe/London', 'Asia/Kolkata')") from e


def _num(tok: str, names: dict[str, int], lo: int, hi: int, what: str) -> int:
    t = tok.strip().upper()
    if t.isdigit():
        v = int(t)
    elif t[:3] in names:
        v = names[t[:3]]
    else:
        raise ScheduleError(f"bad {what} value {tok!r}")
    if not lo <= v <= hi:
        raise ScheduleError(f"{what} {v} is outside {lo}-{hi}")
    return v


def _field(expr: str, lo: int, hi: int, names: dict[str, int], what: str) -> frozenset[int]:
    out: set[int] = set()
    for part in expr.split(","):
        step = 1
        if "/" in part:
            part, s = part.split("/", 1)
            if not s.isdigit() or int(s) < 1:
                raise ScheduleError(f"bad step {s!r} in {what}")
            step = int(s)
        if part in ("*", "?"):
            a, b = lo, hi
        elif "-" in part:
            x, y = part.split("-", 1)
            a, b = _num(x, names, lo, hi, what), _num(y, names, lo, hi, what)
            if a > b:
                raise ScheduleError(f"range {part!r} in {what} runs backwards")
        else:
            a = _num(part, names, lo, hi, what)
            b = hi if step > 1 else a
        out.update(range(a, b + 1, step))
    if what == "day of week" and 7 in out:  # 7 is Sunday too
        out.discard(7)
        out.add(0)
    return frozenset(out)


def _exists(t: datetime) -> bool:
    """False for wall-clock times skipped by a DST jump (they do not exist in that zone)."""
    back = t.astimezone(UTC).astimezone(t.tzinfo)
    return back.replace(tzinfo=None) == t.replace(tzinfo=None)


@dataclass(frozen=True)
class Cron:
    expr: str
    minutes: frozenset[int]
    hours: frozenset[int]
    days: frozenset[int]
    months: frozenset[int]
    weekdays: frozenset[int]
    dom_any: bool
    dow_any: bool

    @classmethod
    def parse(cls, expr: str) -> Cron:
        e = MACROS.get(expr.strip().lower(), expr.strip())
        parts = e.split()
        if len(parts) != 5:
            raise ScheduleError("a cron schedule has 5 fields: minute hour day-of-month month day-of-week (e.g. '0 6 * * MON' = Mondays at 06:00)")
        sets = [_field(p, lo, hi, names, what) for p, (what, lo, hi, names) in zip(parts, FIELDS, strict=True)]
        return cls(" ".join(parts), *sets, dom_any=parts[2] in ("*", "?"), dow_any=parts[4] in ("*", "?"))

    def _day_ok(self, d: datetime) -> bool:
        dom_ok, dow_ok = d.day in self.days, (d.isoweekday() % 7) in self.weekdays
        if self.dom_any and self.dow_any:
            return True
        if self.dom_any:
            return dow_ok
        if self.dow_any:
            return dom_ok
        return dom_ok or dow_ok  # classic cron: either one matches when both are restricted

    def next_after(self, after: datetime) -> datetime:
        """The first fire time strictly after ``after`` (an aware datetime), in ``after``'s timezone."""
        t = (after + timedelta(minutes=1)).replace(second=0, microsecond=0)
        hours, minutes = sorted(self.hours), sorted(self.minutes)
        for _ in range(366 * 6):
            if t.month in self.months and self._day_ok(t):
                for h in hours:
                    if h < t.hour:
                        continue
                    for m in minutes:
                        if h == t.hour and m < t.minute:
                            continue
                        cand = t.replace(hour=h, minute=m)
                        if _exists(cand):
                            return cand
            t = (t + timedelta(days=1)).replace(hour=0, minute=0)
        raise ScheduleError(f"cron {self.expr!r} never fires")


@dataclass(frozen=True)
class Interval:
    seconds: int
    text: str

    @classmethod
    def parse(cls, text: str) -> Interval:
        m = INTERVAL_RE.match(text or "")
        if not m:
            raise ScheduleError(f"bad interval {text!r}: use e.g. '15m', '6h' or '1d'")
        n, unit = int(m.group(1)), m.group(2).lower()[0]
        secs = n * {"m": 60, "h": 3600, "d": 86400}[unit]
        if secs < 60:
            raise ScheduleError("the shortest interval is one minute")
        return cls(secs, f"{n}{unit}")

    def next_after(self, after: datetime, anchor: datetime) -> datetime:
        if after < anchor:
            return anchor
        k = int((after - anchor).total_seconds() // self.seconds) + 1
        return anchor + timedelta(seconds=k * self.seconds)


class Schedule:
    """A job's schedule: exactly one of ``cron`` or ``every``, in ``tz``."""

    def __init__(self, cron: str | None = None, every: str | None = None, tz: str | None = "UTC"):
        if bool(cron) == bool(every):
            raise ScheduleError("give either a cron expression or an interval ('every'), not both")
        self.tz = zone(tz)
        self.tz_name = tz or "UTC"
        self.cron = Cron.parse(cron) if cron else None
        self.every = Interval.parse(every) if every else None

    def next_after(self, after: datetime, anchor: datetime | None = None) -> datetime:
        after = after.astimezone(self.tz)
        if self.cron:
            return self.cron.next_after(after)
        assert self.every
        return self.every.next_after(after, (anchor or after).astimezone(self.tz))

    def upcoming(self, n: int = 5, after: datetime | None = None, anchor: datetime | None = None) -> list[datetime]:
        t = after or datetime.now(UTC)
        out = []
        for _ in range(n):
            t = self.next_after(t, anchor)
            out.append(t)
        return out

    def describe(self) -> str:
        if self.every:
            n, unit = int(self.every.text[:-1]), self.every.text[-1]
            word = {"m": "minute", "h": "hour", "d": "day"}[unit]
            return f"every {word}" if n == 1 else f"every {n} {word}s"
        assert self.cron
        return describe_cron(self.cron.expr) + ("" if self.tz_name in ("UTC", "Etc/UTC") else f" ({self.tz_name})")

    def to_quartz(self) -> str:
        """Quartz cron (seconds first; '?' in one of day-of-month / day-of-week), as Databricks Jobs expect."""
        if self.every:
            s = self.every.seconds
            if s % 86400 == 0 and s == 86400:
                return "0 0 0 * * ?"
            if s % 3600 == 0 and s < 86400 and 24 % (s // 3600) == 0:
                return f"0 0 */{s // 3600} * * ?"
            if s < 3600 and 60 % (s // 60) == 0:
                return f"0 */{s // 60} * * * ?"
            raise ScheduleError(f"an interval of {self.every.text} cannot run on a Databricks schedule: use a cron expression")
        assert self.cron
        m, h, dom, mon, dow = self.cron.expr.split()
        if self.cron.dom_any and self.cron.dow_any:
            dom, dow = "*", "?"
        elif self.cron.dow_any:
            dow = "?"
        elif self.cron.dom_any:
            dom = "?"
            dow = _quartz_dow(dow)
        else:
            raise ScheduleError("Databricks schedules cannot restrict both the day of the month and the day of the week")
        return f"0 {m} {h} {dom} {mon} {dow}"


def _quartz_dow(expr: str) -> str:
    names = ["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"]

    def one(tok: str) -> str:
        t = tok.strip().upper()
        if t.isdigit():
            return names[int(t) % 7]
        if t[:3] in DAYS:
            return t[:3]
        raise ScheduleError(f"bad day of week {tok!r}")

    out = []
    for part in expr.split(","):
        if "/" in part:
            raise ScheduleError("day-of-week steps (like */2) cannot run on a Databricks schedule")
        out.append("-".join(one(x) for x in part.split("-")))
    return ",".join(out)


def describe_cron(expr: str) -> str:
    """Plain words for the common shapes; the expression itself otherwise."""
    m, h, dom, mon, dow = expr.split()
    at = f"{int(h):02d}:{int(m):02d}" if m.isdigit() and h.isdigit() else None
    if m.startswith("*/") and h == "*" and dom == mon == dow == "*":
        n = int(m[2:])
        return "every minute" if n == 1 else f"every {n} minutes"
    if m.isdigit() and h == "*" and dom == mon == dow == "*":
        return f"every hour at :{int(m):02d}"
    if m.isdigit() and h.startswith("*/") and dom == mon == dow == "*":
        return f"every {int(h[2:])} hours at :{int(m):02d}"
    if at and dom == "*" and mon == "*":
        if dow == "*":
            return f"every day at {at}"
        days = sorted(_field(dow, 0, 7, DAYS, "day of week"))
        if days == [1, 2, 3, 4, 5]:
            return f"every weekday (Mon–Fri) at {at}"
        if days == [0, 6]:
            return f"every weekend day at {at}"
        return f"every {', '.join(DAY_NAMES[d] for d in days)} at {at}"
    if at and mon == "*" and dow == "*" and dom.isdigit():
        return f"on day {int(dom)} of every month at {at}"
    return f"cron {expr}"
