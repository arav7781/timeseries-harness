"""GS1 identifiers: check digits (GTIN/GLN/SSCC), EPC URNs (SGTIN, SSCC, SGLN, PGLN), element strings and Digital Link.

These are the identifiers used on serialized pharma packs (DSCSA / EU FMD): the product identifier is
GTIN + serial (+ lot + expiry). Everything here is pure, deterministic validation and conversion.
"""

from __future__ import annotations

import re
from datetime import date
from typing import Any
from urllib.parse import parse_qs, urlparse


def check_digit(body: str) -> int:
    """GS1 mod-10 check digit for the digits *without* the check digit (weights 3,1,3,... from the right)."""
    if not body.isdigit():
        raise ValueError(f"not numeric: {body!r}")
    total = sum(int(d) * (3 if i % 2 == 0 else 1) for i, d in enumerate(reversed(body)))
    return (10 - total % 10) % 10


def is_valid(code: str, lengths: tuple[int, ...]) -> bool:
    code = str(code).strip()
    return code.isdigit() and len(code) in lengths and check_digit(code[:-1]) == int(code[-1])


def valid_gtin(code: str) -> bool:
    return is_valid(code, (8, 12, 13, 14))


def valid_gln(code: str) -> bool:
    return is_valid(code, (13,))


def valid_sscc(code: str) -> bool:
    return is_valid(code, (18,))


def gtin14(code: str) -> str:
    code = str(code).strip()
    if not valid_gtin(code):
        raise ValueError(f"invalid GTIN {code!r}")
    return code.zfill(14)


def make_gtin(company_prefix: str, item_ref: str, indicator: str = "0") -> str:
    body = (indicator + company_prefix + item_ref)
    if len(body) != 13:
        raise ValueError("indicator + company prefix + item reference must be 13 digits")
    return body + str(check_digit(body))


def make_gln(company_prefix: str, location_ref: str) -> str:
    body = company_prefix + location_ref
    if len(body) != 12:
        raise ValueError("company prefix + location reference must be 12 digits")
    return body + str(check_digit(body))


def make_sscc(company_prefix: str, serial_ref: str, extension: str = "0") -> str:
    body = extension + company_prefix + serial_ref
    if len(body) != 17:
        raise ValueError("extension + company prefix + serial reference must be 17 digits")
    return body + str(check_digit(body))


# ---- EPC URNs (tag-encoding independent "pure identity" URIs) -----------------------------------------------------
_SGTIN = re.compile(r"^urn:epc:id:sgtin:(\d+)\.(\d+)\.(.+)$")
_SSCC = re.compile(r"^urn:epc:id:sscc:(\d+)\.(\d+)$")
_SGLN = re.compile(r"^urn:epc:id:sgln:(\d+)\.(\d*)\.(.*)$")
_PGLN = re.compile(r"^urn:epc:id:pgln:(\d+)\.(\d*)$")
_LGTIN = re.compile(r"^urn:epc:class:lgtin:(\d+)\.(\d+)\.(.+)$")


def sgtin_urn(gtin: str, serial: str, company_prefix_len: int = 7) -> str:
    g = gtin14(gtin)
    indicator, prefix, item = g[0], g[1 : 1 + company_prefix_len], g[1 + company_prefix_len : 13]
    return f"urn:epc:id:sgtin:{prefix}.{indicator}{item}.{serial}"


def sscc_urn(sscc: str, company_prefix_len: int = 7) -> str:
    if not valid_sscc(sscc):
        raise ValueError(f"invalid SSCC {sscc!r}")
    ext, prefix, ref = sscc[0], sscc[1 : 1 + company_prefix_len], sscc[1 + company_prefix_len : 17]
    return f"urn:epc:id:sscc:{prefix}.{ext}{ref}"


def sgln_urn(gln: str, extension: str = "0", company_prefix_len: int = 7) -> str:
    return f"urn:epc:id:sgln:{gln[:company_prefix_len]}.{gln[company_prefix_len:12]}.{extension}"


def parse_epc(uri: str) -> dict[str, Any]:
    """Parse an EPC pure-identity URI into its GS1 key. Returns {scheme, key, serial?, valid}."""
    uri = str(uri).strip()
    if m := _SGTIN.match(uri):
        prefix, ind_item, serial = m.groups()
        body = ind_item[0] + prefix + ind_item[1:]
        if len(body) != 13:
            return {"scheme": "sgtin", "key": None, "serial": serial, "valid": False, "error": "bad length"}
        gtin = body + str(check_digit(body))
        return {"scheme": "sgtin", "key": gtin, "gtin": gtin, "serial": serial, "valid": True}
    if m := _SSCC.match(uri):
        prefix, ext_ref = m.groups()
        body = ext_ref[0] + prefix + ext_ref[1:]
        if len(body) != 17:
            return {"scheme": "sscc", "key": None, "valid": False, "error": "bad length"}
        sscc = body + str(check_digit(body))
        return {"scheme": "sscc", "key": sscc, "sscc": sscc, "valid": True}
    if m := _SGLN.match(uri):
        prefix, loc, ext = m.groups()
        body = prefix + loc
        if len(body) != 12:
            return {"scheme": "sgln", "key": None, "valid": False, "error": "bad length"}
        gln = body + str(check_digit(body))
        return {"scheme": "sgln", "key": gln, "gln": gln, "extension": ext, "valid": True}
    if m := _PGLN.match(uri):
        prefix, loc = m.groups()
        body = prefix + loc
        if len(body) != 12:
            return {"scheme": "pgln", "key": None, "valid": False, "error": "bad length"}
        gln = body + str(check_digit(body))
        return {"scheme": "pgln", "key": gln, "gln": gln, "valid": True}
    if m := _LGTIN.match(uri):
        prefix, ind_item, lot = m.groups()
        body = ind_item[0] + prefix + ind_item[1:]
        gtin = body + str(check_digit(body)) if len(body) == 13 else None
        return {"scheme": "lgtin", "key": gtin, "gtin": gtin, "lot": lot, "valid": gtin is not None}
    if uri.startswith("http") and "/01/" in uri:
        dl = parse_digital_link(uri)
        return {"scheme": "digital_link", "key": dl.get("01"), "gtin": dl.get("01"), "serial": dl.get("21"),
                "lot": dl.get("10"), "valid": bool(dl.get("01")) and valid_gtin(dl["01"])}
    return {"scheme": "unknown", "key": uri, "valid": False}


# ---- element strings / Digital Link ---------------------------------------------------------------------------------
_AI_FIXED = {"00": 18, "01": 14, "02": 14, "11": 6, "13": 6, "15": 6, "17": 6, "414": 13}
_AI_VAR = {"10", "21", "240", "400"}
AI_NAMES = {"00": "sscc", "01": "gtin", "10": "lot", "11": "production_date", "17": "expiry", "21": "serial",
            "414": "gln", "400": "po"}


def parse_element_string(s: str) -> dict[str, str]:
    """Parse a human-readable GS1 element string like '(01)00614141123452(21)ABC(10)L1(17)261231'."""
    out: dict[str, str] = {}
    for ai, val in re.findall(r"\((\d{2,4})\)([^(]+)", s):
        out[ai] = val.strip()
    if not out and s.isdigit() is False and "\x1d" in s:  # raw scanner data with FNC1 separators
        rest = s
        while rest:
            ai = next((a for a in sorted({*_AI_FIXED, *_AI_VAR}, key=len, reverse=True) if rest.startswith(a)), None)
            if ai is None:
                break
            rest = rest[len(ai):]
            if ai in _AI_FIXED:
                out[ai], rest = rest[: _AI_FIXED[ai]], rest[_AI_FIXED[ai]:]
            else:
                val, _, rest = rest.partition("\x1d")
                out[ai] = val
    return out


def parse_digital_link(url: str) -> dict[str, str]:
    u = urlparse(url)
    parts = [p for p in u.path.split("/") if p]
    out: dict[str, str] = {}
    for i in range(len(parts) - 1):
        if parts[i] in {"01", "10", "21", "00", "414", "17"}:
            out[parts[i]] = parts[i + 1]
    for k, v in parse_qs(u.query).items():
        out[k] = v[0]
    return out


def yymmdd(s: str) -> date | None:
    """GS1 date (YYMMDD; DD=00 means end of month)."""
    if not s or len(s) != 6 or not s.isdigit():
        return None
    yy, mm, dd = int(s[:2]), int(s[2:4]), int(s[4:])
    year = 2000 + yy if yy < 51 else 1900 + yy
    if dd == 0:
        import calendar

        dd = calendar.monthrange(year, mm)[1]
    try:
        return date(year, mm, dd)
    except ValueError:
        return None


def ndc_from_gtin(gtin: str) -> str | None:
    """US pharma GTINs embed the 10-digit NDC after the '03' prefix: 0 + 03 + NDC10 + check."""
    g = gtin14(gtin)
    return g[3:13] if g[1:3] == "03" else None
