"""Read public Seongnam timetable fragments using an existing court inventory."""

import os
import re
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any
from urllib.parse import urlparse

import requests
from bs4 import BeautifulSoup

from crawl_seongnam import BASE_URL, LIST_URL, _parse_timetable


KST = timezone(timedelta(hours=9))
TIMETABLE_URL = f"{BASE_URL}/getTimeTableByDate.do"
REQUEST_TIMEOUT = 10
REQUEST_DELAY = 0.2
_TIME_RANGE = re.compile(r"(\d{1,2}):(\d{2})\s*~\s*(\d{1,2}):(\d{2})")


def _inventory(facilities: dict[str, Any]) -> dict[str, dict]:
    if not isinstance(facilities, dict) or not facilities:
        raise ValueError("missing facility inventory")
    result = {}
    for raw_id, meta in facilities.items():
        fac_id = str(raw_id).removeprefix("seongnam:")
        if (
            not re.fullmatch(r"FAC\d+", fac_id)
            or fac_id in result
            or not isinstance(meta, dict)
            or not isinstance(meta.get("title"), str)
            or not meta["title"].strip()
        ):
            raise ValueError("invalid facility inventory")
        result[fac_id] = dict(meta)
    return result


def _valid_time_range(value: str) -> bool:
    match = _TIME_RANGE.fullmatch(value)
    if not match:
        return False
    h1, m1, h2, m2 = map(int, match.groups())
    return (
        0 <= h1 < 24 and 0 <= m1 < 60
        and 0 <= h2 <= 24 and 0 <= m2 < 60
        and (h2 != 24 or m2 == 0)
        and h1 * 60 + m1 < h2 * 60 + m2
    )


def _checked_slots(response: requests.Response) -> list[dict]:
    if response.status_code != 200:
        raise ValueError("unexpected HTTP status")
    if urlparse(response.url).path in {"/login.do", "/auto_detect.do"}:
        raise ValueError("unexpected timetable route")
    soup = BeautifulSoup(response.text, "html.parser")
    if soup.select_one('input[type="password"], input[name="web_id"], input[name="web_pw"]'):
        raise ValueError("unexpected login form")
    required_headers = {"선택", "회차", "시간", "예약자"}
    for table in soup.select("table"):
        headers = {re.sub(r"\s+", "", th.get_text(" ", strip=True)) for th in table.select("th")}
        if not required_headers.issubset(headers):
            continue
        valid_rows = 0
        for row in table.select("tbody tr"):
            cells = row.select("td")
            if len(cells) < 3:
                continue
            if len(cells) < 4 or not _valid_time_range(cells[2].get_text(" ", strip=True)):
                raise ValueError("invalid timetable row")
            valid_rows += 1
        # Unknown/deleted FAC IDs also return a table with an empty-message row.
        # A real time row is required even when every interval is unavailable.
        if valid_rows:
            return _parse_timetable(str(table))
    raise ValueError("unverified empty timetable")


def _fetch_slots(session: requests.Session, fac_id: str, current: date, diagnostics: dict) -> list[dict]:
    for attempt in range(2):
        if diagnostics["requests"]:
            time.sleep(REQUEST_DELAY)
        diagnostics["requests"] += 1
        diagnostics["retries"] += int(attempt > 0)
        try:
            response = session.get(
                TIMETABLE_URL,
                params={"facId": fac_id, "resdate": f"{current.year}-{current.month}-{current.day}"},
                timeout=REQUEST_TIMEOUT,
            )
            return _checked_slots(response)
        except (requests.RequestException, ValueError):
            diagnostics["failed_requests"] += 1
            if attempt:
                raise
    raise ValueError("timetable request failed")


def _days_ahead(value: int | None) -> int:
    raw = value if value is not None else (os.getenv("SEONGNAM_DAYS_AHEAD") or "2")
    try:
        return max(0, min(int(raw), 45))
    except (TypeError, ValueError):
        return 2


def crawl_public(
    facilities: dict[str, Any], start_date: date | None = None, days_ahead: int | None = None
) -> dict[str, Any]:
    """Use GET only; preserve unknown units and the inventory's metadata age."""
    diagnostics = {
        "collector": "public_http_get", "requests": 0, "retries": 0,
        "failed_requests": 0, "verified_dates": 0, "failed_dates": 0,
        "not_open_dates": 0,
    }
    try:
        inventory = _inventory(facilities)
    except ValueError:
        return {
            "facilities": {}, "availability": {}, "partial_failure": True,
            "error_type": "InvalidFacilityInventory",
            "error_message": "Seongnam public GET requires a valid existing court inventory",
            "collector_diagnostics": diagnostics,
        }

    today = start_date or datetime.now(KST).date()
    dates = [today + timedelta(days=offset) for offset in range(_days_ahead(days_ahead) + 1)]
    availability = {fac_id: {} for fac_id in inventory}
    session = requests.Session()
    session.headers.update({"User-Agent": "Mozilla/5.0"})
    try:
        for fac_id, meta in inventory.items():
            meta.update({
                "_preserve_facility_metadata": True,
                "_checked_dates": [], "_failed_dates": [],
                "_availability_status_by_date": {},
                "_scan_window": {"start": dates[0].strftime("%Y%m%d"), "end": dates[-1].strftime("%Y%m%d")},
            })
            for current in dates:
                ymd = current.strftime("%Y%m%d")
                if "당일예약" in re.sub(r"\s+", "", meta["title"]) and current != today:
                    availability[fac_id][ymd] = []
                    meta["_checked_dates"].append(ymd)
                    meta["_availability_status_by_date"][ymd] = "not_open"
                    diagnostics["not_open_dates"] += 1
                    continue
                try:
                    slots = _fetch_slots(session, fac_id, current, diagnostics)
                except (requests.RequestException, ValueError):
                    meta["_failed_dates"].append(ymd)
                    meta["_availability_status_by_date"][ymd] = "unknown"
                    diagnostics["failed_dates"] += 1
                    continue
                availability[fac_id][ymd] = slots
                meta["_checked_dates"].append(ymd)
                meta["_availability_status_by_date"][ymd] = "available" if slots else "confirmed_empty"
                diagnostics["verified_dates"] += 1
    finally:
        session.close()

    result = {
        "facilities": inventory, "availability": availability,
        "partial_failure": diagnostics["verified_dates"] == 0,
        "collector_diagnostics": diagnostics,
    }
    if diagnostics["failed_dates"]:
        result.update({
            "error_type": "PublicHttpDateQueryFailed",
            "error_message": f"Seongnam public GET failed for {diagnostics['failed_dates']} court/date units",
        })
    return result
