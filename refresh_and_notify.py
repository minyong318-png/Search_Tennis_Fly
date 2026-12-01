import os
import json
import re
import subprocess
import time
from datetime import datetime, date, timedelta, timezone
from typing import Dict, List, Set, Tuple, Optional, Iterable, Any

import psycopg
from psycopg.rows import dict_row
from pywebpush import webpush, WebPushException

import tennis_core
import crawl_goyang
import crawl_suwon
import crawl_seongnam
import crawl_anyang
import crawl_paju
import crawl_ggshare
import crawl_extra_cities
from crawler_diagnostics import run_crawler

LAST_FAILED_PREFIXES: Set[str] = set()
YONGIN_FACILITY_LIST_PARTIAL_FAILURE = False
BLOCKED_FRONTEND_PREFIXES: Tuple[str, ...] = ("anseong:", "ggshare:")
FRONTEND_ALLOWED_PREFIXES: Tuple[str, ...] = (
    "yongin:",
    "goyang:",
    "suwon:",
    "seongnam:",
    "anyang:",
    "paju:",
    "hanam:",
    "uiwang:",
    "incheon:",
    "uijeongbu:",
    "yangpyeong:",
)


# =========================================================
# Utils
# =========================================================
def utcnow() -> datetime:
    return datetime.now(timezone.utc)


KST = timezone(timedelta(hours=9))


def kst_today_yyyymmdd() -> str:
    return datetime.now(KST).strftime("%Y%m%d")


def is_goyang_crawl_window() -> bool:
    if (os.getenv("FORCE_GOYANG_CRAWL") or "").strip().lower() in ("1", "true", "yes", "y"):
        return True
    now = datetime.now(KST)
    return 5 <= now.hour < 22


def set_crawl_exit_node(scope: str, enabled: bool) -> None:
    node = (os.getenv("CRAWL_TAILSCALE_EXIT_NODE") or os.getenv("GYT_TAILSCALE_EXIT_NODE") or "").strip()
    if not node:
        return
    value = node if enabled else ""
    subprocess.run(["sudo", "tailscale", "set", f"--exit-node={value}"], check=True)
    print(f"[{scope}][TAILSCALE] exit-node {'enabled' if enabled else 'disabled'}")


def _parse_crawled_at(value: Any) -> Optional[datetime]:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if not value:
        return None
    try:
        text = str(value).strip().replace("Z", "+00:00")
        parsed = datetime.fromisoformat(text)
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def _result_crawled_at(result: Dict[str, Any]) -> Optional[str]:
    diagnostic = (result or {}).get("diagnostic") or {}
    if diagnostic.get("status") in {"normal", "no_reservations"}:
        return diagnostic.get("last_success_at") or diagnostic.get("finished_at")
    return None


def _stamp_meta(meta: Any, crawled_at: Optional[str]) -> Any:
    if not isinstance(meta, dict) or not crawled_at:
        return meta
    stamped = dict(meta)
    stamped["_crawled_at"] = crawled_at
    return stamped


def _stamp_crawl_result(result: Dict[str, Any]) -> Dict[str, Any]:
    crawled_at = _result_crawled_at(result)
    if not crawled_at:
        return result
    stamped = dict(result)
    stamped["facilities"] = {
        fid: _stamp_meta(meta, crawled_at)
        for fid, meta in ((result or {}).get("facilities") or {}).items()
    }
    return stamped


def to_yyyymmdd(s: str) -> str:
    """
    alarms.date가 "YYYY-MM-DD" 또는 "YYYYMMDD" 둘 다 올 수 있음.
    availability는 "YYYYMMDD" 키를 쓰는 걸 전제로 맞춘다.
    """
    if not s:
        return ""
    s = s.strip()
    if "-" in s:
        return s.replace("-", "")
    return s


def yyyymmdd_to_date(yyyymmdd: str) -> date:
    return date(int(yyyymmdd[0:4]), int(yyyymmdd[4:6]), int(yyyymmdd[6:8]))


def date_to_yyyymmdd(d: date) -> str:
    return d.strftime("%Y%m%d")


def get_court_group(title: str, facility_id: str = "") -> str:
    import re
    base = re.sub(r"\[.*?\]", "", title or "").split("테니스장")[0].strip()

    if str(facility_id).startswith("yongin:"):
        return f"용인|{base}"
    if str(facility_id).startswith("goyang:"):
        base = normalize_goyang_court_group(base)
        return f"고양|{base}"
    if str(facility_id).startswith("suwon:"):
        return f"수원|{base}"
    if str(facility_id).startswith("seongnam:"):
        base = re.sub(r"\s*\([^)]*\)", "", base)
        base = re.sub(r"\s*당일예약\s*", " ", base)
        base = re.sub(r"\s*반쪽\s*코트.*$", "", base)
        base = re.sub(r"\s*\d+\s*번?\s*코트.*$", "", base).strip()
        return f"성남|{base}"
    if str(facility_id).startswith("anyang:"):
        base = re.sub(r"\s*\d+\s*코트\s*$", "", base).strip()
        return f"안양|{base}"
    if str(facility_id).startswith("paju:"):
        base = re.sub(r"\s*\d+\s*肄뷀듃\s*$", "", base).strip()
        base = re.sub(r"\s*\d+\s*코트\s*$", "", base).strip()
        return f"파주|{base}"
    return base

def slot_time_range_minutes(time_content: Any) -> Optional[Tuple[int, int]]:
    matches = re.findall(r"(\d{1,2}):(\d{2})", str(time_content or ""))
    if not matches:
        return None
    start = int(matches[0][0]) * 60 + int(matches[0][1])
    if len(matches) >= 2:
        end = int(matches[1][0]) * 60 + int(matches[1][1])
    else:
        end = start + 30
    if end <= start:
        end += 24 * 60
    return start, end


def normalize_time_condition(mode: Any, hour: Any) -> Tuple[str, Optional[int]]:
    mode_s = str(mode or "any").strip().lower()
    if mode_s not in {"after", "before", "contains"}:
        return "any", None
    try:
        hour_i = int(hour)
    except (TypeError, ValueError):
        return "any", None
    if not 0 <= hour_i <= 23:
        return "any", None
    return mode_s, hour_i


def time_condition_label(mode: str, hour: Optional[int]) -> str:
    mode, hour = normalize_time_condition(mode, hour)
    if mode == "any":
        return "시간 전체"
    labels = {"after": "이후", "before": "이전", "contains": "포함"}
    return f"{hour}시 {labels[mode]}"


def alarm_baseline_group(court_group: str, mode: str, hour: Optional[int]) -> str:
    mode, hour = normalize_time_condition(mode, hour)
    if mode == "any":
        return court_group
    return f"{court_group}__time_{mode}_{hour}"


def slot_matches_time_condition(t: Any, mode: str, hour: Optional[int]) -> bool:
    mode, hour = normalize_time_condition(mode, hour)
    if mode == "any":
        return True
    if isinstance(t, dict):
        time_content = t.get("timeContent") or t.get("label") or t.get("time") or t.get("startTime") or t.get("start_time") or t.get("stime")
    else:
        time_content = t
    rng = slot_time_range_minutes(time_content)
    if not rng:
        return True
    start, end = rng
    target = hour * 60
    if mode == "after":
        return start >= target
    if mode == "before":
        return start < target
    return start <= target < end


def slot_key_from_time(t: Any) -> str:
    """
    tennis_core 결과 슬롯이 str이 아니라 dict로 오는 케이스 대응.
    가능한 키 후보:
    - time / startTime / start_time / hhmm / label / timeContent
    - court / courtNo / court_name 같이 코트 구분
    최종 slot_key는 "TIME" 또는 "TIME|COURT" 형태
    """
    if t is None:
        return ""
    if isinstance(t, str):
        return t.strip()

    if isinstance(t, dict):
        time_val = (
            t.get("time")
            or t.get("startTime")
            or t.get("start_time")
            or t.get("stime")
            or t.get("label")
            or t.get("timeContent")
        )
        if isinstance(time_val, dict):
            time_val = time_val.get("time") or time_val.get("label")
        time_str = str(time_val).strip() if time_val is not None else ""

        court_val = (
            t.get("court")
            or t.get("courtNo")
            or t.get("court_no")
            or t.get("courtName")
            or t.get("court_name")
        )
        court_str = str(court_val).strip() if court_val is not None else ""

        if court_str and time_str:
            return f"{time_str}|{court_str}"
        return time_str

    return str(t).strip()


def is_frontend_facility_id(fid: Any) -> bool:
    text = str(fid or "")
    if not text:
        return False
    if any(text.startswith(prefix) for prefix in BLOCKED_FRONTEND_PREFIXES):
        return False
    return any(text.startswith(prefix) for prefix in FRONTEND_ALLOWED_PREFIXES)


def sent_slot_key(court_group: str, ymd: str, slot_key: str) -> str:
    """
    sent_slots 중복 방지 키.

    이전 구현은 시간 문자열만 저장해서 같은 사용자에게 같은 시간대가 다른 날짜나
    다른 코트 그룹에서 열려도 이미 보낸 것으로 오인할 수 있었다. 알림의 논리 단위인
    코트 그룹 + 날짜 + 시간으로 분류해 오염을 막는다.
    """
    return "|".join([
        str(court_group or "").strip(),
        str(ymd or "").strip(),
        str(slot_key or "").strip(),
    ])


def slot_obj_for_frontend(t: Any, fallback_resve_id: str) -> Dict[str, Any]:
    """
    availability_cache.slots_json에 넣을 프론트용 슬롯 객체.
    프론트는 {timeContent, resveId}를 기대.
    """
    if isinstance(t, dict):
        # 가능한 키를 timeContent/resveId로 정규화
        time_content = (
            t.get("timeContent")
            or t.get("label")
            or t.get("time")
            or t.get("startTime")
            or t.get("start_time")
            or t.get("stime")
        )
        resve_id = t.get("resveId") or t.get("resve_id") or fallback_resve_id
        obj = dict(t)
        obj["timeContent"] = str(time_content) if time_content is not None else slot_key_from_time(t)
        obj["resveId"] = str(resve_id) if resve_id is not None else fallback_resve_id
        return obj

    # str/기타
    return {"timeContent": slot_key_from_time(t), "resveId": fallback_resve_id}


def filter_publishable_slots(slots: Iterable[Any]) -> List[Any]:
    """Keep only slots whose source explicitly does not mark them unavailable."""
    return tennis_core.filter_publishable_slots(slots)


def _normalized_ymd(value: Any) -> str:
    text = str(value or "").strip().replace(".", "-").replace("/", "-")
    return text.replace("-", "")


def _date_in_range_yyyymmdd(ymd: str, start: Any, end: Any) -> bool:
    value = _normalized_ymd(ymd)
    lower = _normalized_ymd(start)
    upper = _normalized_ymd(end)
    return bool(value) and (not lower or value >= lower) and (not upper or value <= upper)


def alarm_slot_is_current(meta: Any, ymd: str, slot: Any, facility_id: str = "") -> bool:
    """Check all slots, with reservation-product rules limited to Yongin."""
    if not tennis_core.is_publishable_slot(slot) or not isinstance(meta, dict):
        return False
    if _normalized_ymd(ymd) < kst_today_yyyymmdd():
        return False
    if str(facility_id).startswith("yongin:") or re.fullmatch(r"[0-9]+", str(facility_id)):
        status = tennis_core.normalize_application_status(
            meta.get("applicationStatus")
            or meta.get("application_status")
            or meta.get("applicationStatusLabel")
            or meta.get("application_status_label")
        )
        if status != "open":
            return False
        if not _date_in_range_yyyymmdd(ymd, meta.get("useStartDate") or meta.get("use_start_date"), meta.get("useEndDate") or meta.get("use_end_date")):
            return False
    failed_dates = {_normalized_ymd(value) for value in (meta.get("_failed_dates") or [])}
    if _normalized_ymd(ymd) in failed_dates:
        return False
    status_by_date = meta.get("_availability_status_by_date") or meta.get("availability_status_by_date") or {}
    availability_status = str(status_by_date.get(ymd) or status_by_date.get(_normalized_ymd(ymd)) or "available")
    if availability_status != "available":
        return False
    if _normalized_ymd(ymd) == kst_today_yyyymmdd():
        match = re.search(r"(\d{1,2}):(\d{2})", slot_key_from_time(slot))
        if match:
            start_minutes = int(match.group(1)) * 60 + int(match.group(2))
            now = datetime.now(KST)
            if start_minutes <= now.hour * 60 + now.minute:
                return False
    return True


# =========================================================
# DB schema (추가/조회용만: 기존 테이블은 건드리지 않음)
# =========================================================
SCHEMA_SQL = """
-- 프론트용 시설 메타 (없으면 생성)
create table if not exists public.facilities (
  facility_id text primary key,
  title text not null,
  location text,
  reservation_type text not null default 'unknown',
  reservation_type_label text not null default '유형 확인 필요',
  application_status text not null default 'unknown',
  application_status_label text not null default '상태 확인 필요',
  application_start_date date,
  application_end_date date,
  use_start_date date,
  use_end_date date,
  source_url text,
  metadata_checked_at timestamptz,
  updated_at timestamptz not null default now()
);

-- 프론트용 availability 캐시 (없으면 생성)
create table if not exists public.availability_cache (
  facility_id text not null references public.facilities(facility_id) on delete cascade,
  date_ymd date not null,
  slots_json jsonb not null default '[]'::jsonb,
  query_status text not null default 'success',
  availability_status text not null default 'unknown',
  checked_at timestamptz,
  updated_at timestamptz not null default now(),
  primary key (facility_id, date_ymd)
);

alter table if exists public.facilities add column if not exists reservation_type text not null default 'unknown';
alter table if exists public.facilities add column if not exists reservation_type_label text not null default '유형 확인 필요';
alter table if exists public.facilities add column if not exists application_status text not null default 'unknown';
alter table if exists public.facilities add column if not exists application_status_label text not null default '상태 확인 필요';
alter table if exists public.facilities add column if not exists application_start_date date;
alter table if exists public.facilities add column if not exists application_end_date date;
alter table if exists public.facilities add column if not exists use_start_date date;
alter table if exists public.facilities add column if not exists use_end_date date;
alter table if exists public.facilities add column if not exists source_url text;
alter table if exists public.facilities add column if not exists metadata_checked_at timestamptz;
alter table if exists public.availability_cache add column if not exists query_status text not null default 'success';
alter table if exists public.availability_cache add column if not exists availability_status text not null default 'unknown';
alter table if exists public.availability_cache add column if not exists checked_at timestamptz;
update public.availability_cache
   set checked_at = coalesce(checked_at, updated_at),
       availability_status = case
         when jsonb_typeof(slots_json) <> 'array' then 'confirmed_empty'
         when jsonb_array_length(slots_json) > 0 then 'available'
         else 'confirmed_empty'
       end
 where query_status = 'success'
   and (checked_at is null or availability_status = 'unknown');

create index if not exists idx_avcache_date on public.availability_cache(date_ymd);

alter table if exists public.alarms
  add column if not exists time_mode text not null default 'any';

alter table if exists public.alarms
  add column if not exists time_hour integer;

alter table if exists public.alarms
  drop constraint if exists alarms_subscription_id_court_group_date_key;

create unique index if not exists uniq_alarms_subscription_court_date_time
  on public.alarms (subscription_id, court_group, date, time_mode, coalesce(time_hour, -1));
"""

def ensure_extra_schema(conn: psycopg.Connection) -> None:
    with conn.cursor() as cur:
        cur.execute(SCHEMA_SQL)
    conn.commit()

def _ns_yongin_id(rid: str) -> str:
    return f"yongin:{rid}"


def _crawl_yongin_for_refresh() -> Dict[str, Any]:
    facilities, availability = tennis_core.run_all()
    return {
        "facilities": facilities,
        "availability": availability,
        "partial_failure": bool(
            tennis_core.CRAWL_STATS.get("facility_list_failed", 0)
            and facilities
        ),
    }

def _ns_goyang_id(kind: str, key: str) -> str:
    # kind: "gytennis" / "daehwa"
    return f"goyang:{kind}:{key}" if key else f"goyang:{kind}"

def _ns_suwon_id(key: str) -> str:
    return f"suwon:{key}"

def _ns_seongnam_id(key: str) -> str:
    return f"seongnam:{key}"


def _crawl_seongnam_for_refresh() -> Dict[str, Any]:
    if (os.getenv("SEONGNAM_COLLECTOR_MODE") or "").strip().lower() != "public_http":
        return crawl_seongnam.crawl_seongnam()

    # This is an existing inventory, not a fresh facility-discovery result.
    # Close this read-only connection before making any source requests.
    with psycopg.connect(os.environ["DATABASE_URL"], options="-c default_transaction_read_only=on") as conn:
        with conn.cursor() as cur:
            cur.execute(
                "select facility_id, title, location from public.facilities where facility_id like %s",
                ("seongnam:%",),
            )
            seed = {str(fid).removeprefix("seongnam:"): {"title": title, "location": location}
                    for fid, title, location in cur.fetchall()}
    from crawl_seongnam_public import crawl_public
    return crawl_public(seed)

def _ns_anyang_id(key: str) -> str:
    return f"anyang:{key}"

def _ns_paju_id(key: str) -> str:
    return f"paju:{key}"


def _ns_ggshare_id(key: str) -> str:
    return f"ggshare:{key}"

def _ns_ggshare_city_id(city: str, key: str) -> str:
    raw = str(key)
    city_prefix = f"{city}-"
    if raw.startswith(city_prefix):
        raw = raw[len(city_prefix):]
    return f"{city}:{raw}"


def _ns_hanam_id(key: str) -> str:
    return f"hanam:{key}"


def _ns_uiwang_id(key: str) -> str:
    return f"uiwang:{key}"


def _ns_incheon_id(key: str) -> str:
    return f"incheon:{key}"

def _strip_yongin_resve_id(fid: str) -> str:
    # yongin:123 -> 123 (프론트 예약 링크용)
    if isinstance(fid, str) and fid.startswith("yongin:"):
        return fid.split(":", 1)[1]
    return str(fid)

def _ymd_to_yyyymmdd(s: str) -> str:
    # "YYYY-MM-DD" or "YYYYMMDD" -> "YYYYMMDD"
    return to_yyyymmdd(s)
# =========================================================
# Crawl adapter
# =========================================================
def _clean_goyang_title(title: str) -> str:
    if not title:
        return title
    title = re.sub(r"\[.*?\]", "", title)
    title = re.sub(r"고양\s*(특례시)?\s*테니스\s*협회", "", title)
    title = re.sub(r"^고양\s+", "", title)
    title = re.sub(r"\s+", " ", title)
    return title.strip()


def normalize_goyang_court_group(title: str) -> str:
    base = _clean_goyang_title(title or "")
    base = re.sub(r"\s*\d+\s*코트\s*$", "", base)
    base = re.sub(r"\s*테니스장\s*$", "", base)
    base = re.sub(r"\s*코트\s*$", "", base)
    base = re.sub(r"\s+", " ", base).strip()
    return base

def _goyang_split_title(meta: dict, suffix: str) -> dict:
    """시설 meta를 복사해서 title에 suffix를 붙인다."""
    m = dict(meta or {})
    base = _clean_goyang_title(m.get("title", "")).strip()
    if suffix:
        m["title"] = f"{base} {suffix}".strip()
    else:
        m["title"] = base
    return m


def _split_daymap_by_court(
    daymap: Dict[str, List[Any]],
    reserve_url_builder,
    court_numbers: Iterable[Any] = (),
) -> Dict[str, Dict[str, List[dict]]]:
    """
    daymap: {yyyymmdd: [slot(dict)...]}
    return: {courtNo: {yyyymmdd: [slot(dict)...]}}
    reserve_url_builder(slot, yyyymmdd) -> str | None
    """
    # The source inventory lets verified empty pages clear previous slots for
    # every court, including courts with no openings anywhere in this crawl.
    out: Dict[str, Dict[str, List[dict]]] = {
        str(cno).strip(): {ymd: [] for ymd in (daymap or {})}
        for cno in (court_numbers or ())
        if str(cno).strip()
    }
    for yyyymmdd, slots in (daymap or {}).items():
        for s in (slots or []):
            if not isinstance(s, dict):
                continue
            cno = str(s.get("courtNo") or "").strip()
            if not cno:
                continue
            ss = dict(s)
            url = reserve_url_builder(ss, yyyymmdd)
            if url:
                ss["reserveUrl"] = url
            out.setdefault(cno, {}).setdefault(yyyymmdd, []).append(ss)
    return out

def crawl_all() -> Tuple[Dict[str, Any], Dict[str, Dict[str, List[Any]]]]:
    """
    최종 반환:
      facilities: { facility_id(text): {title, location, ...} }
      availability: { facility_id: { "YYYYMMDD": [slot, ...] } }

    ✅ 고양은 "코트별 facility"로 분리해서 반환
      - gytennis: goyang:gytennis:{courtvalue}:{courtNo}
      - daehwa  : goyang:daehwa:{courtNo}

    ✅ RUN_TARGET
      - yongin / goyang / suwon / seongnam / anyang / paju / hanam / uiwang / incheon / all
    """
    global YONGIN_FACILITY_LIST_PARTIAL_FAILURE
    target = (os.getenv("RUN_TARGET") or "all").strip().lower()
    LAST_FAILED_PREFIXES.clear()
    YONGIN_FACILITY_LIST_PARTIAL_FAILURE = False

    facilities: Dict[str, Any] = {}
    availability: Dict[str, Dict[str, List[Any]]] = {}

    # -----------------------------
    # (A) 용인 (tennis_core)
    # -----------------------------
    if target in ("all", "yongin"):
        set_crawl_exit_node("YONGIN", True)
        try:
            y_out = _stamp_crawl_result(run_crawler(
                "yongin",
                "publicsports",
                tennis_core.BASE_URL,
                _crawl_yongin_for_refresh,
            ))
            y_fac, y_av = y_out.get("facilities", {}), y_out.get("availability", {})
        finally:
            set_crawl_exit_node("YONGIN", False)

        YONGIN_FACILITY_LIST_PARTIAL_FAILURE = bool(y_out.get("partial_failure"))

        for rid, meta in (y_fac or {}).items():
            rid = str(rid)
            fid = _ns_yongin_id(rid)
            facilities[fid] = meta

        for rid, daymap in (y_av or {}).items():
            rid = str(rid)
            fid = _ns_yongin_id(rid)
            availability[fid] = daymap or {}

    # -----------------------------
    # (B) 고양 (crawl_goyang)
    # -----------------------------
    if target in ("all", "goyang") and is_goyang_crawl_window():
        crawl_goyang.LAST_PARTIAL_FAILURE = False
        started = time.perf_counter()
        set_crawl_exit_node("GYT", True)
        try:
            out_g1 = _stamp_crawl_result(run_crawler("goyang", "gytennis", "https://www.gytennis.or.kr/", crawl_goyang.crawl_gytennis))
        finally:
            set_crawl_exit_node("GYT", False)
        print(f"[GYT][ELAPSED] seconds={time.perf_counter() - started:.2f}")

        # ✅ daehwa는 로그인정보 없으면 스킵(실패로 전체 종료 방지)
        try:
            started = time.perf_counter()
            out_g2 = _stamp_crawl_result(run_crawler("goyang", "daehwa", "https://daehwa.gys.or.kr:451/rent/tennis_rent.php", crawl_goyang.crawl_daehwa))
            print(f"[DAEHWA][ELAPSED] seconds={time.perf_counter() - started:.2f}")
        except Exception as e:
            print("[DAEHWA] skipped:", e)
            out_g2 = {"facilities": {}, "availability": {}, "partial_failure": True}

        try:
            started = time.perf_counter()
            out_g3 = _stamp_crawl_result(run_crawler("goyang", "baekseok", "https://gbc.gys.or.kr:446/rent/tennis_rent.php?part_opt=07", crawl_goyang.crawl_baekseok))
            print(f"[BAEKSEOK][ELAPSED] seconds={time.perf_counter() - started:.2f}")
        except Exception as e:
            print("[BAEKSEOK] skipped:", e)
            out_g3 = {"facilities": {}, "availability": {}, "partial_failure": True}

        g_fac = {
            **out_g1.get("facilities", {}),
            **out_g2.get("facilities", {}),
            **out_g3.get("facilities", {}),
        }
        g_av = {
            **out_g1.get("availability", {}),
            **out_g2.get("availability", {}),
            **out_g3.get("availability", {}),
        }
        failed_goyang_sources = {
            prefix
            for prefix, out in (
                ("goyang:gytennis:", out_g1),
                ("goyang:daehwa:", out_g2),
                ("goyang:baekseok:", out_g3),
            )
            if bool(out.get("partial_failure"))
            or (out.get("diagnostic") or {}).get("status") not in {"normal", "no_reservations"}
        }
        LAST_FAILED_PREFIXES.update(failed_goyang_sources)
        crawl_goyang.LAST_PARTIAL_FAILURE = bool(failed_goyang_sources)

        # -------------------------------------------------
        # 고양 base meta 확보 (코트별 분리 시 title 생성용)
        # -------------------------------------------------
        base_meta_gytennis: Dict[str, dict] = {}   # cv -> meta2
        base_meta_daehwa: Optional[dict] = None
        base_meta_baekseok: Optional[dict] = None

        for raw_fid, meta in (g_fac or {}).items():
            raw_fid = str(raw_fid)
            meta2 = dict(meta or {})
            meta2["title"] = _clean_goyang_title(meta2.get("title", ""))

            if raw_fid.startswith("gy-gytennis-"):
                cv = raw_fid.split("gy-gytennis-", 1)[1]
                base_meta_gytennis[cv] = meta2
                continue

            if raw_fid == "gy-daehwa":
                base_meta_daehwa = meta2
                continue

            if raw_fid == "gy-baekseok":
                base_meta_baekseok = meta2
                continue

            # 기타 facility가 있다면 그대로 저장
            fid = f"goyang:{raw_fid}"
            facilities[fid] = meta2

        def _goyang_split_title(meta: dict, suffix: str) -> dict:
            m = dict(meta or {})
            base = _clean_goyang_title(m.get("title", "")).strip()
            m["title"] = f"{base} {suffix}".strip() if suffix else base
            return m

        # -------------------------------------------------
        # availability 처리: 날짜키 변환 + 코트별 facility로 분리
        # -------------------------------------------------
        for raw_fid, daymap in (g_av or {}).items():
            raw_fid = str(raw_fid)

            # ---------- gytennis (courtvalue별) ----------
            if raw_fid.startswith("gy-gytennis-"):
                cv = raw_fid.split("gy-gytennis-", 1)[1]

                # 1) 날짜키 "YYYY-MM-DD" -> "YYYYMMDD" 변환
                new_daymap: Dict[str, List[Any]] = {}
                for ymd, slots in (daymap or {}).items():
                    ymd = str(ymd)
                    yyyymmdd = _ymd_to_yyyymmdd(ymd)
                    if len(yyyymmdd) != 8:
                        continue
                    new_daymap[yyyymmdd] = slots or []

                # 2) reserveUrl 빌더
                def gytennis_url_builder(slot: dict, yyyymmdd: str) -> str:
                    ymd_dash = f"{yyyymmdd[:4]}-{yyyymmdd[4:6]}-{yyyymmdd[6:8]}"
                    return f"https://www.gytennis.or.kr/daily/{cv}/{ymd_dash}"

                # 3) 코트별 분리
                base_meta = base_meta_gytennis.get(cv, {"title": f"{cv}코트", "location": "고양시", "courtvalue": cv})
                split = _split_daymap_by_court(
                    new_daymap, gytennis_url_builder, base_meta.get("_court_numbers", ())
                )

                for cno, c_daymap in split.items():
                    fid = f"goyang:gytennis:{cv}:{cno}"
                    facilities[fid] = _goyang_split_title(base_meta, f"{cno}코트")
                    availability[fid] = c_daymap

                continue

            # ---------- daehwa ----------
            if raw_fid == "gy-daehwa":
                # 1) 날짜키 변환
                new_daymap: Dict[str, List[Any]] = {}
                for ymd, slots in (daymap or {}).items():
                    ymd = str(ymd)
                    yyyymmdd = _ymd_to_yyyymmdd(ymd)
                    if len(yyyymmdd) != 8:
                        continue
                    new_daymap[yyyymmdd] = slots or []

                # 2) reserveUrl 빌더
                def daehwa_url_builder(slot: dict, yyyymmdd: str) -> str:
                    return "https://daehwa.gys.or.kr:451/rent/tennis_rent.php"

                # 3) 코트별 분리
                base_meta = base_meta_daehwa or {"title": "대화", "location": "고양시"}
                split = _split_daymap_by_court(
                    new_daymap, daehwa_url_builder, base_meta.get("_court_numbers", ())
                )

                for cno, c_daymap in split.items():
                    fid = f"goyang:daehwa:{cno}"
                    facilities[fid] = _goyang_split_title(base_meta, f"{cno}코트")
                    availability[fid] = c_daymap

                continue

            # ---------- baekseok ----------
            if raw_fid == "gy-baekseok":
                new_daymap: Dict[str, List[Any]] = {}
                for ymd, slots in (daymap or {}).items():
                    ymd = str(ymd)
                    yyyymmdd = _ymd_to_yyyymmdd(ymd)
                    if len(yyyymmdd) != 8:
                        continue
                    new_daymap[yyyymmdd] = slots or []

                def baekseok_url_builder(slot: dict, yyyymmdd: str) -> str:
                    return "https://gbc.gys.or.kr:446/rent/tennis_rent.php?part_opt=07"

                base_meta = base_meta_baekseok or {"title": "백석", "location": "고양시"}
                split = _split_daymap_by_court(
                    new_daymap, baekseok_url_builder, base_meta.get("_court_numbers", ())
                )

                for cno, c_daymap in split.items():
                    fid = f"goyang:baekseok:{cno}"
                    label = (base_meta.get("_court_labels") or {}).get(cno, f"{cno}코트")
                    facilities[fid] = _goyang_split_title(base_meta, label)
                    availability[fid] = c_daymap

                continue

            # ---------- 기타 ----------
            fid = f"goyang:{raw_fid}"
            new_daymap: Dict[str, List[Any]] = {}
            for ymd, slots in (daymap or {}).items():
                ymd = str(ymd)
                yyyymmdd = _ymd_to_yyyymmdd(ymd)
                if len(yyyymmdd) != 8:
                    continue
                new_daymap[yyyymmdd] = slots or []
            if new_daymap:
                availability[fid] = new_daymap

    if target in ("all", "goyang") and not is_goyang_crawl_window():
        now_kst = datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")
        print(f"[GOYANG] skipped outside KST window (05:00~22:00): now={now_kst}")

    # -----------------------------
    # (C) Suwon (Mangpo Sports Center)
    # -----------------------------
    if target in ("all", "suwon"):
        set_crawl_exit_node("SUWON", True)
        try:
            out_s = _stamp_crawl_result(run_crawler("suwon", "mpsports", crawl_suwon.CALENDAR_URL, crawl_suwon.crawl_suwon))
        finally:
            set_crawl_exit_node("SUWON", False)
        for raw_fid, meta in (out_s.get("facilities") or {}).items():
            facilities[_ns_suwon_id(str(raw_fid))] = meta
        for raw_fid, daymap in (out_s.get("availability") or {}).items():
            availability[_ns_suwon_id(str(raw_fid))] = daymap or {}

    # -----------------------------
    # (D) Seongnam
    # -----------------------------
    if target in ("all", "seongnam"):
        set_crawl_exit_node("SEONGNAM", True)
        try:
            out_sn = _stamp_crawl_result(run_crawler("seongnam", "isdc", crawl_seongnam.LIST_URL, _crawl_seongnam_for_refresh))
        finally:
            set_crawl_exit_node("SEONGNAM", False)
        if (out_sn.get("partial_failure")
                or (out_sn.get("diagnostic") or {}).get("status") not in {"normal", "no_reservations"}):
            LAST_FAILED_PREFIXES.add("seongnam:")
        for raw_fid, meta in (out_sn.get("facilities") or {}).items():
            facilities[_ns_seongnam_id(str(raw_fid))] = meta
        for raw_fid, daymap in (out_sn.get("availability") or {}).items():
            availability[_ns_seongnam_id(str(raw_fid))] = daymap or {}

    # -----------------------------
    # (E) Anyang
    # -----------------------------
    if target in ("all", "anyang"):
        set_crawl_exit_node("ANYANG", True)
        try:
            out_ay = _stamp_crawl_result(run_crawler("anyang", "aytennis", crawl_anyang.BASE_URL, crawl_anyang.crawl_anyang))
        finally:
            set_crawl_exit_node("ANYANG", False)
        for raw_fid, meta in (out_ay.get("facilities") or {}).items():
            facilities[_ns_anyang_id(str(raw_fid))] = meta
        for raw_fid, daymap in (out_ay.get("availability") or {}).items():
            availability[_ns_anyang_id(str(raw_fid))] = daymap or {}

    # -----------------------------
    # (F) Paju
    # -----------------------------
    if target in ("all", "paju"):
        set_crawl_exit_node("PAJU", True)
        try:
            out_pj = _stamp_crawl_result(run_crawler("paju", "pjtennis", crawl_paju.BASE_URL, crawl_paju.crawl_paju))
        finally:
            set_crawl_exit_node("PAJU", False)
        for raw_fid, meta in (out_pj.get("facilities") or {}).items():
            facilities[_ns_paju_id(str(raw_fid))] = meta
        for raw_fid, daymap in (out_pj.get("availability") or {}).items():
            availability[_ns_paju_id(str(raw_fid))] = daymap or {}

    # -----------------------------
    # (G) 경기공유서비스: 안성/의정부/양평
    # -----------------------------
    for gg_city in ("uijeongbu", "yangpyeong"):
        if target not in ("all", gg_city):
            continue
        out_gg = _stamp_crawl_result(run_crawler(
            gg_city,
            "ggshare",
            crawl_ggshare.BASE_URL,
            lambda city=gg_city: crawl_ggshare.crawl_ggshare(city),
        ))
        if out_gg.get("diagnostic", {}).get("status") not in {"normal", "no_reservations"}:
            LAST_FAILED_PREFIXES.add(f"{gg_city}:")
        for raw_fid, meta in (out_gg.get("facilities") or {}).items():
            facilities[_ns_ggshare_city_id(gg_city, str(raw_fid))] = meta
        for raw_fid, daymap in (out_gg.get("availability") or {}).items():
            availability[_ns_ggshare_city_id(gg_city, str(raw_fid))] = daymap or {}

    if target == "anseong":
        print("[ANSEONG] disabled: 안성 코트는 현재 서비스 노출 대상에서 제외합니다.")

    # -----------------------------
    # (H) Extra city sources
    # -----------------------------
    if target in ("all", "hanam"):
        out_hn = _stamp_crawl_result(run_crawler("hanam", "hanam", crawl_extra_cities.HANAM_BASE, crawl_extra_cities.crawl_hanam))
        if out_hn.get("diagnostic", {}).get("status") not in {"normal", "no_reservations"}:
            LAST_FAILED_PREFIXES.add("hanam:")
        for raw_fid, meta in (out_hn.get("facilities") or {}).items():
            facilities[_ns_hanam_id(str(raw_fid))] = meta
        for raw_fid, daymap in (out_hn.get("availability") or {}).items():
            availability[_ns_hanam_id(str(raw_fid))] = daymap or {}

    if target in ("all", "uiwang"):
        out_uw = _stamp_crawl_result(run_crawler("uiwang", "uiwang", crawl_extra_cities.UIWANG_BASE, crawl_extra_cities.crawl_uiwang))
        for raw_fid, meta in (out_uw.get("facilities") or {}).items():
            facilities[_ns_uiwang_id(str(raw_fid))] = meta
        for raw_fid, daymap in (out_uw.get("availability") or {}).items():
            availability[_ns_uiwang_id(str(raw_fid))] = daymap or {}

    if target in ("all", "incheon"):
        out_ic = _stamp_crawl_result(run_crawler("incheon", "incheon", crawl_extra_cities.JMPSS_BASE, crawl_extra_cities.crawl_incheon))
        for raw_fid, meta in (out_ic.get("facilities") or {}).items():
            facilities[_ns_incheon_id(str(raw_fid))] = meta
        for raw_fid, daymap in (out_ic.get("availability") or {}).items():
            availability[_ns_incheon_id(str(raw_fid))] = daymap or {}

    return facilities, availability
# =========================================================
# DB write: facilities / availability_cache (프론트용)
# =========================================================
def upsert_facilities_for_frontend(conn: psycopg.Connection, facilities: Dict[str, Any], commit: bool = True) -> None:
    ts = utcnow()
    rows = []
    for fid, v in facilities.items():
        if isinstance(v, dict) and v.get("_preserve_facility_metadata"):
            continue
        fid = str(fid)
        row_ts = ts
        if isinstance(v, dict):
            title = v.get("title") or v.get("name") or v.get("facility_name") or f"RID {fid}"
            location = v.get("location") or ""
            row_ts = _parse_crawled_at(v.get("_crawled_at")) or ts
            reservation_type = v.get("reservationType") or v.get("reservation_type") or "unknown"
            reservation_type_label = v.get("reservationTypeLabel") or v.get("reservation_type_label") or "유형 확인 필요"
            application_status = v.get("applicationStatus") or v.get("application_status") or "unknown"
            application_status_label = v.get("applicationStatusLabel") or v.get("application_status_label") or "상태 확인 필요"
            application_start = v.get("applicationStartDate") or v.get("application_start_date") or None
            application_end = v.get("applicationEndDate") or v.get("application_end_date") or None
            use_start = v.get("useStartDate") or v.get("use_start_date") or None
            use_end = v.get("useEndDate") or v.get("use_end_date") or None
            source_url = v.get("sourceUrl") or v.get("source_url") or v.get("reserveUrl") or None
        else:
            title = str(v) if v is not None else f"RID {fid}"
            location = ""
            reservation_type = "unknown"
            reservation_type_label = "유형 확인 필요"
            application_status = "unknown"
            application_status_label = "상태 확인 필요"
            application_start = application_end = use_start = use_end = source_url = None
        rows.append(
            (
                fid,
                title,
                location,
                reservation_type,
                reservation_type_label,
                application_status,
                application_status_label,
                application_start,
                application_end,
                use_start,
                use_end,
                source_url,
                row_ts,
                row_ts,
            )
        )

    if not rows:
        return

    with conn.cursor() as cur:
        cur.executemany(
            """
            insert into public.facilities (
                facility_id, title, location, reservation_type, reservation_type_label,
                application_status, application_status_label, application_start_date,
                application_end_date, use_start_date, use_end_date, source_url,
                metadata_checked_at, updated_at
            )
            values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            on conflict (facility_id)
            do update set
                title=excluded.title,
                location=excluded.location,
                reservation_type=excluded.reservation_type,
                reservation_type_label=excluded.reservation_type_label,
                application_status=excluded.application_status,
                application_status_label=excluded.application_status_label,
                application_start_date=excluded.application_start_date,
                application_end_date=excluded.application_end_date,
                use_start_date=excluded.use_start_date,
                use_end_date=excluded.use_end_date,
                source_url=excluded.source_url,
                metadata_checked_at=excluded.metadata_checked_at,
                updated_at=excluded.updated_at
            """,
            rows,
        )
    if commit:
        conn.commit()

def prune_stale_yongin_facilities(
    conn: psycopg.Connection,
    current_facility_ids: Iterable[str],
    min_current_count: int = 30,
    commit: bool = True,
) -> Tuple[int, int]:
    """
    Keep only Yongin facilities present in the latest Yongin facility list.

    Yongin issues month-specific resveId values, so old months accumulate in
    public.facilities unless we explicitly prune them. The current site list
    normally contains the active month plus the newly opened next month near
    month-end; on the 1st it naturally drops the previous month.
    """
    keep_ids = sorted({str(fid) for fid in current_facility_ids if str(fid).startswith("yongin:")})
    if len(keep_ids) < min_current_count:
        print(f"[YONGIN][PRUNE] skipped: current facility ids too small ({len(keep_ids)}<{min_current_count})")
        return 0, 0

    deleted_snapshots = 0
    deleted_facilities = 0
    with conn.cursor() as cur:
        cur.execute("select to_regclass('public.slots_snapshot')")
        has_snapshot = cur.fetchone()[0] is not None
        if has_snapshot:
            cur.execute(
                """
                delete from public.slots_snapshot
                 where facility_id like %s
                   and not (facility_id = any(%s))
                """,
                ("yongin:%", keep_ids),
            )
            deleted_snapshots = cur.rowcount

        cur.execute(
            """
            delete from public.facilities
             where facility_id like %s
               and not (facility_id = any(%s))
            """,
            ("yongin:%", keep_ids),
        )
        deleted_facilities = cur.rowcount

    if commit:
        conn.commit()
    print(
        "[YONGIN][PRUNE] "
        f"keep={len(keep_ids)} deleted_facilities={deleted_facilities} "
        f"deleted_snapshots={deleted_snapshots}"
    )
    return deleted_facilities, deleted_snapshots


def prune_stale_prefix_facilities(
    conn: psycopg.Connection,
    prefix: str,
    current_facility_ids: Iterable[str],
    min_current_count: int = 1,
    commit: bool = True,
) -> Tuple[int, int, int]:
    keep_ids = sorted({str(fid) for fid in current_facility_ids if str(fid).startswith(prefix)})
    if len(keep_ids) < min_current_count:
        print(f"[PRUNE] prefix={prefix} skipped: current facility ids too small ({len(keep_ids)}<{min_current_count})")
        return 0, 0, 0

    deleted_cache = 0
    deleted_facilities = 0
    deleted_snapshots = 0
    with conn.cursor() as cur:
        cur.execute(
            "delete from public.availability_cache where facility_id like %s and not (facility_id = any(%s))",
            (f"{prefix}%", keep_ids),
        )
        deleted_cache = cur.rowcount or 0
        cur.execute("select to_regclass('public.slots_snapshot')")
        if cur.fetchone()[0]:
            cur.execute(
                "delete from public.slots_snapshot where facility_id like %s and not (facility_id = any(%s))",
                (f"{prefix}%", keep_ids),
            )
            deleted_snapshots = cur.rowcount or 0
        cur.execute(
            "delete from public.facilities where facility_id like %s and not (facility_id = any(%s))",
            (f"{prefix}%", keep_ids),
        )
        deleted_facilities = cur.rowcount or 0
    if commit:
        conn.commit()
    print(
        f"[PRUNE] prefix={prefix} keep={len(keep_ids)} "
        f"deleted_facilities={deleted_facilities} deleted_cache={deleted_cache} "
        f"deleted_snapshots={deleted_snapshots}"
    )
    return deleted_facilities, deleted_cache, deleted_snapshots


def purge_blocked_frontend_prefixes(
    conn: psycopg.Connection,
    prefixes: Iterable[str] = BLOCKED_FRONTEND_PREFIXES,
    commit: bool = True,
) -> Tuple[int, int, int]:
    clean_prefixes = [str(prefix) for prefix in prefixes if str(prefix)]
    if not clean_prefixes:
        return 0, 0, 0
    like_patterns = [f"{prefix}%" for prefix in clean_prefixes]
    deleted_cache = 0
    deleted_facilities = 0
    deleted_snapshots = 0
    with conn.cursor() as cur:
        cur.execute(
            "delete from public.availability_cache where facility_id like any(%s)",
            (like_patterns,),
        )
        deleted_cache = cur.rowcount or 0
        cur.execute("select to_regclass('public.slots_snapshot')")
        if cur.fetchone()[0]:
            cur.execute(
                "delete from public.slots_snapshot where facility_id like any(%s)",
                (like_patterns,),
            )
            deleted_snapshots = cur.rowcount or 0
        cur.execute(
            "delete from public.facilities where facility_id like any(%s)",
            (like_patterns,),
        )
        deleted_facilities = cur.rowcount or 0
    if commit:
        conn.commit()
    print(
        "[PRUNE] blocked_prefixes="
        f"{','.join(clean_prefixes)} deleted_facilities={deleted_facilities} "
        f"deleted_cache={deleted_cache} deleted_snapshots={deleted_snapshots}"
    )
    return deleted_facilities, deleted_cache, deleted_snapshots


def delete_expired_availability_cache(conn: psycopg.Connection, commit: bool = True) -> int:
    with conn.cursor() as cur:
        cur.execute(
            "delete from public.availability_cache where date_ymd < %s",
            (yyyymmdd_to_date(kst_today_yyyymmdd()),),
        )
        deleted = cur.rowcount or 0
    if commit:
        conn.commit()
    if deleted:
        print(f"[CACHE] expired rows deleted={deleted}")
    return deleted


def cleanup_tracking_tables(
    conn: psycopg.Connection,
    snapshot_retention_days: int = 30,
    sent_retention_days: int = 90,
    commit: bool = True,
) -> Dict[str, int]:
    """
    크롤링/알림 보조 테이블의 장기 누적을 제한한다.

    - slots_snapshot: 최근 슬롯 변화 확인용이므로 오래된 날짜는 제거
    - baseline_slots: 지난 날짜 알림 baseline은 더 이상 필요 없음
    - sent_slots: 재전송 방지용이며 slot_key가 날짜를 포함하므로 장기 보존 불필요
    """
    today = yyyymmdd_to_date(kst_today_yyyymmdd())
    deleted = {"slots_snapshot": 0, "baseline_slots": 0, "sent_slots": 0}
    with conn.cursor() as cur:
        cur.execute("select to_regclass('public.slots_snapshot')")
        if cur.fetchone()[0]:
            cur.execute(
                "delete from public.slots_snapshot where date_ymd < %s",
                (today - timedelta(days=max(1, int(snapshot_retention_days))),),
            )
            deleted["slots_snapshot"] = cur.rowcount or 0

        cur.execute("select to_regclass('public.baseline_slots')")
        if cur.fetchone()[0]:
            cur.execute(
                """
                delete from public.baseline_slots
                 where replace(coalesce(date, ''), '-', '') ~ '^[0-9]{8}$'
                   and replace(date, '-', '') < %s
                """,
                (kst_today_yyyymmdd(),),
            )
            deleted["baseline_slots"] = cur.rowcount or 0

        cur.execute("select to_regclass('public.sent_slots')")
        if cur.fetchone()[0]:
            cur.execute(
                "delete from public.sent_slots where sent_at < now() - (%s::text || ' days')::interval",
                (str(max(1, int(sent_retention_days))),),
            )
            deleted["sent_slots"] = cur.rowcount or 0

    if commit:
        conn.commit()
    if any(deleted.values()):
        print(
            "[CLEANUP] "
            f"slots_snapshot={deleted['slots_snapshot']} "
            f"baseline_slots={deleted['baseline_slots']} "
            f"sent_slots={deleted['sent_slots']}"
        )
    return deleted

def clear_availability_cache_for_target(
    conn: psycopg.Connection,
    target: str,
    start_yyyymmdd: str,
    end_yyyymmdd: str,
    keep_yongin_today: bool = False,
    exclude_prefixes: Iterable[str] = (),
    exclude_facility_ids: Iterable[str] = (),
    commit: bool = True,
) -> None:
    """
    타겟별로 해당 기간의 availability_cache를 빈 배열로 초기화한다.
    - DELETE가 아니라 slots_json='[]'로 초기화 (충돌/외래키 안전)
    - target: yongin | goyang | suwon | seongnam | anyang | paju | all
    """
    target = (target or "all").strip().lower()

    prefixes = []
    if target in ("all", "yongin"):
        prefixes.append("yongin:%")
    if target in ("all", "goyang"):
        prefixes.append("goyang:%")
    if target in ("all", "suwon"):
        prefixes.append("suwon:%")
    if target in ("all", "seongnam"):
        prefixes.append("seongnam:%")
    if target in ("all", "anyang"):
        prefixes.append("anyang:%")
    if target in ("all", "paju"):
        prefixes.append("paju:%")
    if target in ("all", "hanam"):
        prefixes.append("hanam:%")
    if target in ("all", "uiwang"):
        prefixes.append("uiwang:%")
    if target in ("all", "incheon"):
        prefixes.append("incheon:%")
    if target in ("all", "anseong"):
        prefixes.append("anseong:%")
    if target in ("all", "uijeongbu"):
        prefixes.append("uijeongbu:%")
    if target in ("all", "yangpyeong"):
        prefixes.append("yangpyeong:%")

    excluded = tuple(str(prefix) for prefix in exclude_prefixes if prefix)
    prefixes = [prefix for prefix in prefixes if not any(prefix.startswith(skip) for skip in excluded)]

    if not prefixes:
        return

    d1 = yyyymmdd_to_date(start_yyyymmdd)
    d2 = yyyymmdd_to_date(end_yyyymmdd)

    today_d = yyyymmdd_to_date(kst_today_yyyymmdd())

    with conn.cursor() as cur:
        # 여러 prefix를 OR로 처리
        where = " OR ".join([f"facility_id LIKE %s" for _ in prefixes])
        extra_guard = ""
        if keep_yongin_today:
            # 용인 당일 데이터는 전날 말미(23:59 근접) 스냅샷을 유지한다.
            extra_guard = " and not (facility_id like %s and date_ymd = %s)"
        excluded_ids = tuple(str(fid) for fid in exclude_facility_ids if fid)
        if excluded_ids:
            extra_guard += " and not (facility_id = any(%s))"
        if excluded:
            # Child sources must be protected even when the target is goyang:%.
            extra_guard += " and not (" + " OR ".join("facility_id like %s" for _ in excluded) + ")"
        params = [d1, d2, *prefixes]
        if keep_yongin_today:
            params.append("yongin:%")
            params.append(today_d)
        if excluded_ids:
            params.append(list(excluded_ids))
        params.extend(prefix + "%" for prefix in excluded)
        cur.execute(
            f"""
            update public.availability_cache
               set slots_json = '[]'::jsonb,
                   updated_at = now()
             where date_ymd between %s and %s
               and ({where})
               {extra_guard}
            """,
            tuple(params),
        )
    if commit:
        conn.commit()

def mark_failed_goyang_sources(conn: psycopg.Connection, prefixes: Iterable[str]) -> None:
    """Join the cache transaction without refreshing or erasing failed slots."""
    failed = sorted(set(prefixes) & {"goyang:gytennis:", "goyang:daehwa:", "goyang:baekseok:"})
    if not failed:
        return
    with conn.cursor() as cur:
        where = " OR ".join("facility_id like %s" for _ in failed)
        cur.execute(
            f"""update public.availability_cache
                   set query_status='failed', availability_status='unknown', updated_at=now()
                 where date_ymd >= %s and ({where})""",
            (yyyymmdd_to_date(kst_today_yyyymmdd()), *(prefix + "%" for prefix in failed)),
        )


def upsert_availability_cache_for_frontend(
    conn: psycopg.Connection,
    facilities: Dict[str, Any],
    availability: Dict[str, Dict[str, List[Any]]],
    keep_yongin_today: bool = False,
    commit: bool = True,
) -> None:
    """
    availability_cache는 프론트가 /api/data 대신 읽는 용도.
    slots_json은 [{"timeContent":"..","resveId":".."}, ...]
    """
    ts = utcnow()
    rows = []
    failed_rows = []

    today_ymd = kst_today_yyyymmdd()

    facility_ids = {str(fid) for fid in (availability or {}).keys()}
    facility_ids.update(
        str(fid)
        for fid, meta in (facilities or {}).items()
        if isinstance(meta, dict) and meta.get("_failed_dates")
    )

    for fid in sorted(facility_ids):
        day_map = (availability or {}).get(fid) or {}
        facility_meta = facilities.get(fid) if isinstance(facilities, dict) else None
        row_ts = ts
        if isinstance(facility_meta, dict):
            row_ts = _parse_crawled_at(facility_meta.get("_crawled_at")) or ts
            failed_dates = {
                str(value).strip()
                for value in (facility_meta.get("_failed_dates") or [])
                if str(value).strip()
            }
        else:
            failed_dates = set()
        for ymd, slots in (day_map or {}).items():
            ymd = (ymd or "").strip()
            if len(ymd) != 8:
                continue
            if keep_yongin_today and fid.startswith("yongin:") and ymd == today_ymd:
                # 당일 용인 데이터는 기존 스냅샷 유지(전날 23:59 근접값)
                continue
            d = yyyymmdd_to_date(ymd)

            # reserve link의 resveId는 슬롯별로 더 정확할 수 있지만,
            # 최소한 "시설 id로 링크 생성"도 가능하게 fallback 처리
            fallback_resve_id = _strip_yongin_resve_id(fid)

            arr = [
                slot_obj_for_frontend(s, fallback_resve_id)
                for s in filter_publishable_slots(slots)
                if slot_key_from_time(s)
            ]
            status_by_date = {}
            if isinstance(facility_meta, dict):
                status_by_date = (
                    facility_meta.get("_availability_status_by_date")
                    or facility_meta.get("availability_status_by_date")
                    or {}
                )
            availability_status = status_by_date.get(ymd) or ("available" if arr else "confirmed_empty")
            rows.append(
                (
                    fid,
                    d,
                    json.dumps(arr, ensure_ascii=False),
                    row_ts,
                    "success",
                    availability_status,
                    row_ts,
                )
            )

        # Keep the last successful slots for a failed unit, but publish the
        # failed query status so the public reader never treats that snapshot
        # as current. If no previous row exists, create a blocked empty row.
        for ymd in sorted(failed_dates):
            if len(ymd) != 8 or not ymd.isdigit():
                continue
            if keep_yongin_today and fid.startswith("yongin:") and ymd == today_ymd:
                continue
            failed_rows.append(
                (
                    fid,
                    yyyymmdd_to_date(ymd),
                    "[]",
                    ts,
                    "failed",
                    "unknown",
                    None,
                )
            )

    if not rows and not failed_rows:
        return

    with conn.cursor() as cur:
        if rows:
            cur.executemany(
                """
                insert into public.availability_cache (
                    facility_id, date_ymd, slots_json, updated_at,
                    query_status, availability_status, checked_at
                )
                values (%s, %s, %s::jsonb, %s, %s, %s, %s)
                on conflict (facility_id, date_ymd)
                do update set
                    slots_json=excluded.slots_json,
                    updated_at=excluded.updated_at,
                    query_status=excluded.query_status,
                    availability_status=excluded.availability_status,
                    checked_at=excluded.checked_at
                """,
                rows,
            )
        if failed_rows:
            cur.executemany(
                """
                insert into public.availability_cache (
                    facility_id, date_ymd, slots_json, updated_at,
                    query_status, availability_status, checked_at
                )
                values (%s, %s, %s::jsonb, %s, %s, %s, %s)
                on conflict (facility_id, date_ymd)
                do update set
                    updated_at=excluded.updated_at,
                    query_status='failed',
                    availability_status='unknown'
                """,
                failed_rows,
            )
    if commit:
        conn.commit()




# =========================================================
# DB read (batch)
# =========================================================
def load_push_subscriptions(conn: psycopg.Connection, sub_ids: List[str]) -> Dict[str, dict]:
    """
    push_subscriptions: id(subscription_id) -> pywebpush subscription_info
    """
    if not sub_ids:
        return {}
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            select id, endpoint, p256dh, auth
            from public.push_subscriptions
            where id = any(%s)
            """,
            (sub_ids,),
        )
        rows = cur.fetchall()

    m = {}
    for r in rows:
        sid = r["id"]
        m[sid] = {"endpoint": r["endpoint"], "keys": {"p256dh": r["p256dh"], "auth": r["auth"]}}
    return m


def load_alarms(conn: psycopg.Connection) -> List[dict]:
    """
    alarms: subscription_id, court_group, date(text), optional time condition
    """
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            select subscription_id, court_group, date, time_mode, time_hour
            from public.alarms
            """
        )
        return cur.fetchall()


def cleanup_expired_alarms(conn: psycopg.Connection) -> int:
    """
    KST 기준 오늘보다 과거 날짜 알람을 자동 삭제한다.
    alarms.date는 YYYY-MM-DD 또는 YYYYMMDD 모두 허용한다.
    """
    today_ymd = kst_today_yyyymmdd()
    with conn.cursor() as cur:
        cur.execute(
            """
            delete from public.alarms
             where replace(coalesce(date, ''), '-', '') ~ '^[0-9]{8}$'
               and replace(date, '-', '') < %s
            """,
            (today_ymd,),
        )
        deleted = cur.rowcount or 0
    conn.commit()
    return deleted


def preload_baseline(conn: psycopg.Connection, keys: List[Tuple[str, str, str]]) -> Dict[Tuple[str, str, str], Set[str]]:
    """
    baseline_slots: subscription_id, court_group, date(char/text), time_content
    keys: [(sub_id, court_group, yyyymmdd), ...]
    return: key -> set(time_content)
    """
    if not keys:
        return {}

    # UNNEST로 3열 join
    sub_ids = [k[0] for k in keys]
    groups = [k[1] for k in keys]
    dates = [k[2] for k in keys]

    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            with q as (
              select * from unnest(%s::text[], %s::text[], %s::text[])
                as t(subscription_id, court_group, date)
            )
            select b.subscription_id, b.court_group, b.date, b.time_content
            from public.baseline_slots b
            join q
              on q.subscription_id = b.subscription_id
             and q.court_group = b.court_group
             and q.date = b.date
            """,
            (sub_ids, groups, dates),
        )
        rows = cur.fetchall()

    m: Dict[Tuple[str, str, str], Set[str]] = {}
    for r in rows:
        key = (r["subscription_id"], r["court_group"], r["date"])
        m.setdefault(key, set()).add(r["time_content"])
    return m


def insert_baseline(conn: psycopg.Connection, sub_id: str, court_group: str, ymd: str, slot_keys: Iterable[str]) -> None:
    """
    baseline_slots에 현재 슬롯을 baseline으로 박아 넣음.
    (첫 실행/첫 알람 등록 시 기존 슬롯은 알림 안 보내기용)
    """
    rows = []
    for sk in slot_keys:
        if not sk:
            continue
        rows.append((sub_id, court_group, ymd, sk))

    if not rows:
        return

    with conn.cursor() as cur:
        cur.executemany(
            """
            insert into public.baseline_slots (subscription_id, court_group, date, time_content)
            values (%s, %s, %s, %s)
            on conflict do nothing
            """,
            rows,
        )
    conn.commit()


def preload_sent_slots(conn: psycopg.Connection, sub_ids: List[str], slot_keys: List[str]) -> Dict[str, Set[str]]:
    """
    sent_slots: subscription_id, slot_key
    한번에 preload해서 per-user DB hit 제거
    """
    if not sub_ids or not slot_keys:
        return {sid: set() for sid in sub_ids}

    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            select subscription_id, slot_key
            from public.sent_slots
            where subscription_id = any(%s)
              and slot_key = any(%s)
            """,
            (sub_ids, slot_keys),
        )
        rows = cur.fetchall()

    m: Dict[str, Set[str]] = {sid: set() for sid in sub_ids}
    for r in rows:
        m.setdefault(r["subscription_id"], set()).add(r["slot_key"])
    return m


def bulk_mark_sent(conn: psycopg.Connection, sent_rows: List[Tuple[str, str]]) -> None:
    """
    sent_slots bulk insert
    sent_rows: [(subscription_id, slot_key), ...]
    """
    if not sent_rows:
        return
    with conn.cursor() as cur:
        cur.executemany(
            """
            insert into public.sent_slots (subscription_id, slot_key, sent_at)
            values (%s, %s, now())
            on conflict do nothing
            """,
            sent_rows,
        )
    conn.commit()


def bulk_upsert_slots_snapshot(conn: psycopg.Connection, snapshot_rows: List[Tuple[str, date, str]]) -> None:
    """
    slots_snapshot: facility_id, date_ymd, slot_key
    (first_seen_at/last_seen_at 갱신)
    """
    if not snapshot_rows:
        return
    ts = utcnow()
    with conn.cursor() as cur:
        cur.executemany(
            """
            insert into public.slots_snapshot (facility_id, date_ymd, slot_key, first_seen_at, last_seen_at)
            values (%s, %s, %s, %s, %s)
            on conflict (facility_id, date_ymd, slot_key)
            do update set last_seen_at = excluded.last_seen_at
            """,
            [(fid, d, sk, ts, ts) for (fid, d, sk) in snapshot_rows],
        )
    conn.commit()

def compute_minmax_yyyymmdd(availability: Dict[str, Dict[str, List[Any]]]) -> Tuple[str, str] | None:
    ys = []
    for _, day_map in (availability or {}).items():
        for ymd in (day_map or {}).keys():
            ymd = str(ymd)
            if len(ymd) == 8 and ymd.isdigit():
                ys.append(ymd)
    if not ys:
        return None
    ys.sort()
    return ys[0], ys[-1]


def count_slots_for_prefix(availability: Dict[str, Dict[str, List[Any]]], prefix: str) -> int:
    total = 0
    for fid, day_map in (availability or {}).items():
        if not str(fid).startswith(prefix):
            continue
        for slots in (day_map or {}).values():
            total += len(slots or [])
    return total


def failed_facility_ids(facilities: Dict[str, Any]) -> Set[str]:
    """Return only facility/date units whose time query failed this run."""
    return {
        str(fid)
        for fid, meta in (facilities or {}).items()
        if isinstance(meta, dict) and meta.get("_failed_dates")
    }


def should_protect_cache(slot_count: int, partial_failure: bool = False, protect_zero_slots: bool = True) -> bool:
    return bool(partial_failure) or (protect_zero_slots and slot_count == 0)


# =========================================================
# Push
# =========================================================
def send_push(subscription_info: dict, title: str, body: str) -> None:
    vapid_private = os.environ["VAPID_PRIVATE_KEY"]
    vapid_subject = os.environ["VAPID_SUBJECT"]
    payload = json.dumps({"title": title, "body": body}, ensure_ascii=False)

    webpush(
        subscription_info=subscription_info,
        data=payload,
        vapid_private_key=vapid_private,
        vapid_claims={"sub": vapid_subject},
    )


# =========================================================
# Main
# =========================================================
def main() -> None:
    target = (os.getenv("RUN_TARGET") or "all").strip().lower()
    print(f"[RUN] target={target}")
    if target == "goyang" and not is_goyang_crawl_window():
        print("[GOYANG] skipped outside KST window (05:00~22:00)")
        return
    database_url = os.environ["DATABASE_URL"]
    _ = os.environ.get("VAPID_PUBLIC_KEY", "")
    _ = os.environ["VAPID_PRIVATE_KEY"]
    _ = os.environ["VAPID_SUBJECT"]

    ts_now = utcnow()

    # 결과 누적(마지막에 bulk flush)
    snapshot_rows: List[Tuple[str, date, str]] = []   # (facility_id, date_ymd, slot_key)
    sent_rows: List[Tuple[str, str]] = []            # (subscription_id, slot_key)

    # 1) Crawl before opening Supabase connection so long city crawls do not idle-timeout DB sessions.
    facilities, availability = crawl_all()
    print(f"[INFO] crawled facilities={len(availability)}")

    # ✅ 이번 실행 타겟/기간에 해당하는 캐시를 먼저 비워두고(빈 배열),
    #    아래 upsert에서 다시 채운다.
    goyang_partial_failure = bool(getattr(crawl_goyang, "LAST_PARTIAL_FAILURE", False))
    goyang_failed_prefixes = tuple(prefix for prefix in LAST_FAILED_PREFIXES if prefix.startswith("goyang:"))
    healthy_goyang_facilities = any(
        str(fid).startswith("goyang:")
        and not str(fid).startswith(goyang_failed_prefixes)
        for fid in facilities
    )
    protect_goyang_cache = target in ("all", "goyang") and (
        not healthy_goyang_facilities
        or (goyang_partial_failure and not goyang_failed_prefixes)
    )
    if protect_goyang_cache:
        reason = "partial_failure" if goyang_partial_failure else "facility_list_empty"
        print(f"[GOYANG][SAFEGUARD] {reason}; keep existing goyang cache")
        if target == "goyang":
            raise RuntimeError(f"Goyang crawl incomplete ({reason}); existing cache preserved")

    protect_suwon_cache = target in ("all", "suwon") and not any(
        str(fid).startswith("suwon:") for fid in facilities
    )
    if protect_suwon_cache:
        print("[SUWON][SAFEGUARD] facility_list_empty; keep existing suwon cache")

    seongnam_partial_failure = "seongnam:" in LAST_FAILED_PREFIXES
    protect_seongnam_cache = target in ("all", "seongnam") and seongnam_partial_failure
    if protect_seongnam_cache:
        reason = "partial_failure"
        print(f"[SEONGNAM][SAFEGUARD] {reason}; keep existing seongnam cache")
        if target == "seongnam":
            raise RuntimeError("Seongnam crawl incomplete; existing cache preserved")

    anyang_slots = count_slots_for_prefix(availability, "anyang:")
    anyang_partial_failure = bool(getattr(crawl_anyang, "LAST_PARTIAL_FAILURE", False))
    protect_anyang_cache = target in ("all", "anyang") and should_protect_cache(
        anyang_slots,
        anyang_partial_failure,
        protect_zero_slots=False,
    )
    if protect_anyang_cache:
        print("[ANYANG][SAFEGUARD] partial_failure; keep existing anyang cache")

    paju_slots = count_slots_for_prefix(availability, "paju:")
    paju_partial_failure = bool(getattr(crawl_paju, "LAST_PARTIAL_FAILURE", False))
    protect_paju_cache = target in ("all", "paju") and should_protect_cache(
        paju_slots,
        paju_partial_failure,
        protect_zero_slots=False,
    )
    if protect_paju_cache:
        print("[PAJU][SAFEGUARD] partial_failure; keep existing paju cache")

    yongin_facility_list_empty = not any(str(fid).startswith("yongin:") for fid in facilities)
    protect_yongin_cache = target in ("all", "yongin") and (
        yongin_facility_list_empty or "yongin:" in LAST_FAILED_PREFIXES
    )
    if protect_yongin_cache:
        reason = "facility_list_empty" if yongin_facility_list_empty else "partial_failure"
        print(f"[YONGIN][SAFEGUARD] {reason}; keep existing yongin cache")

    facilities_for_write = facilities
    availability_for_write = availability
    clear_target = target
    if protect_yongin_cache:
        facilities_for_write = {k: v for k, v in facilities_for_write.items() if not str(k).startswith("yongin:")}
        availability_for_write = {k: v for k, v in availability_for_write.items() if not str(k).startswith("yongin:")}
    if protect_goyang_cache:
        facilities_for_write = {k: v for k, v in facilities_for_write.items() if not str(k).startswith("goyang:")}
        availability_for_write = {k: v for k, v in availability_for_write.items() if not str(k).startswith("goyang:")}
    if protect_anyang_cache:
        facilities_for_write = {k: v for k, v in facilities_for_write.items() if not str(k).startswith("anyang:")}
        availability_for_write = {k: v for k, v in availability_for_write.items() if not str(k).startswith("anyang:")}
    if protect_paju_cache:
        facilities_for_write = {k: v for k, v in facilities_for_write.items() if not str(k).startswith("paju:")}
        availability_for_write = {k: v for k, v in availability_for_write.items() if not str(k).startswith("paju:")}
    facilities_for_write = {
        k: v for k, v in facilities_for_write.items()
        if is_frontend_facility_id(k)
    }
    availability_for_write = {
        k: v for k, v in availability_for_write.items()
        if is_frontend_facility_id(k)
    }
    excluded_cache_prefixes = []
    if protect_yongin_cache:
        excluded_cache_prefixes.append("yongin:")
    if protect_goyang_cache:
        excluded_cache_prefixes.append("goyang:")
    if protect_suwon_cache:
        excluded_cache_prefixes.append("suwon:")
    if protect_seongnam_cache:
        excluded_cache_prefixes.append("seongnam:")
    if protect_anyang_cache:
        excluded_cache_prefixes.append("anyang:")
    if protect_paju_cache:
        excluded_cache_prefixes.append("paju:")
    excluded_cache_prefixes.extend(sorted(LAST_FAILED_PREFIXES))
    failed_ids = failed_facility_ids(facilities)
    if LAST_FAILED_PREFIXES:
        facilities_for_write = {
            k: v for k, v in facilities_for_write.items()
            if not any(str(k).startswith(prefix) for prefix in LAST_FAILED_PREFIXES)
        }
        availability_for_write = {
            k: v for k, v in availability_for_write.items()
            if not any(str(k).startswith(prefix) for prefix in LAST_FAILED_PREFIXES)
        }
    with psycopg.connect(database_url) as conn:
        # Frontend tables and alarm housekeeping are DB work, so run them after crawling.
        ensure_extra_schema(conn)
        purge_blocked_frontend_prefixes(conn, commit=False)
        cleanup_tracking_tables(conn, commit=False)
        deleted_alarms = cleanup_expired_alarms(conn)
        if deleted_alarms:
            print(f"[ALARMS] expired deleted={deleted_alarms} (KST<{kst_today_yyyymmdd()})")

        mm = compute_minmax_yyyymmdd(availability_for_write)
        if mm:
            start_ymd, end_ymd = mm
            print(f"[CACHE] clear target={clear_target or '(skip)'} range={start_ymd}~{end_ymd}")
            clear_availability_cache_for_target(
                conn,
                clear_target,
                start_ymd,
                end_ymd,
                keep_yongin_today=False,
                exclude_prefixes=excluded_cache_prefixes,
                exclude_facility_ids=failed_ids,
                commit=False,
            )
        else:
            print("[CACHE] skip clear: no dates in availability")

        # 2) 프론트용 저장 (시설/availability_cache)
        cache_write_ok = True
        try:
            delete_expired_availability_cache(conn, commit=False)
            upsert_facilities_for_frontend(conn, facilities_for_write, commit=False)
            if clear_target in ("all", "yongin"):
                if YONGIN_FACILITY_LIST_PARTIAL_FAILURE:
                    print("[YONGIN][PRUNE] skipped: facility list partial failure")
                else:
                    prune_stale_yongin_facilities(conn, facilities_for_write.keys(), commit=False)
            if clear_target in ("all", "hanam"):
                prune_stale_prefix_facilities(conn, "hanam:", facilities_for_write.keys(), commit=False)
            if clear_target in ("all", "uiwang"):
                prune_stale_prefix_facilities(conn, "uiwang:", facilities_for_write.keys(), commit=False)
            if clear_target in ("all", "incheon"):
                prune_stale_prefix_facilities(conn, "incheon:", facilities_for_write.keys(), commit=False)
            upsert_availability_cache_for_frontend(
                conn,
                facilities_for_write,
                availability_for_write,
                keep_yongin_today=False,
                commit=False,
            )
            if goyang_failed_prefixes:
                mark_failed_goyang_sources(conn, goyang_failed_prefixes)
            conn.commit()
            cache_rows = sum(len(day_map or {}) for day_map in availability_for_write.values())
            cache_slots = sum(
                len(slots or [])
                for day_map in availability_for_write.values()
                for slots in (day_map or {}).values()
            )
            print(
                f"[CACHE] saved target={clear_target or '(all)'} "
                f"facilities={len(facilities_for_write)} rows={cache_rows} slots={cache_slots}"
            )
        except Exception as e:
            conn.rollback()
            cache_write_ok = False
            print(f"[WARN] frontend cache save failed; alarms skipped: {e}")

        if not cache_write_ok:
            print("[SUMMARY] alarms=0 (frontend cache write failed)")
            if (target == "seongnam"
                    and (os.getenv("SEONGNAM_COLLECTOR_MODE") or "").strip().lower() == "public_http"):
                raise RuntimeError("Seongnam cache save failed; transaction rolled back")
            return

        if target == "goyang" and goyang_partial_failure:
            # Persist verified sibling sources, but keep the run red and avoid
            # sending alarms from an incomplete regional observation.
            raise RuntimeError("Goyang crawl incomplete; healthy sources saved, failed sources preserved")

        if (target == "seongnam"
                and (os.getenv("SEONGNAM_COLLECTOR_MODE") or "").strip().lower() == "public_http"
                and any(fid.startswith("seongnam:") for fid in failed_ids)):
            raise RuntimeError("Seongnam crawl incomplete; verified dates saved, unknown dates blocked")

        # 3) alarms preload
        alarms = load_alarms(conn)
        if not alarms:
            print("[SUMMARY] alarms=0 (no work)")
            return

        # 4) subscription_id 목록 -> push_subscriptions preload
        sub_ids = sorted({str(a["subscription_id"]) for a in alarms if a.get("subscription_id")})
        push_map = load_push_subscriptions(conn, sub_ids)

        # 5) alarms를 정규화한다. baseline은 시간 조건별로 분리해 새 알람의 오탐을 막는다.
        alarm_records: List[dict] = []
        alarm_keys: List[Tuple[str, str, str]] = []
        for a in alarms:
            sid = str(a["subscription_id"])
            group = (a.get("court_group") or "").strip()
            ymd = to_yyyymmdd(a.get("date") or "")
            mode, hour = normalize_time_condition(a.get("time_mode"), a.get("time_hour"))
            if not sid or not group or len(ymd) != 8:
                continue
            baseline_group = alarm_baseline_group(group, mode, hour)
            record = {"sid": sid, "group": group, "ymd": ymd, "mode": mode, "hour": hour, "baseline_group": baseline_group}
            alarm_records.append(record)
            alarm_keys.append((sid, baseline_group, ymd))

        if not alarm_records:
            print("[SUMMARY] alarms valid=0 (bad date/group)")
            return

        # 6) baseline preload (한번에)
        baseline_map = preload_baseline(conn, alarm_keys)

        # 7) court_group별로, 해당 날짜 슬롯을 빠르게 모으기 위한 인덱스
        # group -> facility_ids
        group_to_fids: Dict[str, List[str]] = {}
        for fid, meta in facilities.items():
            fid = str(fid)
            title = meta.get("title") if isinstance(meta, dict) else str(meta)
            g = get_court_group(title, fid)
            group_to_fids.setdefault(g, []).append(fid)

        # 8) 모든 알람에서 "현재 슬롯 후보(slot_key)"를 먼저 모아서
        #    sent_slots를 한번에 preload 하기 위한 candidate set 생성
        #    (sent_slots preload는 subscription_id+slot_key 조합을 batch로 한 번에)
        key_to_current_slots: Dict[Tuple[str, str, str], Set[str]] = {}
        all_candidate_slot_keys: Set[str] = set()

        for alarm in alarm_records:
            sid = alarm["sid"]
            group = alarm["group"]
            ymd = alarm["ymd"]
            mode = alarm["mode"]
            hour = alarm["hour"]
            baseline_group = alarm["baseline_group"]
            fids = group_to_fids.get(group, [])
            current_key = (sid, baseline_group, ymd)
            if not fids:
                key_to_current_slots[current_key] = set()
                continue

            cur_slots: Set[str] = set()
            for fid in fids:
                if any(str(fid).startswith(prefix) for prefix in excluded_cache_prefixes):
                    continue
                day_map = availability.get(str(fid)) or {}
                slots = day_map.get(ymd) or []
                meta = facilities.get(str(fid)) if isinstance(facilities, dict) else {}
                for t in slots:
                    if not alarm_slot_is_current(meta, ymd, t, fid):
                        continue
                    if not slot_matches_time_condition(t, mode, hour):
                        continue
                    sk = slot_key_from_time(t)
                    if sk:
                        cur_slots.add(sk)

                        all_candidate_slot_keys.add(sent_slot_key(baseline_group, ymd, sk))

            key_to_current_slots[current_key] = cur_slots

        # 9) sent_slots preload (한 번에)
        sent_map = preload_sent_slots(conn, sub_ids, sorted(all_candidate_slot_keys))

        # 10) 알림 처리
        push_requests = 0
        baseline_inserts = 0
        added_total = 0

        for alarm in alarm_records:
            sid = alarm["sid"]
            group = alarm["group"]
            ymd = alarm["ymd"]
            mode = alarm["mode"]
            hour = alarm["hour"]
            baseline_group = alarm["baseline_group"]
            base_key = (sid, baseline_group, ymd)
            cur_slots = key_to_current_slots.get(base_key, set())

            # push 구독이 없으면 스킵
            sub_info = push_map.get(sid)
            if not sub_info:
                continue

            # baseline이 없다면: "첫 실행"으로 보고 baseline 저장 후 알림 스킵
            baseline = baseline_map.get(base_key)
            if not baseline:
                if cur_slots:
                    insert_baseline(conn, sid, baseline_group, ymd, cur_slots)
                    baseline_inserts += 1
                    baseline_map[base_key] = set(cur_slots)
                continue

            # baseline 이후 신규 슬롯 = cur - baseline
            added = cur_slots - baseline
            if not added:
                continue

            # 이미 보낸 슬롯 제외
            already_sent = sent_map.get(sid, set())
            to_send = [
                sk for sk in sorted(added)
                if sent_slot_key(baseline_group, ymd, sk) not in already_sent
            ]
            if not to_send:
                continue

            # 푸시 메시지 구성
            # 너무 길면 잘라서 요약
            preview = ", ".join(to_send[:6])
            more = "" if len(to_send) <= 6 else f" 외 {len(to_send)-6}개"

            title = "🎾 예약 오픈"
            condition = time_condition_label(mode, hour)
            body = f"{group} {ymd[4:6]}/{ymd[6:8]} {condition} 신규 슬롯: {preview}{more}"

            try:
                send_push(sub_info, title, body)
                push_requests += 1
                added_total += len(to_send)

                # sent_slots bulk insert를 위해 누적
                for sk in to_send:
                    sent_key = sent_slot_key(baseline_group, ymd, sk)
                    sent_rows.append((sid, sent_key))
                    sent_map.setdefault(sid, set()).add(sent_key)

            except WebPushException as e:
                code = getattr(getattr(e, "response", None), "status_code", None)
                print(f"[PUSH_FAIL] sid={sid} group={group} date={ymd} status={code} err={e}")

        # 11) slots_snapshot 갱신(시설/날짜 단위로는 availability 기준으로 계속 갱신)
        #     (이 테이블은 “원본 슬롯 변화 기록” 용도라 alarms와 별개로 유지 가능)
        for fid, day_map in (availability_for_write or {}).items():
            fid = str(fid)
            for ymd, slots in (day_map or {}).items():
                if not ymd or len(ymd) != 8:
                    continue
                d = yyyymmdd_to_date(ymd)
                for t in (slots or []):
                    sk = slot_key_from_time(t)
                    if sk:
                        snapshot_rows.append((fid, d, sk))

        # 12) bulk flush
        try:
            bulk_upsert_slots_snapshot(conn, snapshot_rows)
        except Exception as e:
            print(f"[WARN] slots_snapshot bulk upsert failed: {e}")

        try:
            bulk_mark_sent(conn, sent_rows)
        except Exception as e:
            print(f"[WARN] sent_slots bulk insert failed: {e}")

        print(f"[SUMMARY] alarms={len(alarm_keys)} baseline_inserts={baseline_inserts} push_requests={push_requests} sent_slots_added={added_total}")


if __name__ == "__main__":
    main()
