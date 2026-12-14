import hashlib
import logging
import math
import os
import re
import secrets
import sys
import time
import uuid
from urllib.parse import parse_qs, urlsplit
import json
import requests
import gspread


from zoneinfo import ZoneInfo
from datetime import datetime, date, timedelta
from oauth2client.service_account import ServiceAccountCredentials

META_API_VERSION = "v27.0"
JST = ZoneInfo("Asia/Tokyo")
DEFAULT_WORKSHEET_NAME = "gitreport"

class ExportError(Exception):
    """Safe for logs. Messages contain only fixed labels and validated numbers."""


class MetaTransientError(ExportError):
    """A Meta error that is expected to clear on retry."""


# Meta の一時的エラー（再試行で解消するもの）
META_TRANSIENT_CODES = {1, 2, 4, 17, 341, 613, 80000, 80004}
META_TRANSIENT_SUBCODES = {1504043, 1504022, 2490547}
# 再試行までの待ち時間（秒）。合計で最大約7.5分待つ
META_RETRY_WAITS = [30, 60, 120, 240]


def main():
    print("=== Start Meta Export ===")
    config = load_secret()

    resolved = resolve_config(config)
    validate_config(resolved)

    dest = resolved["sheet"]
    book = connect_spreadsheet(dest["spreadsheet_id"], dest["google_service_account"])
    lease = acquire_lease(book, dest["worksheet_name"])
    if lease is None:
        print("Export skipped: another run owns the destination.")
        return
    try:
        rows, failed_scopes = collect_rows(resolved)
        if failed_scopes:
            kept = previous_scope_rows(book, dest["worksheet_name"], failed_scopes)
            print(f"WARNING: kept previous sheet rows for {', '.join(sorted(failed_scopes))}: {len(kept)} rows")
            rows = sort_rows(rows + kept)
        write_to_sheet(book, dest["worksheet_name"], rows, lease)
    except BaseException:
        release_lease(book, lease)
        raise
    print(f"Total rows written: {len(rows)}")
    print("=== Completed ===")


def collect_rows(resolved):
    month_ranges, daily_since, daily_until = get_target_date_ranges()
    print_target_ranges(month_ranges, daily_since, daily_until)

    rows = []

    campaign_rows = fetch_campaign_monthly_rows(
        act_id=resolved["meta"]["account_id"],
        token=resolved["meta"]["token"],
        until=daily_until,
    )
    rows += campaign_rows
    print(f"campaign rows: {len(campaign_rows)}")

    cp_day_rows = fetch_cp_day_rows(
        act_id=resolved["meta"]["account_id"],
        token=resolved["meta"]["token"],
        since=daily_since,
        until=daily_until,
    )
    rows += cp_day_rows
    print(f"cp_day rows: {len(cp_day_rows)}")

    failed_scopes = set()
    act_id = resolved["meta"]["account_id"]
    token = resolved["meta"]["token"]

    detail_scopes = [
        ("ad", lambda fields: fetch_ad_monthly_rows(
            act_id=act_id, token=token, month_ranges=month_ranges,
            fields=fields, retry_waits=SOFT_RETRY_WAITS)),
        ("adset_gen", lambda fields: fetch_adset_breakdown_rows(
            act_id, token, month_ranges, "gender", "adset_gen",
            fields=fields, retry_waits=SOFT_RETRY_WAITS)),
        ("adset_age", lambda fields: fetch_adset_breakdown_rows(
            act_id, token, month_ranges, "age", "adset_age",
            fields=fields, retry_waits=SOFT_RETRY_WAITS)),
        ("adset_pf", lambda fields: fetch_adset_breakdown_rows(
            act_id, token, month_ranges, "publisher_platform", "adset_pf",
            fields=fields, retry_waits=SOFT_RETRY_WAITS)),
    ]
    for scope, fetch in detail_scopes:
        scope_rows = fetch_scope_safely(scope, fetch)
        if scope_rows is None:
            failed_scopes.add(scope)
            print(f"{scope} rows: FAILED (previous rows will be kept)")
        else:
            rows += scope_rows
            print(f"{scope} rows: {len(scope_rows)}")

    return sort_rows(rows), failed_scopes


def load_secret():
    secret_env = os.environ.get("APP_SECRET_JSON")
    if not secret_env:
        raise ExportError("APP_SECRET_JSON is not set")

    try:
        return json.loads(secret_env)
    except json.JSONDecodeError:
        raise ExportError("APP_SECRET_JSON is invalid JSON.") from None


def resolve_config(config):
    meta_conf = config.get("meta", {})
    sheets_conf = config.get("sheets", {})

    spreadsheet_id = sheets_conf.get("spreadsheet_id")
    if not spreadsheet_id:
        legacy_sheet_id = config.get("s_id")
        if isinstance(legacy_sheet_id, list):
            spreadsheet_id = legacy_sheet_id[0] if legacy_sheet_id else None
        else:
            spreadsheet_id = legacy_sheet_id

    worksheet_name = sheets_conf.get("worksheet_name") or DEFAULT_WORKSHEET_NAME

    google_service_account = config.get("gcp_service_account") or config.get("g_creds")
    google_service_account = normalize_google_service_account(google_service_account)

    return {
        "meta": {
            "token": meta_conf.get("token") or config.get("m_token"),
            "account_id": meta_conf.get("account_id") or config.get("m_act_id"),
        },
        "sheet": {
            "spreadsheet_id": spreadsheet_id,
            "worksheet_name": worksheet_name,
            "google_service_account": google_service_account,
        },
    }


def validate_config(resolved):
    required = {
        "meta.token": resolved["meta"]["token"],
        "meta.account_id": resolved["meta"]["account_id"],
        "sheet.spreadsheet_id": resolved["sheet"]["spreadsheet_id"],
        "sheet.google_service_account": resolved["sheet"]["google_service_account"],
    }

    missing = [k for k, v in required.items() if not v]
    if missing:
        raise ExportError(f"Missing required config keys: {', '.join(missing)}")


def normalize_google_service_account(creds):
    if not creds:
        return None

    fixed = dict(creds)
    private_key = fixed.get("private_key", "")
    if private_key:
        fixed["private_key"] = private_key.replace("\\n", "\n")
    return fixed


def normalize_meta_act_id(raw_act_id):
    cleaned = (
        str(raw_act_id)
        .replace("act=", "")
        .replace("act_", "")
        .replace("act", "")
        .strip()
    )
    if not re.fullmatch(r"[0-9]+", cleaned):
        raise ExportError("Invalid Meta account ID.")
    return f"act_{cleaned}"


def get_target_date_ranges():
    today_jst = datetime.now(JST).date()
    yesterday = today_jst - timedelta(days=1)

    # 当月1日
    current_month_start = date(today_jst.year, today_jst.month, 1)

    month_ranges = []

    # 当月（1日〜前日）
    if yesterday >= current_month_start:
        month_ranges.append({
            "label": current_month_start.strftime("%Y-%m"),
            "since": current_month_start,
            "until": yesterday,
        })

    # 当月を含めて合計2ヶ月分（月初は過去2ヶ月）
    cursor = current_month_start - timedelta(days=1)
    for _ in range(2 - len(month_ranges)):
        month_start = date(cursor.year, cursor.month, 1)
        next_month_start = (
            date(cursor.year + 1, 1, 1)
            if cursor.month == 12
            else date(cursor.year, cursor.month + 1, 1)
        )
        month_end = next_month_start - timedelta(days=1)

        month_ranges.append({
            "label": month_start.strftime("%Y-%m"),
            "since": month_start,
            "until": month_end,
        })

        cursor = month_start - timedelta(days=1)

    month_ranges = sorted(month_ranges, key=lambda x: x["since"])

    daily_since = month_ranges[0]["since"]
    daily_until = yesterday

    return month_ranges, daily_since, daily_until


def print_target_ranges(month_ranges, daily_since, daily_until):
    text = ", ".join(
        [f"{r['label']}({r['since']} to {r['until']})" for r in month_ranges]
    )
    print(f"Target monthly ranges: {text}")
    print(f"Target daily range: {daily_since} to {daily_until}")


def campaign_group_name(name):
    match = re.search(r"(?:【(旅マエ|旅ナカ)】|(旅マエ|旅ナカ)_)([^_]+)(?:_|$)", name)
    if not match:
        raise ExportError("Campaign name does not match the grouping rules.")
    store = match.group(3).strip()
    if not store:
        raise ExportError("Campaign store name is missing.")
    return f"{match.group(1) or match.group(2)}_{store}"


def fetch_campaign_monthly_rows(act_id, token, until):
    since = date(2026, 4, 1)
    if until < since:
        return []
    normalized_act_id = normalize_meta_act_id(act_id)
    items = fetch_meta_insights(
        act_id=normalized_act_id,
        token=token,
        since=since,
        until=until,
        level="campaign",
        fields=[
            "campaign_name",
            "impressions",
            "inline_link_clicks",
            "spend",
            "instagram_profile_visits",
            "instagram_profile_follow",
        ],
        time_increment="monthly",
    )
    groups = {}
    for item in items:
        try:
            day = date.fromisoformat(item["date_start"])
        except (KeyError, TypeError, ValueError):
            raise ExportError("Meta returned an invalid date.") from None
        group = campaign_group_name(item["campaign_name"])
        key = (day.strftime("%Y-%m"), group)
        metrics = extract_common_metrics(item)
        if key not in groups:
            groups[key] = metrics
        else:
            for metric, value in metrics.items():
                groups[key][metric] += value

    rows = []
    for (month, group), metrics in groups.items():
        metrics["amount_spent"] = round(metrics["amount_spent"], 2)
        rows.append(make_output_row(
            media="meta", scope="campaign", month=month, day="",
            campaign_name=group, adset_name="", ad_name="", gender="",
            age="", publisher_platform="", **metrics,
        ))
    return rows


def fetch_cp_day_rows(act_id, token, since, until):
    rows = []
    normalized_act_id = normalize_meta_act_id(act_id)

    items = fetch_meta_insights(
        act_id=normalized_act_id,
        token=token,
        since=since,
        until=until,
        level="campaign",
        fields=[
            "campaign_name",
            "impressions",
            "inline_link_clicks",
            "spend",
            "instagram_profile_visits",
            "instagram_profile_follow",
        ],
        time_increment="1",
    )

    groups = {}
    for item in items:
        day = item["date_start"]
        group = campaign_group_name(item["campaign_name"])
        key = (day, group)
        metrics = extract_common_metrics(item)
        if key not in groups:
            groups[key] = metrics
        else:
            for metric, value in metrics.items():
                groups[key][metric] += value

    for (day, group), metrics in groups.items():
        metrics["amount_spent"] = round(metrics["amount_spent"], 2)
        rows.append(make_output_row(
            media="meta", scope="cp_day", month=to_month(day), day=day,
            campaign_name=group, adset_name="", ad_name="", gender="",
            age="", publisher_platform="", **metrics,
        ))
    return rows


AD_FIELDS = [
    "campaign_name", "adset_name", "ad_name",
    "impressions", "inline_link_clicks", "spend",
    "instagram_profile_visits", "instagram_profile_follow",
]


def fetch_ad_monthly_rows(act_id, token, month_ranges, fields=None, retry_waits=None):
    rows = []
    normalized_act_id = normalize_meta_act_id(act_id)
    for month_range in month_ranges:
        items = fetch_meta_insights(
            act_id=normalized_act_id,
            token=token,
            since=month_range["since"],
            until=month_range["until"],
            level="ad",
            fields=resolve_fields(AD_FIELDS, fields),
            time_increment="monthly",
            retry_waits=retry_waits,
        )
        for item in items:
            rows.append(make_output_row(
                media="meta", scope="ad", month=month_range["label"], day="",
                campaign_name=item["campaign_name"], adset_name=item["adset_name"],
                ad_name=item["ad_name"], gender="", age="", publisher_platform="",
                **extract_common_metrics(item),
            ))
    return rows


ADSET_BREAKDOWN_FIELDS = [
    "campaign_name",
    "adset_name",
    "impressions",
    "inline_link_clicks",
    "spend",
    "instagram_profile_visits",
    "instagram_profile_follow",
]
INSTAGRAM_FIELDS = ("instagram_profile_visits", "instagram_profile_follow")


SOFT_RETRY_WAITS = [30, 60]


def fetch_scope_safely(scope, fetch):
    """Returns rows, or None if the scope could not be fetched at all."""
    try:
        return fetch(None)
    except ExportError as exc:
        print(f"{scope}: full fields failed ({exc}). Trying without Instagram fields.")
    try:
        rows = fetch("no_instagram")
        print(f"{scope}: fetched without Instagram fields (set to 0).")
        return rows
    except ExportError as exc:
        print(f"WARNING: {scope} could not be fetched ({exc}).")
        return None


def resolve_fields(base_fields, fields):
    if fields == "no_instagram":
        return [f for f in base_fields if f not in INSTAGRAM_FIELDS]
    return fields or base_fields


def previous_scope_rows(book, title, scopes):
    """Read the current sheet and return its rows for the given scopes."""
    escaped = title.replace("'", "''")
    try:
        result = book.values_get(f"'{escaped}'!A:O", params={"valueRenderOption": "FORMATTED_VALUE"})
    except Exception:
        print("WARNING: could not read previous rows; failed scopes will be empty.")
        return []
    kept = []
    for row in result.get("values", [])[1:]:
        if len(row) >= 2 and row[0] == "meta" and row[1] in scopes:
            kept.append((list(row) + [""] * len(HEADER))[:len(HEADER)])
    return kept


def fetch_adset_breakdown_rows(act_id, token, month_ranges, breakdown, scope_name,
                               fields=None, retry_waits=None):
    rows = []
    normalized_act_id = normalize_meta_act_id(act_id)

    for month_range in month_ranges:
        items = fetch_meta_insights(
            act_id=normalized_act_id,
            token=token,
            since=month_range["since"],
            until=month_range["until"],
            level="adset",
            fields=resolve_fields(ADSET_BREAKDOWN_FIELDS, fields),
            time_increment="monthly",
            breakdowns=[breakdown],
            retry_waits=retry_waits,
        )

        for item in items:
            metrics = extract_common_metrics(item)

            gender = item.get("gender", "") if breakdown == "gender" else ""
            age = item.get("age", "") if breakdown == "age" else ""
            publisher_platform = item.get("publisher_platform", "") if breakdown == "publisher_platform" else ""

            rows.append(make_output_row(
                media="meta",
                scope=scope_name,
                month=month_range["label"],
                day="",
                campaign_name=item.get("campaign_name", ""),
                adset_name=item.get("adset_name", ""),
                ad_name="",
                gender=gender,
                age=age,
                publisher_platform=publisher_platform,
                impressions=metrics["impressions"],
                link_clicks=metrics["link_clicks"],
                amount_spent=metrics["amount_spent"],
                instagram_profile_visits=metrics["instagram_profile_visits"],
                instagram_profile_follow=metrics["instagram_profile_follow"],
            ))

    return rows


def api_json(service, method, url, **kwargs):
    try:
        response = requests.request(method, url, timeout=180, allow_redirects=False, **kwargs)
    except requests.RequestException:
        raise MetaTransientError(f"{service} connection failed.") from None
    status = response.status_code
    try:
        data = response.json()
    except ValueError:
        raise ExportError(f"{service} invalid JSON (HTTP {status}).") from None
    has_error = isinstance(data, dict) and "error" in data
    if not 200 <= status < 300 or has_error:
        error = data.get("error") if has_error else None
        details = ""
        transient = status >= 500
        if isinstance(error, dict):
            for key in ("code", "error_subcode"):
                if type(error.get(key)) is int:
                    details += f", {key}={error[key]}"
            if (error.get("is_transient") is True
                    or error.get("code") in META_TRANSIENT_CODES
                    or error.get("error_subcode") in META_TRANSIENT_SUBCODES):
                transient = True
        error_class = MetaTransientError if transient else ExportError
        raise error_class(f"{service} failed (HTTP {status}{details}).")
    return data


def api_json_with_retry(service, method, url, retry_waits=None, **kwargs):
    waits = META_RETRY_WAITS if retry_waits is None else retry_waits
    for attempt, wait in enumerate([*waits, None], start=1):
        try:
            return api_json(service, method, url, **kwargs)
        except MetaTransientError as exc:
            if wait is None:
                raise
            print(f"{exc} Retrying in {wait}s (attempt {attempt}/{len(waits)}).")
            time.sleep(wait)


def valid_count(value):
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        return False
    try:
        number = float(value)
        return math.isfinite(number) and number >= 0
    except (ValueError, OverflowError):
        return False


def validate_meta_row(row, fields, breakdowns, since, until, daily):
    if not isinstance(row, dict):
        raise ExportError("Meta returned an invalid report row.")
    for field in ("impressions", "spend"):
        if not valid_count(row.get(field)):
            raise ExportError("Meta returned an invalid delivery metric.")
    # Meta may omit events with no activity. Keep the original zero on omission.
    for field in ("inline_link_clicks", "instagram_profile_visits", "instagram_profile_follow"):
        if field in row and not valid_count(row[field]):
            raise ExportError("Meta returned an invalid event metric.")
    for field in (*fields, *breakdowns):
        if field.endswith("_name") or field in breakdowns:
            if not isinstance(row.get(field), str) or (field in breakdowns and not row[field]):
                raise ExportError("Meta returned an invalid report dimension.")
    if daily:
        try:
            day = date.fromisoformat(row["date_start"])
            if not since <= day <= until or day.isoformat() != row["date_start"]:
                raise ValueError
        except (KeyError, TypeError, ValueError):
            raise ExportError("Meta returned an invalid date.") from None


def next_cursor(data, endpoint):
    paging = data.get("paging", {})
    if not isinstance(paging, dict):
        raise ExportError("Meta returned invalid paging.")
    if "next" not in paging:
        return None
    link = paging["next"]
    if not isinstance(link, str):
        raise ExportError("Meta returned an invalid next page.")
    parts = urlsplit(link)
    if (parts.scheme != "https" or parts.netloc != "graph.facebook.com"
            or parts.path != urlsplit(endpoint).path or parts.fragment):
        raise ExportError("Meta returned an unexpected next page.")
    query = parse_qs(parts.query, keep_blank_values=True)
    after = query.get("after", [])
    if len(after) != 1 or not after[0] or any(k in query for k in ("before", "offset", "__paging_token")):
        raise ExportError("Meta returned unsupported pagination.")
    cursors = paging.get("cursors", {})
    if not isinstance(cursors, dict) or cursors.get("after", after[0]) != after[0]:
        raise ExportError("Meta returned inconsistent cursors.")
    return after[0]


def fetch_meta_insights(act_id, token, since, until, level, fields, time_increment, breakdowns=None, date_preset=None, retry_waits=None):
    url = f"https://graph.facebook.com/{META_API_VERSION}/{act_id}/insights"
    params = {
        "level": level,
        "fields": ",".join(fields),
        "time_increment": time_increment,
        "limit": 5000,
    }
    if date_preset:
        params["date_preset"] = date_preset
    else:
        params["time_range"] = json.dumps({"since": since.isoformat(), "until": until.isoformat()})
    if breakdowns:
        params["breakdowns"] = ",".join(breakdowns)
    headers = {"Authorization": f"Bearer {token}"}
    all_rows = []
    seen = set()
    while True:
        data = api_json_with_retry("Meta API", "GET", url, retry_waits=retry_waits, headers=headers, params=params)
        if not isinstance(data, dict) or not isinstance(data.get("data"), list):
            raise ExportError("Meta returned an invalid data array.")
        for row in data["data"]:
            validate_meta_row(row, fields, breakdowns or (), since, until, time_increment == "1")
            all_rows.append(row)
        after = next_cursor(data, url)
        if after is None:
            return all_rows
        if after in seen:
            raise ExportError("Meta pagination repeated a cursor.")
        seen.add(after)
        params["after"] = after


def extract_common_metrics(item):
    impressions = to_int(item.get("impressions"))
    link_clicks = to_int(item.get("inline_link_clicks"))
    amount_spent = round(to_float(item.get("spend")) * 1.25, 2)
    instagram_profile_visits = to_int(item.get("instagram_profile_visits"))

    instagram_profile_follow = to_int(item.get("instagram_profile_follow"))

    return {
        "impressions": impressions,
        "link_clicks": link_clicks,
        "amount_spent": amount_spent,
        "instagram_profile_visits": instagram_profile_visits,
        "instagram_profile_follow": instagram_profile_follow,
    }


def make_output_row(
    media,
    scope,
    month,
    day,
    campaign_name,
    adset_name,
    ad_name,
    gender,
    age,
    publisher_platform,
    impressions,
    link_clicks,
    amount_spent,
    instagram_profile_visits,
    instagram_profile_follow,
):
    return [
        media,
        scope,
        month,
        day,
        campaign_name,
        adset_name,
        ad_name,
        gender,
        age,
        publisher_platform,
        impressions,
        link_clicks,
        amount_spent,
        instagram_profile_visits,
        instagram_profile_follow,
    ]


def connect_spreadsheet(sheet_id, google_creds_dict):
    try:
        scope = [
            "https://spreadsheets.google.com/feeds",
            "https://www.googleapis.com/auth/drive",
        ]
        creds = ServiceAccountCredentials.from_json_keyfile_dict(
            google_creds_dict, scope
        )
        client = gspread.authorize(creds)
        spreadsheet = client.open_by_key(sheet_id)
        print("Google Sheets connected successfully")
        return spreadsheet
    except Exception:
        raise ExportError("Google Sheets connection failed.") from None


HEADER = [
    'media', 'scope', 'month', 'day', 'campaign_name', 'adset_name', 'ad_name',
    'gender', 'age', 'publisher_platform', 'impressions', 'link_clicks',
    'amount_spent', 'instagram_profile_visits', 'instagram_profile_follow',
]


LEASE_SECONDS = 3600


def sheet_state(book):
    return book.fetch_sheet_metadata(params={
        "fields": "sheets(properties(sheetId,title,sheetType,gridProperties(rowCount,columnCount))),"
                  "namedRanges(namedRangeId,name)"
    })


def range_names(state):
    return {item["name"]: item["namedRangeId"] for item in state.get("namedRanges", [])}


def delete_range(range_id):
    return {"deleteNamedRange": {"namedRangeId": range_id}}


def add_range(name, range_id, sheet_id):
    return {"addNamedRange": {"namedRange": {
        "name": name, "namedRangeId": range_id,
        "range": {"sheetId": sheet_id, "startRowIndex": 0, "endRowIndex": 1,
                  "startColumnIndex": 0, "endColumnIndex": 1},
    }}}


def lease_time(range_id):
    match = re.fullmatch(r"prc_([0-9]+)_[0-9a-f]{32}", range_id)
    if not match:
        raise ExportError("Unexpected Sheets lock. Check named ranges.")
    return int(match.group(1))


def acquire_lease(book, title):
    # All runners compete for one unique name. Each acquisition uses a fresh ID.
    key = hashlib.sha256(title.casefold().encode()).hexdigest()[:24]
    lock = "prc_lock_" + key
    state = sheet_state(book)
    existing = range_names(state).get(lock)
    now = int(time.time())
    if existing and now < lease_time(existing) + LEASE_SECONDS:
        return None
    token = f"prc_{now}_{uuid.uuid4().hex}"
    anchor = next(s["properties"]["sheetId"] for s in state["sheets"]
                  if s["properties"].get("sheetType", "GRID") == "GRID"
                  and not re.fullmatch(r"prc_[0-9]+_[0-9a-f]{32}", s["properties"]["title"]))
    lease = {"id": token, "name": lock, "receipt_prefix": "prc_done_" + key + "_",
             "anchor": anchor}
    # A temporary hidden tab lets Sheets apply its actual USER_ENTERED parser.
    stage_id = secrets.randbelow(2**31 - 1) + 1
    lease["stage_id"] = stage_id
    ops = cleanup_requests(state, existing) if existing else []
    ops.append({"addSheet": {"properties": {"sheetId": stage_id, "title": token,
                "hidden": True, "gridProperties": {"rowCount": 1, "columnCount": 15}}}})
    ops.append(add_range(lock, token, anchor))
    try:
        book.batch_update({"requests": ops})
    except Exception:
        owner = range_names(sheet_state(book)).get(lock)
        if owner == token:
            return lease
        if owner and owner != existing:
            return None
        raise ExportError("Sheets lock acquisition failed.") from None
    return lease


def cleanup_requests(state, token):
    ops = [delete_range(token)]
    for sheet in state["sheets"]:
        if sheet["properties"]["title"] == token:
            ops.append({"deleteSheet": {"sheetId": sheet["properties"]["sheetId"]}})
    return ops


def release_lease(book, lease):
    # IDs are never reused. A delayed cleanup cannot unlock the successor.
    try:
        state = sheet_state(book)
        if range_names(state).get(lease["name"]) == lease["id"]:
            book.batch_update({"requests": cleanup_requests(state, lease["id"])})
    except Exception:
        print("Sheets lock cleanup unconfirmed. Expiry permits recovery.", file=sys.stderr)


def previous_report_height(book, title, new_height):
    escaped = title.replace("'", "''")
    result = book.values_get(f"'{escaped}'!A:O", params={"valueRenderOption": "FORMULA"})
    values = result.get("values", [])
    height = 0
    if values and values[0] in (HEADER, [*HEADER[:-1], "instagram_follows"]):
        height = 1
        for row in values[1:]:
            if len(row) < 3 or row[0] != "meta":
                break
            if row[1] not in {"campaign", "ad_day", "cp_day", "ad", "adset_gen", "adset_age", "adset_pf"}:
                break
            height += 1
    if any(any(cell != "" for cell in row) for row in values[height:new_height]):
        raise ExportError("Sheets output overlaps existing non-report data.")
    return height


def stage_values(book, lease, output, target):
    stage = lease["stage_id"]
    stage_title = lease["id"]
    width = len(HEADER)
    ops = [{"updateSheetProperties": {"properties": {
        "sheetId": stage, "gridProperties": {"rowCount": len(output)}},
        "fields": "gridProperties.rowCount"}}]
    if target:
        grid = target["gridProperties"]
        bounds = {"startRowIndex": 0, "endRowIndex": min(len(output), grid["rowCount"]),
                  "startColumnIndex": 0, "endColumnIndex": min(width, grid["columnCount"])}
        ops.append({"copyPaste": {"source": dict(bounds, sheetId=target["sheetId"]),
                                 "destination": dict(bounds, sheetId=stage),
                                 "pasteType": "PASTE_FORMAT"}})
    book.batch_update({"requests": ops})
    # Use the same workbook locale, cell formats and A1 coordinates as the final tab.
    area = f"'{stage_title}'!A1:O{len(output)}"
    book.values_update(area, params={"valueInputOption": "USER_ENTERED"}, body={"values": output})
    state = book.fetch_sheet_metadata(params={
        "ranges": area, "fields": "sheets(properties(sheetId),data(rowData(values("
                                 "userEnteredValue,userEnteredFormat(numberFormat)))))"})
    staged = state["sheets"][0]
    cells = staged["data"][0]["rowData"]
    if staged["properties"]["sheetId"] != stage or len(cells) != len(output):
        raise ExportError("Sheets returned incomplete staged values.")
    # The guaranteed first column distinguishes a parsed report row from missing grid data.
    for index, row in enumerate(cells):
        first = row["values"][0].get("userEnteredValue", {})
        if first.get("stringValue") != output[index][0]:
            raise ExportError("Sheets returned an invalid staged row.")
    return cells


def write_to_sheet(book, title, rows, lease):
    state = sheet_state(book)
    names = range_names(state)
    if names.get(lease["name"]) != lease["id"]:
        raise ExportError("Sheets lock ownership changed.")
    # A missing owner ID invalidates this *whole* batch even after the preliminary read.
    receipt_id = "receipt_" + lease["id"]
    receipt = lease["receipt_prefix"] + lease["id"]
    ops = [{"updateNamedRange": {"namedRange": {"namedRangeId": lease["id"], "name": receipt},
                                 "fields": "name"}},
           delete_range(lease["id"]), add_range(receipt, receipt_id, lease["anchor"])]
    # Keep receipts long enough for a timed-out writer to confirm its own commit.
    cutoff = int(time.time()) - 86400
    for name, range_id in names.items():
        saved_token = range_id.removeprefix("receipt_")
        if name == lease["receipt_prefix"] + saved_token and lease_time(saved_token) < cutoff:
            ops.append(delete_range(range_id))
    props = next((s["properties"] for s in state["sheets"]
                  if s["properties"]["title"] == title), None)
    output = [HEADER, *rows]
    if props is None:
        sheet_id = secrets.randbelow(2**31 - 1) + 1
        height = len(output)
        ops.append({"addSheet": {"properties": {
            "sheetId": sheet_id, "title": title,
            "gridProperties": {"rowCount": max(1000, height), "columnCount": len(HEADER)},
        }}})
    else:
        sheet_id = props["sheetId"]
        grid = props["gridProperties"]
        height = max(len(output), previous_report_height(book, title, len(output)))
        for dimension, current, needed in (("ROWS", grid["rowCount"], height),
                                            ("COLUMNS", grid["columnCount"], len(HEADER))):
            if needed > current:
                ops.append({"appendDimension": {"sheetId": sheet_id, "dimension": dimension,
                                                "length": needed - current}})
    cell_rows = stage_values(book, lease, output, props)
    bounds = {"sheetId": sheet_id, "startRowIndex": 0, "endRowIndex": len(output),
              "startColumnIndex": 0, "endColumnIndex": len(HEADER)}
    ops.append({"updateCells": {"range": bounds, "rows": cell_rows,
                                "fields": "userEnteredValue,userEnteredFormat.numberFormat"}})
    if height > len(output):
        tail = dict(bounds, startRowIndex=len(output), endRowIndex=height)
        ops.append({"updateCells": {"range": tail, "fields": "userEnteredValue"}})
    ops.append({"deleteSheet": {"sheetId": lease["stage_id"]}})

    try:
        book.batch_update({"requests": ops})
    except Exception:
        try:
            confirmed = range_names(sheet_state(book)).get(receipt) == receipt_id
        except Exception:
            raise ExportError("Sheets commit could not be confirmed.") from None
        if not confirmed:
            raise ExportError("Sheets commit was not confirmed.") from None


def sort_rows(rows):
    scope_order = {
        "campaign": 0,
        "cp_day": 1,
        "ad": 2,
        "adset_gen": 3,
        "adset_age": 4,
        "adset_pf": 5,
    }

    def sort_key(row):
        return (
            row[0],   # media
            scope_order.get(row[1], 999),
            row[2],   # month
            row[3],   # day
            row[4],   # campaign_name
            row[5],   # adset_name
            row[6],   # ad_name
            row[7],   # gender
            row[8],   # age
            row[9],   # publisher_platform
        )

    return sorted(rows, key=sort_key)


def to_month(value):
    if not value:
        return ""
    return str(value)[:7]


def to_int(value):
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return 0


def to_float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


if __name__ == "__main__":
    logging.disable(logging.CRITICAL)
    try:
        main()
    except ExportError as exc:
        sys.exit(str(exc))
    except Exception:
        sys.exit("Export failed: unexpected configuration, service, or response error.")
