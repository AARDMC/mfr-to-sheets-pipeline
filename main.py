import os
import json
import asyncio
import random
import time
import aiohttp
import orjson
import gspread
from google.oauth2.service_account import Credentials

# --- 1. CONFIGURATION ---
SHEET_ID = "1Gl1p5-S1rTe5VgeU_TpqApFPtdRyFNrWM1bSAWoDnhU"
# The old list endpoint (mfr.moh.gov.et/api/Facility/GetFacilities) is broken
# server-side. The public register exposes a working, unauthenticated proxy.
LIST_API_URL = "https://mfrpublic.moh.gov.et/api/mfr/facility/GetFacilities"
DETAIL_API_BASE_URL = "https://mfr.moh.gov.et/api/facility/?id="
TARGET_REGION = "Addis Ababa City Administration"
REGION_ID = 1
GUARANTEED_IDS = [1098114]

# ⚡ PERFORMANCE / RELIABILITY TUNING
MAX_CONCURRENT_PAGES = 40
MAX_CONCURRENT_DETAILS = 45
RESCUE_CONCURRENCY = 8       # slow second pass for requests that failed under load
BATCH_WRITE_SIZE = 500
PAGE_SIZE = 100            # public proxy rejects showPerPage > 100
MAX_PAGES = 150
HTTP_TIMEOUT = 30            # total seconds per request (15 was too tight at 45 concurrent)


# --- 2. HELPERS ---
def backoff(attempt, base=1, cap=30):
    """Exponential backoff with jitter so concurrent clients don't re-sync."""
    return min(cap, base * (2 ** attempt)) + random.uniform(0, 0.75)


def retry_sync(fn, *args, attempts=5, **kwargs):
    """Retry ANY Google API call, not just the batch write."""
    for attempt in range(attempts):
        try:
            return fn(*args, **kwargs)
        except Exception as exc:
            if attempt == attempts - 1:
                raise
            wait = backoff(attempt)
            print(f"  retrying {getattr(fn, '__name__', fn)} in {wait:.1f}s ({exc})")
            time.sleep(wait)


def warn_fallback(row_count, missing_count):
    """Flag the run clearly in GitHub Actions without failing a successful sync."""
    message = (
        "Registry index API was unavailable - refreshed facilities using IDs already in the sheet. "
        "Newly registered facilities could not be discovered until the MFR API is repaired."
    )
    print(f"::warning::{message}")

    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_path:
        return
    try:
        with open(summary_path, "a", encoding="utf-8") as fh:
            fh.write("## ⚠️ Registry index fallback used\n\n")
            fh.write(f"{message}\n\n")
            fh.write(f"- Rows refreshed: **{row_count}**\n")
            fh.write(f"- Deleted facilities skipped: **{missing_count}**\n\n")
    except OSError as exc:
        print(f"  (could not write job summary: {exc})")


# --- 3. AUTHENTICATION ---
def get_gspread_client():
    creds_json = os.environ.get("GOOGLE_CREDENTIALS_JSON")
    if not creds_json:
        raise SystemExit("❌ CREDENTIAL ERROR: 'GOOGLE_CREDENTIALS_JSON' env variable not found.")
    try:
        creds_dict = json.loads(creds_json)
    except json.JSONDecodeError as e:
        raise SystemExit(f"❌ CREDENTIAL ERROR: Invalid JSON in 'GOOGLE_CREDENTIALS_JSON': {str(e)}")
    scopes = ["https://www.googleapis.com/auth/spreadsheets"]
    creds = Credentials.from_service_account_info(creds_dict, scopes=scopes)
    return gspread.authorize(creds)


# --- 4. DYNAMIC PARSER ---
def dynamic_parser(api_payload):
    cleaned_record = {}
    for key, val in api_payload.items():
        if isinstance(val, dict):
            extracted_val = (val.get("name") or val.get("woredaName") or
                             val.get("description") or val.get("label") or val.get("code"))
            if not extracted_val:
                for k, v in val.items():
                    if "name" in k.lower() and isinstance(v, str) and v.strip():
                        extracted_val = v
                        break
            cleaned_record[key] = str(extracted_val).strip() if extracted_val else ""

        elif isinstance(val, list):
            clean_list = []
            for item in val:
                if isinstance(item, dict):
                    name = (item.get("name") or item.get("serviceName") or
                            item.get("facilityTypeName") or item.get("code"))
                    if not name and "facilityType" in item:
                        ft = item["facilityType"]
                        if isinstance(ft, dict):
                            name = ft.get("name") or ft.get("facilityTypeName")
                        else:
                            name = ft
                    if name:
                        clean_list.append(str(name).strip())
                else:
                    clean_list.append(str(item).strip())
            cleaned_record[key] = ", ".join(clean_list)

        else:
            if val is None or val == "" or str(val).lower() in ["n/a", "null", "<null>"]:
                cleaned_record[key] = ""
            else:
                cleaned_record[key] = str(val)

    # Backup check for facilityType
    if not cleaned_record.get("facilityType"):
        types_list = api_payload.get("facilitysFacilityTypes")
        if isinstance(types_list, list) and types_list:
            for t in types_list:
                if isinstance(t, dict) and isinstance(t.get("facilityType"), dict):
                    ft_obj = t["facilityType"]
                    parent = ft_obj.get("parentFacility")
                    if isinstance(parent, dict) and parent.get("name"):
                        cleaned_record["facilityType"] = str(parent.get("name")).strip()
                        break
                    elif ft_obj.get("name"):
                        cleaned_record["facilityType"] = str(ft_obj.get("name")).strip()
                        break
    return cleaned_record


# --- 5. ASYNC ETL LOGIC ---
# Fetchers return an explicit (result, failed_key) tuple so a failed request is
# never confused with a legitimately empty page / missing profile.

async def fetch_page_async(session, page_number, semaphore):
    payload = {"pageNumber": page_number, "showPerPage": PAGE_SIZE, "regionId": [REGION_ID]}
    timeout = aiohttp.ClientTimeout(total=HTTP_TIMEOUT)
    async with semaphore:
        for attempt in range(5):
            wait = backoff(attempt)
            try:
                async with session.post(LIST_API_URL, json=payload, timeout=timeout) as response:
                    if response.status == 200:
                        return orjson.loads(await response.read()), None
                    if response.status == 429:
                        wait = float(response.headers.get("Retry-After", wait))
            except Exception:
                pass  # fall through to backoff
            if attempt < 4:
                await asyncio.sleep(wait)
    return None, page_number


def _records_from(data):
    """The API wraps results in `model`; tolerate a bare list too."""
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        return data.get("model") or []
    return []


async def get_all_facility_ids_async(session):
    print("🚀 Scanning National Registry Index...")
    addis_ids = set(GUARANTEED_IDS)

    # Read page 1 first so we can use the API's own total instead of guessing 150 pages.
    first_data, first_fail = await fetch_page_async(session, 1, asyncio.Semaphore(1))
    if first_fail is not None:
        raise SystemExit("❌ FATAL: could not fetch even page 1 of the registry index.")

    total_pages = MAX_PAGES
    first_rows = _records_from(first_data)
    if first_rows and isinstance(first_rows[0], dict) and first_rows[0].get("pageCount"):
        try:
            total_pages = int(first_rows[0]["pageCount"])
            print(f"   API reports {total_pages} pages of results")
        except (TypeError, ValueError):
            pass

    meta = first_data if isinstance(first_data, dict) else {}
    for key in ("totalCount", "total", "count", "totalRecords", "totalItems"):
        if key in meta:
            try:
                needed = -(-int(meta[key]) // PAGE_SIZE)
                if needed > total_pages:
                    print(f"   API reports {meta[key]} records -> scanning {needed} pages")
                    total_pages = needed
            except (TypeError, ValueError):
                pass
            break

    page_semaphore = asyncio.Semaphore(MAX_CONCURRENT_PAGES)
    tasks = [fetch_page_async(session, p, page_semaphore) for p in range(2, total_pages + 1)]
    results = [(first_data, None)] + await asyncio.gather(*tasks)

    pages, failed_pages = [], []
    for data, failed_page in results:
        if failed_page is not None:
            failed_pages.append(failed_page)
        else:
            pages.append(_records_from(data))

    if failed_pages:
        print(f"   Retrying {len(failed_pages)} failed index pages at low concurrency...")
        rescue_sem = asyncio.Semaphore(RESCUE_CONCURRENCY)
        rescue = await asyncio.gather(
            *[fetch_page_async(session, p, rescue_sem) for p in failed_pages]
        )
        for data, failed_page in rescue:
            if failed_page is None:
                pages.append(_records_from(data))
            else:
                print(f"   ❌ still failing: index page {failed_page}")

        if any(fp is not None for _, fp in rescue):
            raise SystemExit("❌ FATAL: some index pages never loaded. Aborting to avoid a partial write.")

    for data in pages:
        for f in data:
            r_obj = f.get("region")
            r_name = r_obj.get("name", "") if isinstance(r_obj, dict) else str(r_obj or "")
            # Verify that regionId == 1 really is Addis Ababa on your API.
            if f.get("regionId") == REGION_ID or TARGET_REGION.lower() in r_name.lower():
                if f.get("id") is not None:
                    addis_ids.add(f["id"])

    print(f"📍 Scan complete. Found {len(addis_ids)} unique target facilities.")
    return list(addis_ids)


def get_ids_from_sheet(sheet):
    """Fallback index: reuse facility IDs already in the sheet when the registry index API is down."""
    header = retry_sync(sheet.row_values, 1)
    id_col = next((i for i, h in enumerate(header) if str(h).strip().lower() == "id"), None)
    if id_col is None:
        raise SystemExit("❌ FATAL: sheet has no 'id' column; cannot recover facility IDs.")
    values = retry_sync(sheet.col_values, id_col + 1)
    ids = []
    for raw in values[1:]:  # skip header
        raw = str(raw).strip()
        if raw.isdigit():
            ids.append(int(raw))
    if not ids:
        raise SystemExit("❌ FATAL: sheet 'id' column is empty; cannot recover facility IDs.")
    for guaranteed in GUARANTEED_IDS:
        if guaranteed not in ids:
            ids.append(guaranteed)
    print(f"   recovered {len(ids)} facility IDs from the existing sheet")
    return ids


async def fetch_single_facility_async(session, fac_id, semaphore):
    """Returns (profile, fac_id, error_kind) where error_kind is None/'missing'/'failed'."""
    url = f"{DETAIL_API_BASE_URL}{fac_id}"
    timeout = aiohttp.ClientTimeout(total=HTTP_TIMEOUT)
    async with semaphore:
        for attempt in range(5):
            wait = backoff(attempt)
            try:
                async with session.get(url, timeout=timeout) as resp:
                    if resp.status == 200:
                        data = orjson.loads(await resp.read())
                        return dynamic_parser(data["model"]), fac_id, None
                    if resp.status == 404:
                        # Registry deleted this facility between the index scan and now.
                        return None, fac_id, "missing"
                    if resp.status == 429:
                        wait = float(resp.headers.get("Retry-After", wait))
            except Exception:
                pass
            if attempt < 4:
                await asyncio.sleep(wait)
    return None, fac_id, "failed"


def batch_update_sheet(sheet, sheet_data):
    """Write one batch at a time; a failure only re-tries that batch."""
    total_rows = len(sheet_data)
    for i in range(0, total_rows, BATCH_WRITE_SIZE):
        batch = sheet_data[i:i + BATCH_WRITE_SIZE]
        start_row = i + 1
        print(f"  📝 Writing rows {start_row} to {start_row + len(batch) - 1}...")
        retry_sync(sheet.update, range_name=f"A{start_row}", values=batch)
    print("✅ Sheet update completed successfully!")


async def main():
    print("--- Starting ETL ---")

    # Get the sheet up front: it is both the write target and the fallback ID source.
    client = get_gspread_client()
    sheet = retry_sync(lambda: client.open_by_key(SHEET_ID).worksheet("MFR"))
    try:
        existing_header = retry_sync(sheet.row_values, 1)
    except Exception:
        existing_header = []

    timeout = aiohttp.ClientTimeout(total=HTTP_TIMEOUT)
    connector = aiohttp.TCPConnector(limit=MAX_CONCURRENT_DETAILS, ttl_dns_cache=300)
    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        used_fallback = False
        try:
            ids = await get_all_facility_ids_async(session)
        except SystemExit as exc:
            print(f"⚠️  Registry index unavailable ({exc}).")
            print("⚠️  Falling back to the facility IDs already in the sheet.")
            ids = get_ids_from_sheet(sheet)
            used_fallback = True

        if not ids:
            raise SystemExit("❌ FATAL: no facility IDs found. Nothing was written.")

        print(f"⚡ Downloading {len(ids)} detailed profiles...")
        detail_semaphore = asyncio.Semaphore(MAX_CONCURRENT_DETAILS)
        results = await asyncio.gather(
            *[fetch_single_facility_async(session, fid, detail_semaphore) for fid in ids]
        )
        profiles = [p for p, _, err in results if err is None]
        missing_ids = [fid for _, fid, err in results if err == "missing"]
        failed_ids = [fid for _, fid, err in results if err == "failed"]

        if missing_ids:
            print(f"   skipping {len(missing_ids)} deleted facilities (404): {missing_ids}")

        if failed_ids:
            print(f"   Rescue pass for {len(failed_ids)} profiles...")
            rescue_sem = asyncio.Semaphore(RESCUE_CONCURRENCY)
            rescue = await asyncio.gather(
                *[fetch_single_facility_async(session, fid, rescue_sem) for fid in failed_ids]
            )
            for profile, fid, err in rescue:
                if err is None:
                    profiles.append(profile)
                elif err == "missing":
                    print(f"   skipping deleted facility {fid} (404)")
                else:
                    print(f"   ❌ still failing: {fid}")

            if any(err == "failed" for _, _, err in rescue):
                raise SystemExit(
                    "❌ FATAL: some profiles could not be fetched. "
                    "Leaving the existing sheet untouched rather than writing partial data."
                )

    if not profiles:
        raise SystemExit("❌ FATAL: no profiles fetched. Leaving the existing sheet untouched.")

    print(f"📤 Preparing {len(profiles)} rows for Google Sheets...")

    # Keep the existing header order so downstream consumers never see columns move.
    # Any brand-new keys are appended in sorted order.
    key_set = {k for row in profiles for k in row}
    headers = [h for h in existing_header if h in key_set]
    headers += sorted(key_set - set(headers))

    if not headers:
        raise SystemExit("⚠️  No headers found in profiles. Exiting.")

    sheet_data = [headers]
    for p in profiles:
        row = []
        for h in headers:
            val = str(p.get(h, ""))
            if len(val) > 49000:
                val = val[:49000] + "... [TRUNCATED DUE TO GOOGLE SHEETS LIMIT]"
            row.append(val)
        sheet_data.append(row)

    # Order matters: resize BEFORE clear. If resize fails, old data stays intact.
    print("📐 Resizing spreadsheet to fit all new data...")
    retry_sync(sheet.resize, rows=len(sheet_data), cols=len(headers))

    print("🧹 Clearing old data...")
    retry_sync(sheet.clear)

    batch_update_sheet(sheet, sheet_data)
    print(f"✨ SUCCESS: wrote {len(profiles)} rows x {len(headers)} columns "
          f"({len(missing_ids)} deleted facilities skipped"
          + (", ID fallback used because registry index was down)." if used_fallback else ")."))

    if used_fallback:
        warn_fallback(len(profiles), len(missing_ids))


if __name__ == "__main__":
    asyncio.run(main())
