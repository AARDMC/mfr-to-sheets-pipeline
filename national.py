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
SHEET_ID = "1ck0bnINN6jdXE4I58YDpBMOf4P3IGj-WS1guIiTkMqQ"
SHEET_NAME = "MFR"
# The old list endpoint (mfr.moh.gov.et/api/Facility/GetFacilities) is broken
# server-side. The public register exposes a working, unauthenticated proxy.
LIST_API_URL = "https://mfrpublic.moh.gov.et/api/mfr/facility/GetFacilities"
DETAIL_API_BASE_URL = "https://mfr.moh.gov.et/api/facility/?id="
# National list: leave REGION_IDS empty to fetch every region. To restrict to some
# regions again, put their numeric ids here, e.g. [1] for Addis Ababa only.
REGION_IDS = []
GUARANTEED_IDS = [1098114]


# Fixed column order for the Google Sheet. This is the contract downstream users
# (Excel, Power BI, lookups) rely on, so it is pinned here instead of being derived
# from whatever order the registry happens to return. Columns the API stops
# returning are skipped; brand-new columns are appended at the end, never inserted.
COLUMN_ORDER = [
    "id", "facilityId", "ethiopianNationalFacilityId", "hmisCode", "dhis2Id", "rowGuid",
    "oldId", "name", "otherName", "oldName", "facilityType", "facilityTypeId",
    "facilitysFacilityTypes", "isPrimaryHealthCareUnit", "operationalStatus",
    "operationalStatusId", "status", "statusId", "isActive", "ownership", "ownershipId",
    "facilityOwnersName", "yearOpened", "yearLicenseLastRenewed", "closedDate",
    "suspensionStartDate", "suspensionEndDate", "constructionStatus",
    "constructionStatusId", "region", "regionId", "zone", "zoneId", "woreda", "woredaId",
    "kebele", "city", "specificAreaName", "streetNumber", "houseNumber", "settlement",
    "settlementId", "latitude", "longitude", "altitude", "catchmentPopulation", "reportsTo",
    "reportsToId", "referralLinkage", "referralLinkageId", "phoneNumber", "email", "fax",
    "website", "postalAddress", "pocName", "pocPhoneNumber", "pocEmail", "pocQualification",
    "pocRegistrationNumber", "facilityClinicalServices",
    "facilityDiagnosticAndImagingServices", "otherDiagnosticAndImagingServices",
    "facilitySupportServices", "facilityTwentyFourHourServiceOffers",
    "facilityHumanResources", "numberOfMedicalDoctor", "numberOfSpecialistPhysician",
    "numberOfSubSpecialists", "numberOfHealthOfficer", "numberOfNurse", "numberOfMidwife",
    "numberOfAnesthesiaProfessional", "numberOfEmergencySurgicalOfficer",
    "numberOfEmergencyMedicalTechnician", "numberOfPharmacist",
    "numberOfMedicalLaboratoryTechnician", "numberOfRadiographer",
    "numberOfPhysiotherapist", "numberOfDentalProfessional",
    "numberOfEnvironmentalHealthProfessional", "numberOfHealthInformationTechnician",
    "numberOfHealthExtensionWorker", "numberOfBiomedicalEngineers",
    "isReceptionRoomAvailable", "numberOfReceptionRooms", "isRecordRoomAvailable",
    "numberOfRecordRooms", "isAdminRoomAvailable", "numberOfAdministrationRooms",
    "numberOfOpdRooms", "isEmergencyRoomAvailable", "numberOfEmergencyRooms",
    "numberOfEmergencyBeds", "isImpatientRoomAvailable", "numberOfIpdRooms",
    "numberOfInPatientBeds", "isMchRoomAvailable", "numberOfMchRooms",
    "isDeliveryRoomAvailable", "isMaternityRoomAvailable", "numberOfMaternityBeds",
    "isIcuRoomAvailable", "numberOfIcuRooms", "numberOfOrRooms",
    "isLaboratoryRoomAvailable", "numberOfLaboratoryRooms", "isImagingRoomAvailable",
    "numberOfImagingRooms", "facilitySourceOfWater", "facilitySourceOfPowers",
    "facilityWasteManagements", "toiletFlushToPipedSewerSystem", "toiletFlushToSepticTank",
    "toiletFlushToPitLaterine", "toiletVentilatedImprovedPit",
    "toiletPitLatrineCleanableSlable", "toiletCompositingToilet", "toiletSoakPit",
    "facilityIctInfrastructures", "numberOfDesktops", "numberOfLaptops", "numberOfTablets",
    "numberOfServers", "numberOfRoomsWithLan", "facilityCommunications",
    "twoGInternetAccess", "threeGInternetAccess", "fourGInternetAccess",
    "transportAmbulances", "numberOfAmbulances", "transportCars", "numberOfCars",
    "transportMotorcycles", "numberOfMotorcycles", "numberOfOtherModernAvailableTransport",
    "createdBy", "createdDate", "modifiedBy", "modifiedDate", "isImported", "remark",
    "attachmentName", "attachment"
]

# ⚡ PERFORMANCE / RELIABILITY TUNING
MAX_CONCURRENT_PAGES = 40
MAX_CONCURRENT_DETAILS = 45
RESCUE_CONCURRENCY = 8       # slow second pass for requests that failed under load
BATCH_WRITE_SIZE = 500
PAGE_SIZE = 100            # public proxy rejects showPerPage > 100
MAX_PAGES = 1000            # hard cap (1000 x 100 = 100,000 facilities) if the API gives no count
HTTP_TIMEOUT = 30            # total seconds per request (15 was too tight at 45 concurrent)
INDEX_ATTEMPTS = 5          # per-page retries before the whole page is called failed
DETAIL_ATTEMPTS = 5
# A scan that finds less than this share of the API's own totalCount is treated as
# incomplete, and the run falls back to the IDs already in the sheet.
MIN_INDEX_COVERAGE = 0.95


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


def envelope_error(data):
    """The MFR API answers HTTP 200 even when it is down.

    A healthy response looks like {"result": 0, "model": ...}; an outage or a
    missing record looks like {"result": 1, "message": "...", "model": null}.
    Treating that as "no rows" is what used to silently drop facilities, so every
    reader goes through this check first.
    """
    if not isinstance(data, dict):
        return None
    result = data.get("result")
    if result in (None, 0, "0", False):
        return None
    return str(data.get("message") or f"API result={result}")


def retry_after_seconds(response, fallback):
    """Honour Retry-After when it is a number of seconds, ignore HTTP-date values."""
    raw = response.headers.get("Retry-After")
    if not raw:
        return fallback
    try:
        return max(1.0, float(raw))
    except ValueError:
        return fallback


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
    if not isinstance(api_payload, dict):
        raise ValueError("facility profile is not a JSON object")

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
    payload = {"pageNumber": page_number, "showPerPage": PAGE_SIZE}
    if REGION_IDS:
        payload["regionId"] = REGION_IDS
    timeout = aiohttp.ClientTimeout(total=HTTP_TIMEOUT)
    last_error = "unknown error"
    async with semaphore:
        for attempt in range(INDEX_ATTEMPTS):
            wait = backoff(attempt)
            try:
                async with session.post(LIST_API_URL, json=payload, timeout=timeout) as response:
                    if response.status == 200:
                        data = orjson.loads(await response.read())
                        error = envelope_error(data)
                        if error is None:
                            return data, None
                        last_error = error
                    elif response.status == 429:
                        last_error = "HTTP 429 (rate limited)"
                        wait = retry_after_seconds(response, wait)
                    else:
                        last_error = f"HTTP {response.status}"
            except Exception as exc:
                last_error = str(exc) or exc.__class__.__name__
            if attempt < INDEX_ATTEMPTS - 1:
                await asyncio.sleep(wait)
    print(f"   ❌ index page {page_number} failed after {INDEX_ATTEMPTS} attempts ({last_error})")
    return None, page_number


def _records_from(data):
    """The API wraps results in `model`; tolerate a bare list too."""
    if isinstance(data, list):
        records = data
    elif isinstance(data, dict):
        records = data.get("model") or []
    else:
        records = []
    return [record for record in records if isinstance(record, dict)]


async def get_all_facility_ids_async(session):
    print("🚀 Scanning National Registry Index...")
    all_ids = set(GUARANTEED_IDS)

    # Read page 1 first so we can use the API's own totals instead of guessing pages.
    first_data, first_fail = await fetch_page_async(session, 1, asyncio.Semaphore(1))
    if first_fail is not None:
        raise SystemExit("registry index page 1 is unavailable")
    first_rows = _records_from(first_data)
    if not first_rows:
        raise SystemExit("registry index returned an empty first page")

    meta = first_data if isinstance(first_data, dict) else {}
    total_count = None
    for key in ("totalCount", "total", "count", "totalRecords", "totalItems"):
        if key in meta:
            try:
                total_count = int(meta[key])
            except (TypeError, ValueError):
                pass
            break

    total_pages = MAX_PAGES
    if total_count:
        total_pages = min(MAX_PAGES, -(-total_count // PAGE_SIZE))
        print(f"   API reports {total_count} facilities -> scanning {total_pages} pages")
    else:
        reported_pages = first_rows[0].get("pageCount") or meta.get("pageCount")
        if reported_pages:
            try:
                total_pages = min(MAX_PAGES, int(reported_pages))
                print(f"   API reports {total_pages} pages of results")
            except (TypeError, ValueError):
                pass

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
        still_failed = []
        for data, failed_page in rescue:
            if failed_page is None:
                pages.append(_records_from(data))
            else:
                still_failed.append(failed_page)
                print(f"   ❌ still failing: index page {failed_page}")

        if still_failed:
            raise SystemExit(f"{len(still_failed)} index pages never loaded")

    region_counts = {}
    for data in pages:
        for f in data:
            if f.get("id") is None:
                continue
            r_obj = f.get("region")
            r_name = r_obj.get("name", "") if isinstance(r_obj, dict) else str(r_obj or "")
            r_label = r_name or str(f.get("regionId", "unknown"))
            if REGION_IDS and f.get("regionId") not in REGION_IDS:
                continue
            all_ids.add(f["id"])
            region_counts[r_label] = region_counts.get(r_label, 0) + 1

    print(f"📍 Scan complete. Found {len(all_ids)} unique facilities across {len(region_counts)} regions.")
    for name, count in sorted(region_counts.items(), key=lambda kv: -kv[1]):
        print(f"   {name}: {count}")

    if not region_counts:
        raise SystemExit("registry index returned no usable facility records")

    # Guard against silently truncated scans: if the API told us how many
    # facilities exist and we collected far fewer, do not overwrite the sheet.
    if total_count and not REGION_IDS:
        coverage = len(all_ids) / total_count
        print(f"   index coverage: {len(all_ids)}/{total_count} ({coverage:.1%})")
        if coverage < MIN_INDEX_COVERAGE:
            raise SystemExit(
                f"registry index only returned {len(all_ids)} of {total_count} facilities"
            )

    if not REGION_IDS and len(region_counts) <= 1:
        print("::warning::Only one region came back from the index. The API may be ignoring "
              "the missing regionId filter; check the region breakdown above.")
    return sorted(all_ids)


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
    last_error = "unknown error"
    async with semaphore:
        for attempt in range(DETAIL_ATTEMPTS):
            wait = backoff(attempt)
            try:
                async with session.get(url, timeout=timeout) as resp:
                    if resp.status == 404:
                        # Registry deleted this facility between the index scan and now.
                        return None, fac_id, "missing"
                    if resp.status == 200:
                        data = orjson.loads(await resp.read())
                        error = envelope_error(data)
                        model = data.get("model") if isinstance(data, dict) else None
                        if error is None and isinstance(model, dict):
                            try:
                                return dynamic_parser(model), fac_id, None
                            except Exception as exc:
                                last_error = f"parse error: {exc}"
                                return None, fac_id, "failed"
                        last_error = error or "response did not include a facility profile"
                        # Explicit "not found" answers are deletions, not outages.
                        message = data.get("message") if isinstance(data, dict) else ""
                        if "not found" in str(message).lower():
                            return None, fac_id, "missing"
                    elif resp.status == 429:
                        last_error = "HTTP 429 (rate limited)"
                        wait = retry_after_seconds(resp, wait)
                    else:
                        last_error = f"HTTP {resp.status}"
            except Exception as exc:
                last_error = str(exc) or exc.__class__.__name__
            if attempt < DETAIL_ATTEMPTS - 1:
                await asyncio.sleep(wait)
    print(f"   ❌ profile {fac_id} failed after {DETAIL_ATTEMPTS} attempts ({last_error})")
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
    sheet = retry_sync(lambda: client.open_by_key(SHEET_ID).worksheet(SHEET_NAME))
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
            still_failed = []
            for profile, fid, err in rescue:
                if err is None:
                    profiles.append(profile)
                elif err == "missing":
                    print(f"   skipping deleted facility {fid} (404)")
                else:
                    still_failed.append(fid)
                    print(f"   ❌ still failing: {fid}")

            if still_failed:
                raise SystemExit(
                    f"❌ FATAL: {len(still_failed)} profiles could not be fetched. "
                    "Leaving the existing sheet untouched rather than writing partial data."
                )

    if not profiles:
        raise SystemExit("❌ FATAL: no profiles fetched. Leaving the existing sheet untouched.")

    print(f"📤 Preparing {len(profiles)} rows for Google Sheets...")

    # Use the pinned COLUMN_ORDER so columns never move between runs.
    # Keys the API stops sending are skipped; brand-new keys go to the end.
    key_set = {k for row in profiles for k in row}
    headers = [h for h in COLUMN_ORDER if h in key_set]
    headers += sorted(key_set - set(headers))
    absent = [h for h in COLUMN_ORDER if h not in key_set]
    if absent:
        print(f"   note: {len(absent)} expected columns missing from this response: {absent}")
    if len(headers) < len(COLUMN_ORDER):
        print(f"::warning::Sheet has {len(headers)} of the {len(COLUMN_ORDER)} pinned columns.")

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
