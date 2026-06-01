import os
import json
import asyncio
import aiohttp
import orjson
import gspread
from google.oauth2.service_account import Credentials

# --- 1. CONFIGURATION ---
SHEET_ID = "1Gl1p5-S1rTe5VgeU_TpqApFPtdRyFNrWM1bSAWoDnhU"
LIST_API_URL = "https://mfr.moh.gov.et/api/Facility/GetFacilities"
DETAIL_API_BASE_URL = "https://mfr.moh.gov.et/api/facility/?id="
TARGET_REGION = "Addis Ababa City Administration"
GUARANTEED_IDS = [1098114]

# ⚡ HYPER-PERFORMANCE TUNING
MAX_CONCURRENT_PAGES = 40   # How many index pages to scan at once
MAX_CONCURRENT_DETAILS = 60 # How many profile downloads to run at once
BATCH_WRITE_SIZE = 500      # Rows per batch for Google Sheets writes

# --- 2. AUTHENTICATION ---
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

# --- 3. DYNAMIC PARSER (UPGRADED) ---
def dynamic_parser(api_payload):
    cleaned_record = {}
    
    for key, val in api_payload.items():
        # Handle Nested Dictionaries (e.g., status, region, ownership, woreda)
        if isinstance(val, dict):
            # Try to grab the most logical 'name' or 'label'
            extracted_val = (val.get("name") or val.get("woredaName") or
                             val.get("description") or val.get("label") or
                             val.get("code"))
            
            # If standard keys fail, search the dictionary manually for anything that looks like a name
            if not extracted_val:
                for k, v in val.items():
                    if "name" in k.lower() and isinstance(v, str) and v.strip():
                        extracted_val = v
                        break
            
            cleaned_record[key] = str(extracted_val).strip() if extracted_val else ""
            
        # Handle Lists (e.g., facilitysFacilityTypes, facilityClinicalServices)
        elif isinstance(val, list):
            clean_list = []
            for item in val:
                if isinstance(item, dict):
                    # Look for the service/type name inside the list item
                    name = (item.get("name") or item.get("serviceName") or
                            item.get("facilityTypeName") or item.get("code"))
                    
                    # Special fallback for deep facility types
                    if not name and "facilityType" in item:
                        ft = item["facilityType"]
                        if isinstance(ft, dict):
                            name = ft.get("name") or ft.get("facilityTypeName")
                        else:
                            name = ft
                            
                    if name: clean_list.append(str(name).strip())
                else:
                    clean_list.append(str(item).strip())
            # Join multiple list items with a comma so they fit in one Google Sheet cell
            cleaned_record[key] = ", ".join(clean_list)
            
        # Handle standard text, numbers, and nulls
        else:
            if val is None or val == "" or str(val).lower() in ["n/a", "null", "<null>"]:
                cleaned_record[key] = ""
            else:
                cleaned_record[key] = str(val)

    # Backup logic for facilityType if the primary column is still blank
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

# --- 4. ASYNC ETL LOGIC ---
async def fetch_page_async(session, page_number, semaphore):
    payload = {"pageNumber": page_number, "showPerPage": 500}
    async with semaphore:
        for attempt in range(3):
            try:
                async with session.post(LIST_API_URL, json=payload, timeout=15) as response:
                    if response.status == 200:
                        data = orjson.loads(await response.read())
                        return data.get("model", [])
                    elif response.status == 429:
                        wait_time = 2 ** attempt
                        print(f"⏳ Rate limited on page {page_number}, waiting {wait_time}s...")
                        await asyncio.sleep(wait_time)
            except Exception as e:
                if attempt < 2:
                    await asyncio.sleep(2 ** attempt)
                else:
                    print(f"⚠️  Failed to fetch page {page_number}: {str(e)}")
    return []

async def get_all_facility_ids_async(session):
    print(f"🚀 Blasting National Registry Index Scan...")
    addis_ids = set(GUARANTEED_IDS)
    
    page_semaphore = asyncio.Semaphore(MAX_CONCURRENT_PAGES)
    tasks = [fetch_page_async(session, p, page_semaphore) for p in range(1, 151)]
    pages_data = await asyncio.gather(*tasks)
    
    for data in pages_data:
        if not data: continue
        for f in data:
            r_obj = f.get("region")
            r_name = r_obj.get("name", "") if isinstance(r_obj, dict) else str(r_obj or "")
            if f.get("regionId") == 1 or TARGET_REGION.lower() in r_name.lower():
                if "id" in f:
                    addis_ids.add(f["id"])

    print(f"📍 Scan complete. Found {len(addis_ids)} unique target facilities.")
    return list(addis_ids)

async def fetch_single_facility_async(session, fac_id, semaphore):
    url = f"{DETAIL_API_BASE_URL}{fac_id}"
    async with semaphore:
        for attempt in range(3):
            try:
                async with session.get(url, timeout=15) as resp:
                    if resp.status == 200:
                        data = orjson.loads(await resp.read())
                        return dynamic_parser(data["model"])
                    elif resp.status == 429:
                        wait_time = 2 ** attempt
                        await asyncio.sleep(wait_time)
            except Exception as e:
                if attempt < 2:
                    await asyncio.sleep(2 ** attempt)
    print(f"❌ Dropped profile ID: {fac_id} (Server timeout after retries)")
    return None

def batch_update_sheet(sheet, sheet_data):
    """Batch write data to Google Sheets with retry logic."""
    for attempt in range(3):
        try:
            total_rows = len(sheet_data)
            for i in range(0, total_rows, BATCH_WRITE_SIZE):
                batch = sheet_data[i:i + BATCH_WRITE_SIZE]
                start_row = i + 1
                range_name = f'A{start_row}'
                
                print(f"  📝 Writing rows {start_row} to {start_row + len(batch) - 1}...")
                sheet.update(range_name=range_name, values=batch)
            
            print("✅ Sheet update completed successfully!")
            return True
        except Exception as e:
            if attempt < 2:
                wait_time = 2 ** attempt
                print(f"⚠️  Sheet update failed, retrying in {wait_time}s: {str(e)}")
                import time
                time.sleep(wait_time)
            else:
                print(f"❌ Sheet update failed after {attempt + 1} attempts: {str(e)}")
                raise

async def main():
    print("--- Starting Hyper-Speed ETL ---")
    
    connector = aiohttp.TCPConnector(limit=MAX_CONCURRENT_DETAILS, ttl_dns_cache=300)
    async with aiohttp.ClientSession(connector=connector) as session:
        ids = await get_all_facility_ids_async(session)
        if not ids:
            print("⚠️  No facilities found. Exiting.")
            return

        print(f"⚡ Downloading {len(ids)} detailed profiles simultaneously...")
        detail_semaphore = asyncio.Semaphore(MAX_CONCURRENT_DETAILS)
        tasks = [fetch_single_facility_async(session, fid, detail_semaphore) for fid in ids]
        profiles = [p for p in await asyncio.gather(*tasks) if p]

    if profiles:
        print(f"📤 Writing {len(profiles)} rows to Google Sheets...")
        
        # ALPHABETIZE HEADERS so columns stay organized and predictable
        headers = sorted(list({k for row in profiles for k in row.keys()}))
        
        if not headers:
            print("⚠️  No headers found in profiles. Exiting.")
            return
        
        sheet_data = [headers]
        for p in profiles:
            row = []
            for h in headers:
                val = str(p.get(h, ""))
                if len(val) > 49000:
                    val = val[:49000] + "... [TRUNCATED DUE TO GOOGLE SHEETS LIMIT]"
                row.append(val)
            sheet_data.append(row)

        try:
            client = get_gspread_client()
            sheet = client.open_by_key(SHEET_ID).sheet1
            
            print("🧹 Clearing old data...")
            sheet.clear()
            
            print("📐 Resizing spreadsheet to fit all new data...")
            sheet.resize(rows=len(sheet_data), cols=len(headers))
            
            batch_update_sheet(sheet, sheet_data)
            print(f"✨ SUCCESS: Pipeline completed at maximum safe velocity.")
        except Exception as e:
            print(f"❌ FATAL ERROR: Failed to update Google Sheet: {str(e)}")
            raise
    else:
        print("⚠️  No profiles downloaded. Check API connectivity and filters.")

if __name__ == "__main__":
    asyncio.run(main())
