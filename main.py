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
CONCURRENCY_LIMIT = 30 
TARGET_REGION = "Addis Ababa City Administration"
GUARANTEED_IDS = [1098114]

# --- 2. AUTHENTICATION ---
def get_gspread_client():
    creds_json = os.environ.get("GOOGLE_CREDENTIALS_JSON")
    if not creds_json:
        raise SystemExit("❌ CREDENTIAL ERROR: 'GOOGLE_CREDENTIALS_JSON' env variable not found.")
    
    creds_dict = json.loads(creds_json)
    scopes = ["https://www.googleapis.com/auth/spreadsheets"]
    creds = Credentials.from_service_account_info(creds_dict, scopes=scopes)
    return gspread.authorize(creds)

# --- 3. DYNAMIC PARSER ---
def dynamic_parser(api_payload):
    cleaned_record = {}

    for key, val in api_payload.items():
        if isinstance(val, dict):
            extracted_val = (val.get("name") or val.get("woredaName") or
                             val.get("description") or val.get("label"))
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
                    if name: clean_list.append(str(name).strip())
                else:
                    clean_list.append(str(item).strip())
            # Google Sheets cannot hold lists. Join them with a comma.
            cleaned_record[key] = ", ".join(clean_list)

        else:
            if val in [None, "", "N/A", "null"]:
                cleaned_record[key] = ""
            else:
                cleaned_record[key] = str(val)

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
async def fetch_page_async(session, page_number):
    payload = {"pageNumber": page_number, "showPerPage": 500}
    for attempt in range(3):
        try:
            async with session.post(LIST_API_URL, json=payload, timeout=20) as response:
                if response.status == 200:
                    data = orjson.loads(await response.read())
                    return (True, data.get("model", []))
                else:
                    await asyncio.sleep(2)
        except Exception:
            await asyncio.sleep(2)

    print(f"⚠️ Warning: Page {page_number} failed after 3 attempts.")
    return (False, [])

async def get_all_facility_ids_async(session):
    print(f"🚀 Scanning National Registry for: {TARGET_REGION}...")
    addis_ids = set(GUARANTEED_IDS)

    for chunk in range(1, 301, 10):
        tasks = [fetch_page_async(session, p) for p in range(chunk, chunk + 10)]
        pages = await asyncio.gather(*tasks)

        items_fetched_in_chunk = 0
        successful_pages = 0

        for success, data in pages:
            if success:
                successful_pages += 1
                items_fetched_in_chunk += len(data)

                for f in data:
                    r_obj = f.get("region")
                    r_name = r_obj.get("name", "") if isinstance(r_obj, dict) else str(r_obj or "")

                    if f.get("regionId") == 1 or TARGET_REGION.lower() in r_name.lower():
                        if "id" in f:
                            addis_ids.add(f["id"])

        print(f"🔄 Scanned chunk {chunk}-{chunk+9}. Unique target facilities found: {len(addis_ids)}")

        if successful_pages > 0 and items_fetched_in_chunk == 0:
            print(f"🛑 Reached the absolute end of the database.")
            break

    print(f"📍 Final Count: {len(addis_ids)} facilities queued for download.")
    return list(addis_ids)

async def fetch_single_facility_async(session, fac_id, semaphore):
    url = f"{DETAIL_API_BASE_URL}{fac_id}"
    async with semaphore:
        for attempt in range(4):
            try:
                async with session.get(url, timeout=20) as resp:
                    if resp.status == 200:
                        data = orjson.loads(await resp.read())
                        return dynamic_parser(data["model"])
                    else:
                        await asyncio.sleep(1)
            except:
                await asyncio.sleep(1)

    print(f"❌ Failed to download details for ID: {fac_id}")
    return None

async def main():
    print("--- Starting Full Variable ETL ---")
    
    # 1. Fetch Data
    connector = aiohttp.TCPConnector(limit=CONCURRENCY_LIMIT)
    async with aiohttp.ClientSession(connector=connector) as session:
        ids = await get_all_facility_ids_async(session)
        if not ids: return

        print(f"⚡ Downloading detailed profiles...")
        semaphore = asyncio.Semaphore(CONCURRENCY_LIMIT)
        tasks = [fetch_single_facility_async(session, fid, semaphore) for fid in ids]
        profiles = [p for p in await asyncio.gather(*tasks) if p]

    # 2. Upload to Google Sheets
    if profiles:
        print(f"📤 Preparing {len(profiles)} rows for Google Sheets...")
        
        # Get all unique keys for headers
        headers = list({k for row in profiles for k in row.keys()})
        
        # Format data as a 2D array (list of lists)
        sheet_data = [headers]
        for p in profiles:
            sheet_data.append([p.get(h, "") for h in headers])

        client = get_gspread_client()
        sheet = client.open_by_key(SHEET_ID).sheet1  # Gets the first tab

        print("🧹 Clearing old data and uploading new data...")
        sheet.clear()
        # Using A1 notation to update starting at top left
        sheet.update(range_name='A1', values=sheet_data)
        
        print(f"✨ SUCCESS: {len(profiles)} facilities loaded into Google Sheets.")

if __name__ == "__main__":
    asyncio.run(main())
