# import requests
# import time
# import random
# import uuid
# import json
# import os
# import threading
# from concurrent.futures import ThreadPoolExecutor, as_completed
# from datetime import datetime
# from zoneinfo import ZoneInfo

# #########################################
# # CONFIG
# #########################################

# # MOVIE_LIST_URL = "https://khaltimovies.text2024mail.workers.dev/"
# MOVIE_LIST_URL = "https://khalti.com/api/v5/movie-info/home/"
# MOVIE_INFO_URL = "https://khalti.com/api/v5/movie-info/{movie_id}"
# SHOWINFO_URL = "https://khalti.com/api/v2/service/use/movie/showinfo-v2/"
# # TOKEN_URL = "https://boxoffice24.pages.dev/Nepal/khaltitoken.txt"
# TOKEN_URL = "https://calm-meadow-803d.yroshan584.workers.dev/"

# IST = ZoneInfo("Asia/Kolkata")
# DATE = datetime.now(IST).strftime("%Y-%m-%d")   # ✅ Auto today
# CUT_OFF_MINUTES = 200                           # ✅ Cutoff (mins from now)

# OUT_DIR = "Nepal Boxoffice"

# MAX_WORKERS = 10
# MAX_RETRIES = 5
# TIMEOUT = 15
# GLOBAL_COOLDOWN_SEC = 6

# #########################################
# # ATOMIC JSON WRITE
# #########################################


# def atomic_dump(path, data):
#     tmp = path + ".tmp"
#     with open(tmp, "w", encoding="utf-8") as f:
#         json.dump(data, f, ensure_ascii=False, indent=2)
#     os.replace(tmp, path)

# #########################################
# # LOGGER
# #########################################


# def log(msg):
#     ts = datetime.now(IST).strftime("%H:%M:%S")
#     print(f"[{ts}] {msg}", flush=True)

# #########################################
# # TOKEN (FETCH ONLY ONCE)
# #########################################


# AUTH_TOKEN = None


# def init_token_once():
#     global AUTH_TOKEN
#     log("🔑 Fetching token once...")
#     r = requests.get(TOKEN_URL, timeout=TIMEOUT)
#     r.raise_for_status()
#     AUTH_TOKEN = r.text.strip()
#     log("✅ Token locked for this run")

# #########################################
# # GLOBAL 429 COOLDOWN
# #########################################


# cooldown_lock = threading.Lock()
# cooldown_until = 0
# cooldown_active = False


# def trigger_global_cooldown():
#     global cooldown_until, cooldown_active
#     with cooldown_lock:
#         cooldown_until = time.time() + GLOBAL_COOLDOWN_SEC
#         if not cooldown_active:
#             log(f"🧊 GLOBAL COOLDOWN for {GLOBAL_COOLDOWN_SEC}s")
#             cooldown_active = True


# def wait_if_global_cooldown():
#     global cooldown_active
#     while True:
#         with cooldown_lock:
#             remaining = cooldown_until - time.time()
#         if remaining <= 0:
#             if cooldown_active:
#                 log("✅ Cooldown ended → resume")
#                 cooldown_active = False
#             return
#         time.sleep(min(1.0, remaining))

# #########################################
# # RANDOM HELPERS
# #########################################


# def random_ip():
#     return ".".join(str(random.randint(0, 255)) for _ in range(4))


# def random_user_agent():
#     chrome = random.randint(120, 135)
#     android = random.randint(6, 11)
#     model = random.choice(
#         ["Pixel 4", "Nexus 5", "Moto G5", "Galaxy S7", "Redmi Note 8"])
#     return (
#         f"Mozilla/5.0 (Linux; Android {android}; {model}) "
#         f"AppleWebKit/537.36 (KHTML, like Gecko) "
#         f"Chrome/{chrome}.0.0.0 Mobile Safari/537.36"
#     )


# def random_device_id():
#     return "kwa-" + uuid.uuid4().hex[:16]

# #########################################
# # SAFE REQUEST
# #########################################


# def safe_request(method, url, **kwargs):
#     retries = MAX_RETRIES

#     while True:
#         wait_if_global_cooldown()

#         try:
#             r = requests.request(method, url, timeout=TIMEOUT, **kwargs)

#             if r.status_code == 429:
#                 trigger_global_cooldown()
#                 if retries <= 0:
#                     raise Exception("HTTP 429")
#                 retries -= 1
#                 continue

#             if not r.ok:
#                 if retries <= 0:
#                     r.raise_for_status()
#                 time.sleep(1.5)
#                 retries -= 1
#                 continue

#             return r

#         except (requests.ConnectionError, requests.Timeout):
#             if retries <= 0:
#                 raise
#             time.sleep(1.5)
#             retries -= 1

# #########################################
# # TIME PARSING + CUTOFF FILTER
# #########################################


# def parse_show_datetime(dt_str: str):
#     """
#     Khalti gives: '2025-12-09 12:00:00'
#     """
#     try:
#         return datetime.strptime(dt_str, "%Y-%m-%d %H:%M:%S").replace(tzinfo=IST)
#     except:
#         return None


# def is_within_cutoff_from_now(dt_str):
#     st = parse_show_datetime(dt_str)
#     if not st:
#         return False

#     mins_left = int((st - datetime.now(IST)).total_seconds() / 60)
#     return 0 <= mins_left <= CUT_OFF_MINUTES

# #########################################
# # FETCH SINGLE SHOW SUMMARY
# #########################################


# def fetch_show_summary(movie_id, movie_name, show_id):
#     try:
#         headers = {
#             "accept": "application/json, text/plain, */*",
#             "authorization": AUTH_TOKEN,
#             "content-type": "application/json",
#             "deviceid": random_device_id(),
#             "origin": "https://web.khalti.com",
#             "referer": "https://web.khalti.com",
#             "user-agent": random_user_agent(),
#             "x-forwarded-for": random_ip(),
#         }

#         payload = {"show_id": show_id, "new_layout": False}
#         r = safe_request("POST", SHOWINFO_URL, headers=headers, json=payload)
#         data = r.json()

#         seat_data = data.get("new_seats") or []
#         showinfo = data.get("showinfo") or {}
#         tickets = showinfo.get("tickets") or []

#         total = {"seats": 0, "sold": 0,
#                  "reserved": 0, "available": 0, "gross": 0}
#         ticket_types = {}

#         for row in seat_data:
#             for s in row.get("seats", []):
#                 if not s.get("is_active") or s.get("seat_status") == "Gap":
#                     continue

#                 t = s.get("ticket_type")
#                 if t not in ticket_types:
#                     ticket_types[t] = {
#                         "price": 0,
#                         "seats": 0,
#                         "sold": 0,
#                         "reserved": 0,
#                         "available": 0
#                     }

#                 tt = ticket_types[t]
#                 tt["seats"] += 1
#                 if s.get("seat_status") == "Sold":
#                     tt["sold"] += 1
#                 elif s.get("seat_status") == "Reserved":
#                     tt["reserved"] += 1
#                 else:
#                     tt["available"] += 1

#         for t in tickets:
#             level = t.get("price_level")
#             price = round((t.get("price") or 0) / 100)
#             if level in ticket_types:
#                 ticket_types[level]["price"] = price

#         for tt in ticket_types.values():
#             gross = tt["price"] * (tt["sold"] + tt["reserved"])
#             total["seats"] += tt["seats"]
#             total["sold"] += tt["sold"]
#             total["reserved"] += tt["reserved"]
#             total["available"] += tt["available"]
#             total["gross"] += gross

#         occ = round(
#             100 * (total["sold"] + total["reserved"]) / total["seats"], 2
#         ) if total["seats"] else 0

#         show = showinfo.get("show", {})
#         dt = show.get("datetime") or ""
#         date_part = dt.split(" ")[0]
#         time_part = dt.split(" ")[1][:5] if " " in dt else ""

#         theatre_full = f"{show.get('theatre_name')} - {show.get('auditorium_name')}"
#         venue = show_id.split(":")[1] if ":" in show_id else show_id

#         return {
#             "movie_id": movie_id,
#             "movie_name": movie_name,
#             "show_id": show_id,
#             "venue": venue,
#             "theatre": theatre_full,
#             "date": date_part,
#             "time": time_part,
#             "seats": total["seats"],
#             "sold": total["sold"],
#             "reserved": total["reserved"],
#             "available": total["available"],
#             "gross": total["gross"],
#             "occupancy_percent": occ
#         }

#     except Exception as e:
#         return {
#             "movie_id": movie_id,
#             "movie_name": movie_name,
#             "show_id": show_id,
#             "venue": None,
#             "theatre": None,
#             "date": DATE,
#             "time": None,
#             "seats": 0,
#             "sold": 0,
#             "reserved": 0,
#             "available": 0,
#             "gross": 0,
#             "occupancy_percent": 0,
#             "error": str(e),
#             "skipped": True
#         }

# #########################################
# # FETCH MOVIE LIST
# #########################################


# def fetch_movie_list():
#     log("📥 Fetching movie list...")
#     r = safe_request("GET", MOVIE_LIST_URL)
#     data = r.json()
#     movies = data.get("movies", [])
#     log(f"🎬 Movies found: {len(movies)}")
#     return [{"id": m.get("idx"), "name": m.get("name")} for m in movies]

# #########################################
# # PROCESS ONE MOVIE (WITH CUTOFF FILTER)
# #########################################


# def process_single_movie(movie_id, movie_name):
#     log(f"\n🎥 Processing: {movie_name}")

#     r = safe_request("GET", MOVIE_INFO_URL.format(movie_id=movie_id))
#     movie_json = r.json()

#     theatres = movie_json.get("theatres", [])
#     show_ids = []

#     for t in theatres:
#         for s in t.get("shows", []):
#             dt = s.get("datetime")
#             if not dt:
#                 continue

#             # ✅ ONLY SHOWS WITHIN CUTOFF WINDOW
#             if is_within_cutoff_from_now(dt):
#                 show_ids.append(s.get("show_id"))

#     total_shows = len(show_ids)
#     log(f"🎯 {movie_name} → {total_shows} shows within {CUT_OFF_MINUTES} mins")

#     if total_shows == 0:
#         return []

#     results = []
#     completed = 0
#     lock = threading.Lock()

#     def wrapped(sid):
#         nonlocal completed
#         res = fetch_show_summary(movie_id, movie_name, sid)
#         with lock:
#             completed += 1
#             log(f"📊 {movie_name} → {completed}/{total_shows}")
#         return res

#     with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
#         jobs = [pool.submit(wrapped, sid) for sid in show_ids]
#         for j in as_completed(jobs):
#             results.append(j.result())

#     return results

# #########################################
# # SUMMARY BUILDER (MOVIE + VENUE WISE, NO SHOW LIST)
# #########################################


# def build_summary_by_movie(all_rows):
#     movies = {}

#     for s in all_rows:
#         mid = s["movie_id"]
#         mname = s["movie_name"]
#         venue = s.get("venue") or "Unknown"

#         if mid not in movies:
#             movies[mid] = {
#                 "movie_id": mid,
#                 "movie_name": mname,
#                 "total_shows": 0,
#                 "seats": 0,
#                 "sold": 0,
#                 "reserved": 0,
#                 "available": 0,
#                 "housefull": 0,
#                 "fastfilling": 0,
#                 "venues": {}
#             }

#         movie_block = movies[mid]

#         # movie level aggregate
#         movie_block["total_shows"] += 1
#         movie_block["seats"] += s["seats"]
#         movie_block["sold"] += s["sold"]
#         movie_block["reserved"] += s["reserved"]
#         movie_block["available"] += s["available"]

#         occ = s["occupancy_percent"]
#         if occ >= 98:
#             movie_block["housefull"] += 1
#         elif 50 <= occ < 98:
#             movie_block["fastfilling"] += 1

#         # venue level aggregate
#         if venue not in movie_block["venues"]:
#             movie_block["venues"][venue] = {
#                 "venue": venue,
#                 "total_shows": 0,
#                 "seats": 0,
#                 "sold": 0,
#                 "reserved": 0,
#                 "available": 0,
#                 "housefull": 0,
#                 "fastfilling": 0
#             }

#         v = movie_block["venues"][venue]
#         v["total_shows"] += 1
#         v["seats"] += s["seats"]
#         v["sold"] += s["sold"]
#         v["reserved"] += s["reserved"]
#         v["available"] += s["available"]

#         if occ >= 98:
#             v["housefull"] += 1
#         elif 50 <= occ < 98:
#             v["fastfilling"] += 1

#     # convert venues dict → sorted list for final JSON
#     final_movies = []
#     for mid, mv in movies.items():
#         venues_list = list(mv["venues"].values())
#         venues_list.sort(key=lambda x: x["venue"])
#         mv["venues"] = venues_list
#         final_movies.append(mv)

#     return final_movies

# #########################################
# # MAIN
# #########################################


# def main():
#     print("\n🚀 Nepal Khalti Boxoffice Tracker Started...\n")

#     os.makedirs(OUT_DIR, exist_ok=True)

#     target_date = DATE
#     summary_file = f"{OUT_DIR}/{target_date}_Summary.json"
#     detail_file = f"{OUT_DIR}/{target_date}_Detailed.json"

#     # Load old DB
#     existing_rows = []
#     if os.path.exists(detail_file):
#         try:
#             existing_rows = json.load(
#                 open(detail_file, "r", encoding="utf-8")
#             ).get("shows", [])
#             log(f"📁 Loaded old DB: {len(existing_rows)} shows")
#         except:
#             log("⚠ Old DB corrupted, starting fresh")

#     init_token_once()

#     movie_list = fetch_movie_list()

#     new_rows = []
#     for m in movie_list:
#         rows = process_single_movie(m["id"], m["name"])
#         new_rows.extend(rows)

#     log(f"\n🆕 Newly fetched this run (within cutoff): {len(new_rows)}")

#     # ✅ MERGE (NEVER DELETE OLD) BY show_id
#     data_map = {s["show_id"]: s for s in existing_rows}
#     for s in new_rows:
#         data_map[s["show_id"]] = s

#     all_rows = list(data_map.values())
#     log(f"📦 Lifetime stored shows: {len(all_rows)}")

#     # ✅ Movie + Venue wise summary (NO show list inside summary)
#     movies_summary = build_summary_by_movie(all_rows)

#     timestamp = datetime.now(IST).strftime("%I:%M %p, %d %B %Y")

#     # Detailed: full shows list (bada file)
#     atomic_dump(detail_file, {
#         "date": target_date,
#         "lastUpdated": timestamp,
#         "shows": all_rows
#     })

#     # Summary: compact movie + venue level only
#     atomic_dump(summary_file, movies_summary)

#     print("\n================================================")
#     print(f"🎬 Movies Covered: {len(movies_summary)}")
#     print(f"🎟 Lifetime Shows Stored: {len(all_rows)}")
#     print(f"🆕 Newly Added This Run: {len(new_rows)}")
#     print(f"📁 Summary  → {summary_file}")
#     print(f"📁 Detailed → {detail_file}")
#     print("================================================")
#     print("🎉 DONE — MOVIE + VENUE SUMMARY | SHOW-WISE DETAILED\n")


# if __name__ == "__main__":
#     main()


import requests
import time
import random
import uuid
import json
import os
import sys
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from zoneinfo import ZoneInfo

#########################################
# CONFIG
#########################################

MOVIE_LIST_URL = "https://khalti.com/api/v5/movie-info/home/"
MOVIE_INFO_URL = "https://khalti.com/api/v5/movie-info/{movie_id}"
SHOWINFO_URL = "https://khalti.com/api/v2/service/use/movie/showinfo-v2/"
# TOKEN_URL = "https://boxoffice24.pages.dev/Nepal/khaltitoken.txt"
TOKEN_URL = "https://calm-meadow-803d.yroshan584.workers.dev/"

IST = ZoneInfo("Asia/Kolkata")
DATE = datetime.now(IST).strftime("%Y-%m-%d")   # ✅ Auto today
CUT_OFF_MINUTES = 200                           # ✅ Cutoff (mins from now)

OUT_DIR = "Nepal Boxoffice"

MAX_WORKERS = 10
MAX_RETRIES = 5
TIMEOUT = 20
GLOBAL_COOLDOWN_SEC = 6
FALLBACK_FILES = 7                              # Saved days used if movie list fails

# Use one persistent session for all Khalti requests. This keeps cookies
# and connection state consistent across movie-list, movie-info and showinfo.
KHALTI_SESSION = requests.Session()
KHALTI_HEADERS = {
    "accept": "application/json, text/plain, */*",
    "accept-language": "en-US,en;q=0.9",
    "origin": "https://web.khalti.com",
    "referer": "https://web.khalti.com/",
    "user-agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
}
KHALTI_SESSION.headers.update(KHALTI_HEADERS)

#########################################
# ATOMIC JSON WRITE
#########################################


def atomic_dump(path, data):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)

#########################################
# LOGGER
#########################################


def log(msg):
    ts = datetime.now(IST).strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)

#########################################
# KHALTI SESSION WARM-UP
#########################################

def warm_up_khalti_session():
    """
    Visit Khalti's web frontend once so the session can receive any
    first-party cookies required by its API gateway.
    """
    log("🌐 Initializing Khalti web session...")
    try:
        response = KHALTI_SESSION.get(
            "https://web.khalti.com/",
            timeout=TIMEOUT,
            allow_redirects=True,
        )
        log(f"✅ Khalti session initialized (HTTP {response.status_code})")
    except requests.RequestException as e:
        # The API request may still work without frontend cookies.
        log(f"⚠ Session warm-up failed; continuing with API request: {e}")


#########################################
# TOKEN (FETCH ONLY ONCE)
#########################################


AUTH_TOKEN = None


def init_token_once():
    global AUTH_TOKEN
    log("🔑 Fetching token once...")
    r = requests.get(TOKEN_URL, timeout=TIMEOUT)
    r.raise_for_status()
    AUTH_TOKEN = r.text.strip()
    log("✅ Token locked for this run")

#########################################
# GLOBAL 429 COOLDOWN
#########################################


cooldown_lock = threading.Lock()
cooldown_until = 0
cooldown_active = False


def trigger_global_cooldown():
    global cooldown_until, cooldown_active
    with cooldown_lock:
        cooldown_until = time.time() + GLOBAL_COOLDOWN_SEC
        if not cooldown_active:
            log(f"🧊 GLOBAL COOLDOWN for {GLOBAL_COOLDOWN_SEC}s")
            cooldown_active = True


def wait_if_global_cooldown():
    global cooldown_active
    while True:
        with cooldown_lock:
            remaining = cooldown_until - time.time()
        if remaining <= 0:
            if cooldown_active:
                log("✅ Cooldown ended → resume")
                cooldown_active = False
            return
        time.sleep(min(1.0, remaining))

#########################################
# RANDOM HELPERS
#########################################


def random_ip():
    return ".".join(str(random.randint(0, 255)) for _ in range(4))


def random_user_agent():
    chrome = random.randint(120, 135)
    android = random.randint(6, 11)
    model = random.choice(
        ["Pixel 4", "Nexus 5", "Moto G5", "Galaxy S7", "Redmi Note 8"])
    return (
        f"Mozilla/5.0 (Linux; Android {android}; {model}) "
        f"AppleWebKit/537.36 (KHTML, like Gecko) "
        f"Chrome/{chrome}.0.0.0 Mobile Safari/537.36"
    )


def random_device_id():
    return "kwa-" + uuid.uuid4().hex[:16]

#########################################
# SAFE REQUEST
#########################################


def safe_request(method, url, **kwargs):
    retries = MAX_RETRIES

    # Merge per-request headers with the persistent browser-style defaults.
    request_headers = dict(KHALTI_HEADERS)
    request_headers.update(kwargs.pop("headers", {}) or {})
    kwargs["headers"] = request_headers

    while True:
        wait_if_global_cooldown()

        try:
            r = KHALTI_SESSION.request(
                method, url, timeout=TIMEOUT, **kwargs
            )

            if r.status_code == 429:
                trigger_global_cooldown()
                if retries <= 0:
                    raise Exception("HTTP 429")
                retries -= 1
                continue

            if not r.ok:
                if retries <= 0:
                    r.raise_for_status()
                time.sleep(1.5)
                retries -= 1
                continue

            return r

        except (requests.ConnectionError, requests.Timeout):
            if retries <= 0:
                raise
            time.sleep(1.5)
            retries -= 1

#########################################
# SAFE JSON (server can send HTML/text with status 200)
#########################################


class BlockedError(Exception):
    """The server's firewall refused the request."""


def parse_json(r, label, allow_list=False):
    try:
        data = r.json()
    except ValueError:
        body = " ".join((r.text or "").split())[:200]
        info = (f"{label}: expected JSON, got HTTP {r.status_code} "
                f"({r.headers.get('content-type', 'no content-type')}): "
                f"{body or '<empty body>'}")
        if "request rejected" in body.lower() or "requested url was rejected" in body.lower():
            raise BlockedError(info) from None
        raise RuntimeError(info) from None

    if not isinstance(data, dict) and not (allow_list and isinstance(data, list)):
        raise RuntimeError(f"{label}: expected a JSON object, got {type(data).__name__}")
    return data

#########################################
# TIME PARSING + CUTOFF FILTER
#########################################


def parse_show_datetime(dt_str: str):
    """
    Khalti gives: '2025-12-09 12:00:00'
    """
    try:
        return datetime.strptime(dt_str, "%Y-%m-%d %H:%M:%S").replace(tzinfo=IST)
    except:
        return None


def is_within_cutoff_from_now(dt_str):
    st = parse_show_datetime(dt_str)
    if not st:
        return False

    mins_left = int((st - datetime.now(IST)).total_seconds() / 60)
    return 0 <= mins_left <= CUT_OFF_MINUTES

#########################################
# FETCH SINGLE SHOW SUMMARY
#########################################


def fetch_show_summary(movie_id, movie_name, show_id):
    try:
        headers = {
            "accept": "application/json, text/plain, */*",
            "authorization": AUTH_TOKEN,
            "content-type": "application/json",
            "deviceid": random_device_id(),
            "origin": "https://web.khalti.com",
            "referer": "https://web.khalti.com/",
        }

        payload = {"show_id": show_id, "new_layout": False}
        r = safe_request("POST", SHOWINFO_URL, headers=headers, json=payload)
        data = parse_json(r, "showinfo")
        if not data.get("showinfo"):
            raise RuntimeError(f"showinfo missing in response: {str(data)[:200]}")

        seat_data = data.get("new_seats") or []
        showinfo = data.get("showinfo") or {}
        tickets = showinfo.get("tickets") or []

        total = {"seats": 0, "sold": 0,
                 "reserved": 0, "available": 0, "gross": 0}
        ticket_types = {}

        for row in seat_data:
            for s in row.get("seats", []):
                if not s.get("is_active") or s.get("seat_status") == "Gap":
                    continue

                t = s.get("ticket_type")
                if t not in ticket_types:
                    ticket_types[t] = {
                        "price": 0,
                        "seats": 0,
                        "sold": 0,
                        "reserved": 0,
                        "available": 0
                    }

                tt = ticket_types[t]
                tt["seats"] += 1
                if s.get("seat_status") == "Sold":
                    tt["sold"] += 1
                elif s.get("seat_status") == "Reserved":
                    tt["reserved"] += 1
                else:
                    tt["available"] += 1

        for t in tickets:
            level = t.get("price_level")
            price = round((t.get("price") or 0) / 100)
            if level in ticket_types:
                ticket_types[level]["price"] = price

        for tt in ticket_types.values():
            gross = tt["price"] * (tt["sold"] + tt["reserved"])
            total["seats"] += tt["seats"]
            total["sold"] += tt["sold"]
            total["reserved"] += tt["reserved"]
            total["available"] += tt["available"]
            total["gross"] += gross

        occ = round(
            100 * (total["sold"] + total["reserved"]) / total["seats"], 2
        ) if total["seats"] else 0

        show = showinfo.get("show", {})
        dt = show.get("datetime") or ""
        date_part = dt.split(" ")[0]
        time_part = dt.split(" ")[1][:5] if " " in dt else ""

        theatre_full = f"{show.get('theatre_name')} - {show.get('auditorium_name')}"
        venue = show_id.split(":")[1] if ":" in show_id else show_id

        return {
            "movie_id": movie_id,
            "movie_name": movie_name,
            "show_id": show_id,
            "venue": venue,
            "theatre": theatre_full,
            "date": date_part,
            "time": time_part,
            "seats": total["seats"],
            "sold": total["sold"],
            "reserved": total["reserved"],
            "available": total["available"],
            "gross": total["gross"],
            "occupancy_percent": occ
        }

    except Exception as e:
        return {
            "movie_id": movie_id,
            "movie_name": movie_name,
            "show_id": show_id,
            "venue": None,
            "theatre": None,
            "date": DATE,
            "time": None,
            "seats": 0,
            "sold": 0,
            "reserved": 0,
            "available": 0,
            "gross": 0,
            "occupancy_percent": 0,
            "error": str(e),
            "skipped": True
        }

#########################################
# FETCH MOVIE LIST
#########################################


def load_recent_movies():
    """Backup list: movies saved in the newest *_Detailed.json files."""
    files = sorted(
        (f for f in os.listdir(OUT_DIR) if f.endswith("_Detailed.json")),
        reverse=True
    )[:FALLBACK_FILES]

    movies = {}
    for name in files:
        try:
            with open(os.path.join(OUT_DIR, name), "r", encoding="utf-8") as f:
                shows = json.load(f).get("shows", [])
        except (OSError, ValueError, AttributeError):
            continue
        for s in shows:
            if s.get("movie_id"):
                movies.setdefault(s["movie_id"], s.get("movie_name"))

    return [{"id": mid, "name": mname} for mid, mname in movies.items()]


def extract_movies(data):
    """Collect movies from lists such as movies / now_showing, at any depth."""
    found = {}

    def walk(node, is_movie_list):
        if isinstance(node, list):
            for item in node:
                if not isinstance(item, dict):
                    continue
                mid = item.get("idx") or item.get("id")
                name = item.get("name") or item.get("title")
                if is_movie_list and mid and name:
                    found.setdefault(mid, name)
                else:
                    walk(item, False)
        elif isinstance(node, dict):
            for key, value in node.items():
                k = str(key).lower()
                walk(value, "movie" in k or "showing" in k)

    walk(data, isinstance(data, list))
    return [{"id": mid, "name": name} for mid, name in found.items()]


def fetch_movie_list():
    log("📥 Fetching movie list...")
    try:
        # Same persistent session and headers used by the other Khalti APIs.
        r = safe_request("GET", MOVIE_LIST_URL)
        data = parse_json(r, "movie list", allow_list=True)
        movies = extract_movies(data)
        if not movies:
            keys = list(data) if isinstance(data, dict) else "list"
            raise RuntimeError(f"movie list: no movies found. Keys: {keys}. "
                               f"Start of response: {str(data)[:500]}")
        log(f"🎬 Movies found: {len(movies)}")
        return movies
    except Exception as e:
        log(f"⚠ Movie list failed → {e}")

    movies = load_recent_movies()
    if movies:
        log(f"♻ Using {len(movies)} movies from saved files (new releases may be missing)")
    return movies

#########################################
# PROCESS ONE MOVIE (WITH CUTOFF FILTER)
#########################################


def process_single_movie(movie_id, movie_name):
    log(f"\n🎥 Processing: {movie_name}")

    r = safe_request(
        "GET",
        MOVIE_INFO_URL.format(movie_id=movie_id),
        headers={"referer": "https://web.khalti.com/"},
    )
    movie_json = parse_json(r, "movie-info")

    theatres = movie_json.get("theatres", [])
    show_ids = []

    for t in theatres:
        for s in t.get("shows", []):
            dt = s.get("datetime")
            if not dt:
                continue

            # ✅ ONLY SHOWS WITHIN CUTOFF WINDOW
            if is_within_cutoff_from_now(dt):
                show_ids.append(s.get("show_id"))

    total_shows = len(show_ids)
    log(f"🎯 {movie_name} → {total_shows} shows within {CUT_OFF_MINUTES} mins")

    if total_shows == 0:
        return []

    results = []
    completed = 0
    lock = threading.Lock()

    def wrapped(sid):
        nonlocal completed
        res = fetch_show_summary(movie_id, movie_name, sid)
        with lock:
            completed += 1
            log(f"📊 {movie_name} → {completed}/{total_shows}")
        return res

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        jobs = [pool.submit(wrapped, sid) for sid in show_ids]
        for j in as_completed(jobs):
            results.append(j.result())

    return results

#########################################
# SUMMARY BUILDER (MOVIE + VENUE WISE, NO SHOW LIST)
#########################################


def build_summary_by_movie(all_rows):
    movies = {}

    for s in all_rows:
        mid = s["movie_id"]
        mname = s["movie_name"]
        venue = s.get("venue") or "Unknown"

        if mid not in movies:
            movies[mid] = {
                "movie_id": mid,
                "movie_name": mname,
                "total_shows": 0,
                "seats": 0,
                "sold": 0,
                "reserved": 0,
                "available": 0,
                "housefull": 0,
                "fastfilling": 0,
                "venues": {}
            }

        movie_block = movies[mid]

        # movie level aggregate
        movie_block["total_shows"] += 1
        movie_block["seats"] += s["seats"]
        movie_block["sold"] += s["sold"]
        movie_block["reserved"] += s["reserved"]
        movie_block["available"] += s["available"]

        occ = s["occupancy_percent"]
        if occ >= 98:
            movie_block["housefull"] += 1
        elif 50 <= occ < 98:
            movie_block["fastfilling"] += 1

        # venue level aggregate
        if venue not in movie_block["venues"]:
            movie_block["venues"][venue] = {
                "venue": venue,
                "total_shows": 0,
                "seats": 0,
                "sold": 0,
                "reserved": 0,
                "available": 0,
                "housefull": 0,
                "fastfilling": 0
            }

        v = movie_block["venues"][venue]
        v["total_shows"] += 1
        v["seats"] += s["seats"]
        v["sold"] += s["sold"]
        v["reserved"] += s["reserved"]
        v["available"] += s["available"]

        if occ >= 98:
            v["housefull"] += 1
        elif 50 <= occ < 98:
            v["fastfilling"] += 1

    # convert venues dict → sorted list for final JSON
    final_movies = []
    for mid, mv in movies.items():
        venues_list = list(mv["venues"].values())
        venues_list.sort(key=lambda x: x["venue"])
        mv["venues"] = venues_list
        final_movies.append(mv)

    return final_movies

#########################################
# MAIN
#########################################


def main():
    print("\n🚀 Nepal Khalti Boxoffice Tracker Started...\n")

    os.makedirs(OUT_DIR, exist_ok=True)

    target_date = DATE
    summary_file = f"{OUT_DIR}/{target_date}_Summary.json"
    detail_file = f"{OUT_DIR}/{target_date}_Detailed.json"

    # Load old DB
    existing_rows = []
    if os.path.exists(detail_file):
        try:
            existing_rows = json.load(
                open(detail_file, "r", encoding="utf-8")
            ).get("shows", [])
            log(f"📁 Loaded old DB: {len(existing_rows)} shows")
        except:
            log("⚠ Old DB corrupted, starting fresh")

    warm_up_khalti_session()
    init_token_once()

    movie_list = fetch_movie_list()
    if not movie_list:
        log("❌ No movie list and no saved movies to fall back on. Nothing was changed.")
        sys.exit(1)

    new_rows = []
    movies_ok = 0
    for m in movie_list:
        try:
            rows = process_single_movie(m["id"], m["name"])
        except BlockedError as e:
            log(f"⛔ Blocked by server, stopping → {e}")
            break
        except Exception as e:
            log(f"⚠ Skipped {m['name']} → {e}")
            continue
        movies_ok += 1
        new_rows.extend(rows)

    failed_rows = [s for s in new_rows if s.get("skipped")]
    if failed_rows:
        log(f"⚠ {len(failed_rows)}/{len(new_rows)} shows failed, e.g. {failed_rows[0]['error']}")

    if movies_ok == 0 or (new_rows and len(failed_rows) == len(new_rows)):
        log("❌ No data could be fetched. Existing files were left unchanged.")
        sys.exit(1)

    log(f"\n🆕 Newly fetched this run (within cutoff): {len(new_rows)}")

    # ✅ MERGE (NEVER DELETE OLD) BY show_id
    data_map = {s["show_id"]: s for s in existing_rows}
    for s in new_rows:
        # A failed fetch must not overwrite good saved data with zeros
        if s.get("skipped") and s["show_id"] in data_map:
            continue
        data_map[s["show_id"]] = s

    all_rows = list(data_map.values())
    log(f"📦 Lifetime stored shows: {len(all_rows)}")

    # ✅ Movie + Venue wise summary (NO show list inside summary)
    movies_summary = build_summary_by_movie(all_rows)

    timestamp = datetime.now(IST).strftime("%I:%M %p, %d %B %Y")

    # Detailed: full shows list (bada file)
    atomic_dump(detail_file, {
        "date": target_date,
        "lastUpdated": timestamp,
        "shows": all_rows
    })

    # Summary: compact movie + venue level only
    atomic_dump(summary_file, movies_summary)

    print("\n================================================")
    print(f"🎬 Movies Covered: {len(movies_summary)}")
    print(f"🎟 Lifetime Shows Stored: {len(all_rows)}")
    print(f"🆕 Newly Added This Run: {len(new_rows)}")
    print(f"📁 Summary  → {summary_file}")
    print(f"📁 Detailed → {detail_file}")
    print("================================================")
    print("🎉 DONE — MOVIE + VENUE SUMMARY | SHOW-WISE DETAILED\n")


if __name__ == "__main__":
    main()
