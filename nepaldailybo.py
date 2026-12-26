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


# nepaldailybo.py
import json
import os
import random
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone

from curl_cffi import requests as cffi_requests

# =====================================================
# CONFIG
# =====================================================
MOVIE_LIST_URL = "https://khalti.com/api/v5/movie-info/home/"
MOVIE_INFO_URL = "https://khalti.com/api/v5/movie-info/{movie_id}"
SHOWINFO_URL = "https://khalti.com/api/v2/service/use/movie/showinfo-v2/"
TOKEN_URL = "https://calm-meadow-803d.yroshan584.workers.dev/"

IMPERSONATE = "safari"            # browser that curl_cffi behaves as
API_TIMEOUT = 15
MAX_WORKERS = 10
MAX_RETRIES = 5                   # retries inside one request
MAX_RECOVERY_ROUNDS = 5           # extra rounds over everything that failed
IDENTITY_ROTATE_EVERY = 500       # new browser session after this many requests
BASE_DELAY = 0.45                 # pause before each request, per worker

RATE_LIMIT_COOLDOWN = 6           # everyone pauses this long on HTTP 429
FAILURE_THRESHOLD = 5             # consecutive failures before a long cooldown
COOLDOWN_SECONDS = 90
MAX_COOLDOWNS = 3                 # long cooldowns with no success -> stop fetching

CUTOFF_MINUTES = None             # None = every show today; 200 = only next 200 min
STARTED_GRACE_MINUTES = 15        # keep refreshing this long after a show starts

NPT = timezone(timedelta(hours=5, minutes=45))      # Khalti show times are Nepal time
NOW = datetime.now(NPT)
DATE = NOW.strftime("%Y-%m-%d")

# Data is saved as files in the git repo
OUT_DIR = "Nepal Boxoffice"
DETAILED_FILE = f"{OUT_DIR}/{DATE}_Detailed.json"
SUMMARY_FILE = f"{OUT_DIR}/{DATE}_Summary.json"


# =====================================================
# LOGGING
# =====================================================
log_lock = threading.Lock()


def log(msg):
    ts = datetime.now(NPT).strftime("%H:%M:%S")
    with log_lock:
        print(f"[{ts}] {msg}", flush=True)


# =====================================================
# JSON FILES
# =====================================================
def atomic_dump(path, data):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


def load_old_rows():
    if not os.path.exists(DETAILED_FILE):
        return []
    try:
        with open(DETAILED_FILE, "r", encoding="utf-8") as f:
            rows = json.load(f).get("shows", [])
    except (ValueError, AttributeError):
        log("⚠ Old DB corrupted, starting fresh")
        return []
    log(f"📁 Loaded old DB: {len(rows)} shows")
    return rows


# =====================================================
# SHARED COOLDOWN / STOP STATE
# =====================================================
class Stopped(Exception):
    """The run was told to stop fetching (bad token or Khalti not answering)."""


state_lock = threading.Lock()
stop_event = threading.Event()
cooldown_until = 0.0
failure_count = 0
cooldowns_in_a_row = 0


def start_cooldown(seconds, reason):
    global cooldown_until
    with state_lock:
        already_cooling = cooldown_until > time.time()
        cooldown_until = max(cooldown_until, time.time() + seconds)
    if not already_cooling:
        log(f"🧊 {reason} – cooling down {seconds}s")


def wait_for_cooldown():
    while True:
        if stop_event.is_set():
            raise Stopped("run stopped")
        with state_lock:
            remaining = cooldown_until - time.time()
        if remaining <= 0:
            return
        time.sleep(min(1.0, remaining))


def note_success():
    global failure_count, cooldowns_in_a_row
    with state_lock:
        failure_count = 0
        cooldowns_in_a_row = 0


def note_failure():
    global failure_count, cooldowns_in_a_row
    with state_lock:
        failure_count += 1
        if failure_count < FAILURE_THRESHOLD:
            return
        failure_count = 0
        cooldowns_in_a_row += 1
        give_up = cooldowns_in_a_row > MAX_COOLDOWNS
    if give_up:
        if not stop_event.is_set():
            stop_event.set()
            log(f"🛑 Still failing after {MAX_COOLDOWNS} cooldowns – no more fetching this run")
    else:
        start_cooldown(COOLDOWN_SECONDS, f"{FAILURE_THRESHOLD} consecutive failures")


# =====================================================
# IDENTITY (one browser session per worker thread)
# =====================================================
thread_local = threading.local()


class Identity:
    def __init__(self):
        self.session = cffi_requests.Session(impersonate=IMPERSONATE)
        self.device_id = "kwa-" + os.urandom(8).hex()
        self.requests = 0

    def close(self):
        try:
            self.session.close()
        except Exception:
            pass


def reset_identity():
    ident = getattr(thread_local, "identity", None)
    if ident:
        ident.close()
    thread_local.identity = None


def get_identity():
    ident = getattr(thread_local, "identity", None)
    if ident and ident.requests >= IDENTITY_ROTATE_EVERY:
        reset_identity()
        ident = None
    if ident is None:
        ident = thread_local.identity = Identity()
    ident.requests += 1
    return ident


# =====================================================
# TOKEN (FETCH ONLY ONCE)
# =====================================================
AUTH_TOKEN = None


def init_token_once():
    global AUTH_TOKEN
    log("🔑 Fetching token once...")
    r = cffi_requests.get(TOKEN_URL, timeout=API_TIMEOUT, impersonate=IMPERSONATE)
    if r.status_code != 200:
        raise RuntimeError(f"token URL returned HTTP {r.status_code}")
    token = r.text.strip()
    if not token or token.startswith("<"):
        raise RuntimeError("token URL did not return a token")
    AUTH_TOKEN = token
    log("✅ Token locked for this run")


# =====================================================
# FETCH API
# =====================================================
def fetch_once(method, url, payload=None):
    """One request. Returns (json, None) or (None, reason it failed)."""
    ident = get_identity()
    headers = {
        "accept": "application/json, text/plain, */*",
        "origin": "https://web.khalti.com",
        "referer": "https://web.khalti.com/",
    }
    kwargs = {"headers": headers, "timeout": API_TIMEOUT}
    if payload is not None:
        headers["authorization"] = AUTH_TOKEN
        headers["deviceid"] = ident.device_id
        kwargs["json"] = payload

    try:
        r = ident.session.request(method, url, **kwargs)
    except Exception as e:
        reset_identity()
        return None, f"Request error: {type(e).__name__}"

    if r.status_code == 401:
        if not stop_event.is_set():
            stop_event.set()
            log("🛑 HTTP 401 – Khalti token is expired or invalid. Update the token and re-run.")
        raise Stopped("HTTP 401")
    if r.status_code == 429:
        start_cooldown(RATE_LIMIT_COOLDOWN, "HTTP 429")
        return None, "HTTP 429"
    if not r.ok:
        return None, f"HTTP {r.status_code}"

    # Khalti's firewall can answer 200 with a "Request Rejected" HTML page
    text = r.text.strip()
    if not text.startswith("{"):
        reset_identity()
        return None, f"Blocked / HTML (snippet: {' '.join(text[:120].split())})"
    try:
        return r.json(), None
    except ValueError:
        return None, "Invalid JSON"


def fetch_json(method, url, payload=None):
    reason = "unknown"
    for attempt in range(MAX_RETRIES + 1):
        wait_for_cooldown()
        time.sleep(random.uniform(BASE_DELAY, BASE_DELAY + 0.3))
        data, reason = fetch_once(method, url, payload)
        if data is not None:
            note_success()
            return data
        if attempt < MAX_RETRIES:
            time.sleep(1.5)
    note_failure()
    raise RuntimeError(reason)


def fetch_all(pool, label, items, fn):
    """
    Run fn(item) for every item, then give failures up to MAX_RECOVERY_ROUNDS
    more rounds. items is {key: item}. Returns (results, failed keys).
    """
    results = []
    pending = dict(items)

    for round_no in range(MAX_RECOVERY_ROUNDS + 1):
        if not pending or stop_event.is_set():
            break
        if round_no:
            log(f"🔁 {label} RETRY ROUND {round_no} | Remaining: {len(pending)}")
            time.sleep(random.uniform(1.0, 2.5))

        jobs = {pool.submit(fn, item): key for key, item in pending.items()}
        total = len(jobs)
        for done, job in enumerate(as_completed(jobs), 1):
            key = jobs[job]
            try:
                results.append(job.result())
                del pending[key]
            except Stopped:
                pass
            except Exception as e:
                log(f"❌ {label} {key} | {type(e).__name__} | {str(e)[:160]}")
            if done % 25 == 0 or done == total:
                log(f"📊 {label} → {done}/{total}")

    return results, sorted(pending, key=str)


# =====================================================
# TIME HELPERS
# =====================================================
def minutes_left(dt_str):
    """Khalti gives '2025-12-09 12:00:00' (Nepal time)."""
    st = datetime.strptime(dt_str, "%Y-%m-%d %H:%M:%S").replace(tzinfo=NPT)
    return (st - datetime.now(NPT)).total_seconds() / 60


def should_track(dt_str):
    if not dt_str or not dt_str.startswith(DATE):
        return False
    try:
        mins = minutes_left(dt_str)
    except ValueError:
        return False
    if mins < -STARTED_GRACE_MINUTES:
        return False
    return CUTOFF_MINUTES is None or mins <= CUTOFF_MINUTES


# =====================================================
# MOVIES -> SHOWS
# =====================================================
def fetch_movie_list():
    log("📥 Fetching movie list...")
    data = fetch_json("GET", MOVIE_LIST_URL)
    movies = {
        m["idx"]: {"id": m["idx"], "name": m.get("name") or "Unknown"}
        for m in data.get("movies") or [] if m.get("idx")
    }
    log(f"🎬 Movies found: {len(movies)}")
    return movies


def fetch_movie_shows(movie):
    data = fetch_json("GET", MOVIE_INFO_URL.format(movie_id=movie["id"]))
    shows = {}
    for t in data.get("theatres") or []:
        for s in t.get("shows") or []:
            if s.get("show_id") and should_track(s.get("datetime")):
                shows[s["show_id"]] = {
                    "movie_id": movie["id"],
                    "movie_name": movie["name"],
                    "show_id": s["show_id"],
                    "datetime": s["datetime"],
                }
    log(f"🎯 {movie['name']} → {len(shows)} shows to track")
    return shows


# =====================================================
# ONE SHOW
# =====================================================
def occupancy(row):
    taken = row["sold"] + row["reserved"]
    return round(100 * taken / row["seats"], 2) if row["seats"] else 0


def parse_show(show, data):
    showinfo = data.get("showinfo") or {}
    info = showinfo.get("show") or {}
    ticket_types = {}

    for row in data.get("new_seats") or []:
        for s in row.get("seats") or []:
            if not s.get("is_active") or s.get("seat_status") == "Gap":
                continue
            tt = ticket_types.setdefault(s.get("ticket_type"), {
                "type": s.get("ticket_type"), "price": 0,
                "seats": 0, "sold": 0, "reserved": 0, "available": 0, "gross": 0
            })
            tt["seats"] += 1
            if s.get("seat_status") == "Sold":
                tt["sold"] += 1
            elif s.get("seat_status") == "Reserved":
                tt["reserved"] += 1
            else:
                tt["available"] += 1

    for t in showinfo.get("tickets") or []:
        if t.get("price_level") in ticket_types:
            # Khalti sends paisa
            ticket_types[t["price_level"]]["price"] = round((t.get("price") or 0) / 100)

    for tt in ticket_types.values():
        tt["gross"] = tt["price"] * (tt["sold"] + tt["reserved"])

    dt = info.get("datetime") or show["datetime"]
    date_part, _, time_part = dt.partition(" ")
    show_id = str(show["show_id"])
    parts = show_id.split(":")

    out = {
        "movie_id": show["movie_id"],
        "movie_name": show["movie_name"],
        "show_id": show["show_id"],
        "venue": parts[1] if len(parts) > 1 else show_id,
        "theatre": f"{info.get('theatre_name')} - {info.get('auditorium_name')}",
        "theatre_name": info.get("theatre_name"),
        "date": date_part,
        "time": time_part[:5],
    }
    for field in ("seats", "sold", "reserved", "available", "gross"):
        out[field] = sum(tt[field] for tt in ticket_types.values())
    out["occupancy_percent"] = occupancy(out)
    out["ticket_types"] = list(ticket_types.values())
    out["minsLeft"] = round(minutes_left(show["datetime"]), 1)
    out["source"] = "Khalti"
    return out


def fetch_show(show):
    payload = {"show_id": show["show_id"], "new_layout": False}
    return parse_show(show, fetch_json("POST", SHOWINFO_URL, payload))


# =====================================================
# MERGE + SUMMARY
# =====================================================
def merge_rows(old_rows, fetched):
    """Never delete old shows; never replace real seat data with an empty layout."""
    merged = {r["show_id"]: r for r in old_rows}
    for r in fetched:
        old = merged.get(r["show_id"])
        if old and old.get("seats") and not r["seats"]:
            continue
        merged[r["show_id"]] = r
    return list(merged.values())


def new_block(**names):
    return {
        **names, "total_shows": 0, "seats": 0, "sold": 0, "reserved": 0,
        "available": 0, "gross": 0, "occupancy_percent": 0,
        "housefull": 0, "fastfilling": 0
    }


def add_show(block, row):
    block["total_shows"] += 1
    for field in ("seats", "sold", "reserved", "available", "gross"):
        block[field] += row[field]
    block["occupancy_percent"] = occupancy(block)
    if row["occupancy_percent"] >= 98:
        block["housefull"] += 1
    elif row["occupancy_percent"] >= 50:
        block["fastfilling"] += 1


def build_summary_by_movie(rows):
    movies = {}
    for r in rows:
        venue = r.get("venue") or "Unknown"
        movie = movies.setdefault(r["movie_id"], {
            **new_block(movie_id=r["movie_id"], movie_name=r["movie_name"]),
            "venues": {}
        })
        v = movie["venues"].setdefault(
            venue, new_block(venue=venue, theatre_name=r.get("theatre_name")))
        add_show(movie, r)
        add_show(v, r)

    for movie in movies.values():
        movie["venues"] = sorted(movie["venues"].values(), key=lambda x: x["venue"])
    return list(movies.values())


# =====================================================
# MAIN
# =====================================================
def main():
    window = "all of today's shows" if CUTOFF_MINUTES is None else f"next {CUTOFF_MINUTES} min"
    log(f"🚀 NEPAL KHALTI DAILY TRACKER STARTED (curl_cffi + {IMPERSONATE} browser)")
    log(f"   DATE            = {DATE} (Nepal time)")
    log(f"   WINDOW          = {window}")
    log(f"   DETAILED_FILE   = {DETAILED_FILE}")
    log(f"   SUMMARY_FILE    = {SUMMARY_FILE}")

    try:
        init_token_once()
        movies = fetch_movie_list()
    except Exception as e:
        log(f"🚫 Could not start: {type(e).__name__} | {str(e)[:200]} – NOT touching saved files")
        sys.exit(1)

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        show_maps, failed_movies = fetch_all(pool, "MOVIE", movies, fetch_movie_shows)
        shows = {}
        for show_map in show_maps:
            shows.update(show_map)
        log(f"🎟 Shows to fetch: {len(shows)}")
        fetched, failed_shows = fetch_all(pool, "SHOW", shows, fetch_show)

    if failed_movies:
        log(f"⚠️ FAILED MOVIES: {len(failed_movies)} | {failed_movies}")
    if failed_shows:
        log(f"⚠️ FAILED SHOWS: {len(failed_shows)} | {failed_shows}")

    # Never overwrite good data when nothing could be fetched at all
    if not fetched:
        if failed_movies or failed_shows or not movies:
            log("🚫 Nothing could be fetched – NOT touching saved files. Failing the job.")
            sys.exit(1)
        log("✅ No shows left to track today – saved files left as they are")
        return

    os.makedirs(OUT_DIR, exist_ok=True)
    detailed = merge_rows(load_old_rows(), fetched)
    summary = build_summary_by_movie(detailed)

    atomic_dump(DETAILED_FILE, {
        "date": DATE,
        "lastUpdated": datetime.now(NPT).strftime("%I:%M %p, %d %B %Y"),
        "shows": detailed
    })
    atomic_dump(SUMMARY_FILE, summary)

    log(f"✅ DONE | Fetched={len(fetched)} | Shows={len(detailed)} | Movies={len(summary)}")


if __name__ == "__main__":
    main()
