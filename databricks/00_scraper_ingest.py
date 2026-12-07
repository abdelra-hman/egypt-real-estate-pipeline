#!/usr/bin/env python3
"""
Property Finder Egypt - Direct Properties Scraper (47-column schema)
====================================================================
Scrapes property listings directly across Egyptian locations and property types
without price-range splitting (no pf/pt), while keeping the 47-column schema,
incremental upsert, price/area history logging, and Databricks Volume sync.

Outputs:
- propertyfinder_apartments_53.csv (or --output)
- propertyfinder_price_history.csv (same folder as --output)

Requirements:
    pip install curl_cffi beautifulsoup4
"""

import argparse
import csv
import json
import logging
import math
import os
import random
import re
import shutil
import sys
import tempfile
import time
from datetime import date, datetime, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import urlparse

from bs4 import BeautifulSoup
from curl_cffi import requests

# ---------------------------------------------------------------------------
# Databricks Paths
# ---------------------------------------------------------------------------

VOLUME_DIR = "/Volumes/real_estate/raw/propertyfinder"
WORK_DIR = "/tmp/pf_scraper"
os.makedirs(WORK_DIR, exist_ok=True)

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

LOG_FILE = os.path.join(WORK_DIR, "scraper.log")

logger = logging.getLogger("PropertyFinderScraper")
logger.setLevel(logging.INFO)

if not logger.handlers:
    _fh = logging.FileHandler(LOG_FILE, encoding="utf-8")
    _fh.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S"))
    _ch = logging.StreamHandler(sys.stdout)
    _ch.setFormatter(logging.Formatter("[%(levelname)s] %(message)s"))
    logger.addHandler(_fh)
    logger.addHandler(_ch)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

BASE_URL = "https://www.propertyfinder.eg"
DEFAULT_CSV = os.path.join(WORK_DIR, "propertyfinder_apartments_53.csv")
EMPTY_PAGES_THRESHOLD = 5

DEFAULT_LOCATIONS = [
    "cairo",
    "giza",
    "alexandria",
    "red-sea",
    "north-coast",
    "qalyubia",
    "al-daqahlya",
    "matrouh",
    "al-gharbeya",
    "suez",
    "demyat",
    "sharqia",
    "port-saeed",
    "south-sainai",
    "el-esmailia",
    "al-menya",
    "kafr-el-sheikh",
]

URL_TEMPLATES = {
    "buy": "/en/buy/{city}/properties-for-sale.html",
    "rent": "/en/rent/{city}/properties-for-rent.html",
}

BUY_TYPE_SLUGS = [
    "apartments-for-sale.html",
    "villas-for-sale.html",
    "chalets-for-sale.html",
    "townhouses-for-sale.html",
    "twin-houses-for-sale.html",
    "duplexes-for-sale.html",
    "penthouses-for-sale.html",
    "ivillas-for-sale.html",
    "hotel-apartments-for-sale.html",
    "whole-buildings-for-sale.html",
    "land-for-sale.html",
    "cabins-for-sale.html",
    "palaces-for-sale.html",
    "roofs-for-sale.html",
    "bulk-sale-units-for-sale.html",
    "full-floors-for-sale.html",
    "half-floors-for-sale.html",
]

RENT_TYPE_SLUGS = [
    "apartments-for-rent.html",
    "villas-for-rent.html",
    "duplexes-for-rent.html",
    "townhouses-for-rent.html",
    "penthouses-for-rent.html",
    "twin-houses-for-rent.html",
    "ivillas-for-rent.html",
    "roofs-for-rent.html",
    "chalets-for-rent.html",
    "whole-buildings-for-rent.html",
    "hotel-apartments-for-rent.html",
    "palaces-for-rent.html",
    "bulk-rent-units-for-rent.html",
    "bungalows-for-rent.html",
    "cabins-for-rent.html",
    "half-floors-for-rent.html",
]

TYPE_SLUGS_BY_CATEGORY = {
    "buy": BUY_TYPE_SLUGS,
    "rent": RENT_TYPE_SLUGS,
}

CATEGORIES = tuple(URL_TEMPLATES)
LISTING_TYPE = "property"
PAGE_CAP = 50

HEADERS = {
    "Accept-Language": "en-US,en;q=0.9,ar;q=0.8",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8",
    "Referer": "https://www.propertyfinder.eg/en/",
}

DEFAULT_DELAY = 2.0
MAX_RETRIES = 4
MAX_CONSECUTIVE_FAILURES = 5
MAX_RETRY_AFTER_SECONDS = 300
BLOCK_COOLDOWN_SECONDS = 30
FLUSH_BATCH = 10

CSV_COLUMNS = [
    "listing_id",
    "category",
    "listing_type",
    "detail_url",
    "property_type",
    "offering_type",
    "completion_status",
    "title",
    "price_egp",
    "price_period",
    "price_currency",
    "location_full",
    "city",
    "town",
    "district",
    "subdistrict",
    "lat",
    "lon",
    "bedrooms",
    "bathrooms",
    "area_value",
    "area_unit",
    "furnished",
    "listing_level",
    "is_premium",
    "is_verified",
    "is_featured",
    "is_new_construction",
    "is_direct_from_dev",
    "is_exclusive",
    "listed_date",
    "description",
    "amenities",
    "payment_method",
    "agent_id",
    "agent_name",
    "agent_email",
    "agent_is_super",
    "agent_languages",
    "broker_id",
    "broker_name",
    "broker_email",
    "broker_phone",
    "contact_phone",
    "contact_whatsapp",
    "contact_email",
    "scraped_at",
]

HISTORY_FILENAME = "propertyfinder_price_history.csv"
HISTORY_COLUMNS = [
    "listing_id",
    "category",
    "field_changed",
    "old_value",
    "new_value",
    "price_currency",
    "detected_at",
]
TRACKED_FIELDS = ("price_egp", "area_value")

ARCHIVE_FILENAME = "propertyfinder_duplicates_archive.csv"
ARCHIVE_COLUMNS = CSV_COLUMNS + ["archived_at", "source_line"]
NUMERIC_COLUMNS = ("price_egp", "lat", "lon", "area_value")
TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z?$")
AR_DIGITS = str.maketrans("٠١٢٣٤٥٦٧٨٩", "0123456789")

# ---------------------------------------------------------------------------
# Date filter helper
# ---------------------------------------------------------------------------

def parse_iso_date_only(raw_val):
    if not raw_val:
        return None
    s = str(raw_val).strip()
    if not s:
        return None
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).date()
    except ValueError:
        pass
    m = re.match(r"^(\d{4}-\d{2}-\d{2})", s)
    if m:
        try:
            return date.fromisoformat(m.group(1))
        except ValueError:
            return None
    return None


def matches_target_day(listed_date_str, target_date):
    if target_date is None:
        return True
    return parse_iso_date_only(listed_date_str) == target_date

# ---------------------------------------------------------------------------
# Databricks Volume Sync Helpers
# ---------------------------------------------------------------------------

def sync_from_volume(volume_dir, work_dir):
    if not os.path.isdir(volume_dir):
        logger.info(f"Volume directory not found ({volume_dir}); using local {work_dir}.")
        return
    os.makedirs(work_dir, exist_ok=True)
    copied = []
    for name in os.listdir(volume_dir):
        src = os.path.join(volume_dir, name)
        if os.path.isfile(src) and name.endswith(".csv"):
            shutil.copyfile(src, os.path.join(work_dir, name))
            copied.append(name)
    if copied:
        logger.info(f"Synced from Volume ({volume_dir}): {sorted(copied)}")


def sync_to_volume(work_dir, volume_dir):
    if not os.path.isdir(volume_dir):
        return
    for h in logger.handlers:
        try:
            h.flush()
        except Exception:
            pass
    copied = []
    for name in os.listdir(work_dir):
        src = os.path.join(work_dir, name)
        if os.path.isfile(src) and not name.endswith(".tmp"):
            shutil.copyfile(src, os.path.join(volume_dir, name))
            copied.append(name)
    if copied:
        logger.info(f"Synced to Volume ({volume_dir}): {sorted(copied)}")

# ---------------------------------------------------------------------------
# Stats
# ---------------------------------------------------------------------------

class Stats:
    def __init__(self):
        self.discovered = 0
        self.skipped_other_date = 0
        self.extracted = 0
        self.unchanged = 0
        self.updated = 0
        self.failed = 0
        self.sale_count = 0
        self.rent_count = 0
        self.http_errors = 0
        self.start_time = time.time()

    def report(self, csv_path, history_path=None, history_rows=0):
        duration = round(time.time() - self.start_time, 1)
        logger.info("=" * 60)
        logger.info("  SCRAPING EXECUTION SUMMARY")
        logger.info("=" * 60)
        logger.info(f"  Total listings discovered : {self.discovered:,}")
        logger.info(f"  Skipped (not target day)  : {self.skipped_other_date:,}")
        logger.info(f"  New listings extracted    : {self.extracted:,}")
        logger.info(f"  Unchanged (already saved) : {self.unchanged:,}")
        logger.info(f"  Updated (price/area)      : {self.updated:,}")
        logger.info(f"  Failed / invalid          : {self.failed:,}")
        logger.info(f"  HTTP errors encountered   : {self.http_errors:,}")
        logger.info(f"  New buy listings          : {self.sale_count:,}")
        logger.info(f"  New rent listings         : {self.rent_count:,}")
        logger.info(f"  Execution duration        : {duration} seconds")
        logger.info(f"  History rows recorded     : {history_rows:,}")
        logger.info(f"  CSV file path             : {os.path.abspath(csv_path)}")
        if history_path:
            logger.info(f"  History file path         : {os.path.abspath(history_path)}")
        logger.info("=" * 60)

# ---------------------------------------------------------------------------
# Value helpers
# ---------------------------------------------------------------------------

def normalize_numeric(value, allow_negative=False):
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        return None
    if isinstance(value, (int, float)):
        return value if (allow_negative or value >= 0) else None
    if isinstance(value, str):
        cleaned = re.sub(r"[,٬\s]", "", value.translate(AR_DIGITS).strip())
        if not cleaned:
            return None
        try:
            val = float(cleaned) if "." in cleaned else int(cleaned)
        except ValueError:
            return None
        if isinstance(val, float) and (math.isnan(val) or math.isinf(val)):
            return None
        return val if (allow_negative or val >= 0) else None
    return None


def num_str(value):
    if value is None:
        return ""
    s = str(value).strip().replace(",", "")
    if not s or s.lower() in ("nan", "none"):
        return ""
    try:
        f = float(s)
    except ValueError:
        return s
    if math.isnan(f) or math.isinf(f):
        return ""
    return str(int(f)) if f.is_integer() else str(f)


def cell(value):
    if value is None:
        return ""
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, (int, float)):
        return num_str(value)
    return str(value)


def first(*values):
    for v in values:
        if v is None:
            continue
        if isinstance(v, str) and not v.strip():
            continue
        if isinstance(v, (list, dict)) and not v:
            continue
        return v
    return None


def text(value):
    if value is None:
        return None
    s = " ".join(str(value).split())
    return s or None


def extract_label(value):
    if isinstance(value, dict):
        value = first(value.get("name"), value.get("title"), value.get("label"), value.get("value"))
    return text(value)


def to_bool(value):
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    if isinstance(value, str):
        s = value.strip().lower()
        if not s:
            return None
        return s in ("true", "1", "yes", "y") or s.startswith("http")
    return None


def join_names(value, sep=" | "):
    if value is None:
        return None
    if isinstance(value, str):
        return text(value)
    if isinstance(value, dict):
        return extract_label(value)
    if isinstance(value, (list, tuple)):
        out = []
        for item in value:
            if isinstance(item, dict):
                item = first(item.get("name"), item.get("title"), item.get("label"), item.get("value"))
            t = text(item)
            if t and t not in out:
                out.append(t)
        return sep.join(out) if out else None
    return text(value)


def phone_str(value):
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        if isinstance(value, float) and not math.isfinite(value):
            return None
        return str(int(value))
    s = str(value).strip()
    if s.endswith(".0") and s[:-2].lstrip("+").isdigit():
        s = s[:-2]
    return s or None


def get_location_by_type(location_tree, loc_type):
    if not isinstance(location_tree, list):
        return None
    for loc in location_tree:
        if isinstance(loc, dict) and str(loc.get("type") or "").upper() == loc_type:
            name = loc.get("name")
            return str(name) if name is not None else None
    return None


def contact_value(prop_data, kind):
    options = prop_data.get("contact_options")
    if isinstance(options, list):
        for opt in options:
            if isinstance(opt, dict) and str(opt.get("type") or "").strip().lower() == kind:
                v = first(opt.get("value"), opt.get("number"), opt.get("link"))
                if isinstance(v, str) and v.lower().startswith("mailto:"):
                    v = v[7:].strip() or None
                if v is not None:
                    return v
    return None


def split_ids(prop_data):
    ids = []
    for key in ("listing_id", "id", "internal_id"):
        v = prop_data.get(key)
        if v is None or isinstance(v, bool):
            continue
        s = str(v).strip()
        if s.endswith(".0") and s[:-2].isdigit():
            s = s[:-2]
        if s and s not in ids:
            ids.append(s)
    alnum = next((i for i in ids if not i.isdigit()), None)
    digits = next((i for i in ids if i.isdigit()), None)
    if alnum:
        return alnum, digits
    return digits, None


def validate_and_normalize_url(url_raw):
    if not url_raw or not isinstance(url_raw, str):
        return None
    url_raw = url_raw.strip()
    if url_raw.startswith("/") and not url_raw.startswith("//"):
        return BASE_URL + url_raw
    try:
        parsed = urlparse(url_raw)
        if parsed.scheme != "https":
            return None
        if parsed.hostname not in ("www.propertyfinder.eg", "propertyfinder.eg"):
            return None
        return url_raw
    except Exception:
        return None


def now_ts():
    return datetime.now(timezone.utc).replace(tzinfo=None).isoformat(timespec="microseconds")


def parse_listing(prop_data, category):
    if not isinstance(prop_data, dict):
        return None

    listing_id, _ = split_ids(prop_data)
    if not listing_id:
        return None

    share_url = prop_data.get("share_url")
    details_path = prop_data.get("details_path")
    raw_url = share_url if isinstance(share_url, str) and share_url else details_path
    detail_url = validate_and_normalize_url(raw_url)
    if not detail_url:
        return None

    price_raw = prop_data.get("price")
    price_info = price_raw if isinstance(price_raw, dict) else {}
    price_val = price_info.get("value") if price_info else price_raw
    size_raw = prop_data.get("size")
    size_info = size_raw if isinstance(size_raw, dict) else {}
    size_val = size_info.get("value") if size_info else size_raw

    location_tree = prop_data.get("location_tree")
    loc = prop_data.get("location")
    loc = loc if isinstance(loc, dict) else {}

    location_full = text(first(loc.get("full_name"), loc.get("path_name")))
    if not location_full:
        names = [loc.get("name")]
        if isinstance(location_tree, list):
            names += [t.get("name") for t in reversed(location_tree) if isinstance(t, dict)]
        seen = []
        for n in names:
            n = text(n)
            if n and n not in seen:
                seen.append(n)
        location_full = ", ".join(seen) or None

    coords = loc.get("coordinates")
    lat_val = lon_val = None
    if isinstance(coords, dict):
        lat_val = normalize_numeric(coords.get("lat"), allow_negative=True)
        lon_val = normalize_numeric(first(coords.get("lon"), coords.get("lng")), allow_negative=True)
    lat = lat_val if lat_val is not None and -90 <= lat_val <= 90 else None
    lon = lon_val if lon_val is not None and -180 <= lon_val <= 180 else None

    level = extract_label(first(prop_data.get("listing_level"), prop_data.get("tier")))
    level_l = (level or "").lower()
    is_premium = to_bool(first(prop_data.get("is_premium"), (level_l == "premium") if level else None))
    is_featured = to_bool(first(prop_data.get("is_featured"), (level_l == "featured") if level else None))

    agent = prop_data.get("agent")
    agent = agent if isinstance(agent, dict) else {}
    broker = prop_data.get("broker")
    broker = broker if isinstance(broker, dict) else {}

    contact_email = first(contact_value(prop_data, "email"), agent.get("email"))
    agent_email = first(agent.get("email"), contact_email)
    contact_phone = first(contact_value(prop_data, "phone"), agent.get("phone"), prop_data.get("phone"))
    contact_whatsapp = first(contact_value(prop_data, "whatsapp"), agent.get("whatsapp"), prop_data.get("whatsapp"))

    row = {
        "listing_id": listing_id,
        "category": category,
        "listing_type": LISTING_TYPE,
        "detail_url": detail_url,
        "property_type": extract_label(prop_data.get("property_type")),
        "offering_type": extract_label(prop_data.get("offering_type")),
        "completion_status": extract_label(prop_data.get("completion_status")),
        "title": text(prop_data.get("title")),
        "price_egp": normalize_numeric(price_val),
        "price_period": text(price_info.get("period")),
        "price_currency": text(price_info.get("currency")),
        "location_full": location_full,
        "city": get_location_by_type(location_tree, "CITY"),
        "town": get_location_by_type(location_tree, "TOWN"),
        "district": get_location_by_type(location_tree, "DISTRICT"),
        "subdistrict": get_location_by_type(location_tree, "SUBDISTRICT"),
        "lat": lat,
        "lon": lon,
        "bedrooms": text(first(prop_data.get("bedrooms"), prop_data.get("bedrooms_value"))),
        "bathrooms": text(first(prop_data.get("bathrooms"), prop_data.get("bathrooms_value"))),
        "area_value": normalize_numeric(size_val),
        "area_unit": text(size_info.get("unit")),
        "furnished": extract_label(prop_data.get("furnished")),
        "listing_level": level,
        "is_premium": is_premium,
        "is_verified": to_bool(first(prop_data.get("is_verified"), prop_data.get("verified"))),
        "is_featured": is_featured,
        "is_new_construction": to_bool(first(prop_data.get("is_new_construction"), prop_data.get("new_construction"))),
        "is_direct_from_dev": to_bool(first(
            prop_data.get("is_direct_from_developer"), prop_data.get("is_direct_from_dev"),
            prop_data.get("direct_from_developer"))),
        "is_exclusive": to_bool(first(prop_data.get("is_exclusive"), prop_data.get("exclusive"))),
        "listed_date": text(prop_data.get("listed_date")),
        "description": text(prop_data.get("description")),
        "amenities": join_names(first(prop_data.get("amenity_names"), prop_data.get("amenities"))),
        "payment_method": join_names(prop_data.get("payment_method")),
        "agent_id": normalize_numeric(agent.get("id")),
        "agent_name": text(agent.get("name")),
        "agent_email": text(agent_email),
        "agent_is_super": to_bool(first(
            agent.get("is_super_agent"), agent.get("super_agent"),
            agent.get("has_super_agent_status"), agent.get("is_super"))),
        "agent_languages": join_names(agent.get("languages")),
        "broker_id": normalize_numeric(broker.get("id")),
        "broker_name": text(broker.get("name")),
        "broker_email": text(broker.get("email")),
        "broker_phone": phone_str(broker.get("phone")),
        "contact_phone": phone_str(contact_phone),
        "contact_whatsapp": phone_str(contact_whatsapp),
        "contact_email": text(contact_email),
        "scraped_at": now_ts(),
    }
    return {c: row[c] for c in CSV_COLUMNS}

# ---------------------------------------------------------------------------
# Storage
# ---------------------------------------------------------------------------

class StorageError(Exception):
    pass


def same_value(a, b):
    a = "" if a is None else str(a).strip()
    b = "" if b is None else str(b).strip()
    if a == b:
        return True
    try:
        return float(a) == float(b)
    except ValueError:
        return False


class Store:
    def __init__(self, path, history_path, archive_path=None):
        self.path = path
        self.history_path = history_path
        self.archive_path = archive_path or os.path.join(
            os.path.dirname(os.path.abspath(path)), ARCHIVE_FILENAME
        )
        self.rows = {}
        self.pending_history = []
        self.pending_archive = []
        self.last_change = {}
        self.history_recorded = 0
        self.duplicates_merged = 0
        self.dirty = 0
        self._archived_fp = set()
        self._threshold = FLUSH_BATCH
        self._backup_done = False

    def load(self):
        self._load_archive()
        self._load_current()
        self._load_history()

    @staticmethod
    def _row_error(row):
        n_cols = len(CSV_COLUMNS)
        if None in row:
            return f"row has more fields than the {n_cols} expected columns"
        if any(v is None for v in row.values()):
            return f"row is incomplete (fewer fields than the {n_cols} expected columns)"
        if any("\x00" in v for v in row.values()):
            return "row contains NUL bytes (file corruption)"
        lid = row["listing_id"].strip()
        if not lid:
            return "missing listing_id"
        if not row["detail_url"].strip().lower().startswith("http"):
            return f"missing/invalid detail_url {row['detail_url']!r} (listing_id={lid})"
        if row["category"] not in CATEGORIES:
            return f"invalid category {row['category']!r} (listing_id={lid})"
        for c in NUMERIC_COLUMNS:
            v = row[c].strip()
            if v == "":
                continue
            try:
                f = float(v)
            except ValueError:
                return f"non-numeric value {v!r} in column '{c}' (listing_id={lid})"
            if not math.isfinite(f):
                return f"invalid number {v!r} in column '{c}' (listing_id={lid})"
            if c == "lat" and not -90 <= f <= 90:
                return f"lat out of range: {v} (listing_id={lid})"
            if c == "lon" and not -180 <= f <= 180:
                return f"lon out of range: {v} (listing_id={lid})"
            if c not in ("lat", "lon") and f < 0:
                return f"negative value {v} in column '{c}' (listing_id={lid})"
        ts = row["scraped_at"].strip()
        if ts and not TS_RE.match(ts):
            return f"invalid scraped_at {ts!r} (listing_id={lid})"
        return None

    def _load_archive(self):
        path = self.archive_path
        if not os.path.exists(path) or os.path.getsize(path) == 0:
            return
        reader = None
        try:
            with open(path, newline="", encoding="utf-8-sig") as f:
                reader = csv.DictReader(f, strict=True)
                if reader.fieldnames != ARCHIVE_COLUMNS:
                    raise StorageError(
                        f"Archive schema mismatch in {path}. Expected {ARCHIVE_COLUMNS}, found {reader.fieldnames}"
                    )
                for row in reader:
                    if None in row or any(v is None for v in row.values()):
                        raise StorageError(f"Malformed row at line {reader.line_num} in {path}.")
                    self._archived_fp.add(tuple(row[c] for c in CSV_COLUMNS))
        except (OSError, csv.Error, UnicodeDecodeError) as e:
            where = f" near line {reader.line_num}" if reader is not None else ""
            raise StorageError(f"Could not read {path}{where}: {e}")

    def _load_current(self):
        path = self.path
        if not os.path.exists(path):
            return
        if os.path.getsize(path) == 0:
            raise StorageError(f"{path} is zero-byte. Inspect or delete it manually before running.")

        groups = {}
        bad_count, bad_samples = 0, []
        reader = None
        try:
            with open(path, newline="", encoding="utf-8-sig") as f:
                reader = csv.DictReader(f, strict=True)
                if reader.fieldnames != CSV_COLUMNS:
                    found = reader.fieldnames or []
                    missing = [c for c in CSV_COLUMNS if c not in found]
                    extra = [c for c in found if c not in CSV_COLUMNS]
                    detail = (f"Missing: {missing or 'none'}. Unexpected: {extra or 'none'}."
                              if (missing or extra) else "Same names but a different order.")
                    raise StorageError(
                        f"CSV schema mismatch in {path}: expected {len(CSV_COLUMNS)} columns, found {len(found)}. "
                        f"{detail} Use --output with a new filename if migrating from an older schema."
                    )
                for row in reader:
                    problem = self._row_error(row)
                    if problem:
                        bad_count += 1
                        if len(bad_samples) < 10:
                            bad_samples.append(f"  - line {reader.line_num}: {problem}")
                        continue
                    clean = {c: row[c] for c in CSV_COLUMNS}
                    clean["listing_id"] = clean["listing_id"].strip()
                    groups.setdefault(clean["listing_id"], []).append((reader.line_num, clean))
        except (OSError, csv.Error, UnicodeDecodeError) as e:
            where = f" near line {reader.line_num}" if reader is not None else ""
            raise StorageError(
                f"{path} is corrupt or unreadable{where}: {e}. The file was NOT modified; "
                f"fix or restore it (a '.bak' copy from an earlier run may exist) and run again."
            )
        if bad_count:
            raise StorageError(
                f"CSV integrity check failed for {path}: {bad_count} bad row(s). "
                f"The file was NOT modified; fix or restore it (a '.bak' copy from an earlier run "
                f"may exist) and run again. First problems:\n" + "\n".join(bad_samples)
            )

        archived_rows = 0
        for lid, items in groups.items():
            if len(items) == 1:
                self.rows[lid] = items[0][1]
            else:
                self.rows[lid], _ = self._merge_group(items)
                self.duplicates_merged += 1
                archived_rows += len(items) - 1
        if self.duplicates_merged:
            self.dirty += self.duplicates_merged
            logger.warning(
                f"Found {self.duplicates_merged:,} duplicated listing_id value(s) "
                f"({archived_rows:,} extra row(s)). They are merged into one row each; the removed rows "
                f"are kept in {os.path.basename(self.archive_path)} (nothing is discarded)."
            )
        logger.info(f"Loaded {len(self.rows):,} existing listings from {os.path.basename(path)}.")

    def _merge_group(self, items):
        order = sorted(range(len(items)), key=lambda i: (items[i][1]["scraped_at"], i), reverse=True)
        primary = dict(items[order[0]][1])
        queued = 0
        stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        for j in order[1:]:
            line_no, row = items[j]
            for c in CSV_COLUMNS:
                if primary[c] == "" and row[c] != "":
                    primary[c] = row[c]
            fp = tuple(row[c] for c in CSV_COLUMNS)
            if fp not in self._archived_fp:
                self._archived_fp.add(fp)
                self.pending_archive.append({**row, "archived_at": stamp, "source_line": str(line_no)})
                queued += 1
        return primary, queued

    def _ensure_history_file(self):
        if os.path.exists(self.history_path) and os.path.getsize(self.history_path) > 0:
            return
        os.makedirs(os.path.dirname(os.path.abspath(self.history_path)) or ".", exist_ok=True)
        with open(self.history_path, "w", newline="", encoding="utf-8-sig") as f:
            csv.writer(f).writerow(HISTORY_COLUMNS)
            f.flush()
            os.fsync(f.fileno())

    @staticmethod
    def _history_row_error(fields):
        if len(fields) != len(HISTORY_COLUMNS):
            return f"expected {len(HISTORY_COLUMNS)} fields, found {len(fields)}"
        rec = dict(zip(HISTORY_COLUMNS, fields))
        if not rec["listing_id"].strip():
            return "missing listing_id"
        if rec["field_changed"] not in TRACKED_FIELDS:
            return f"unknown field_changed {rec['field_changed']!r}"
        for k in ("old_value", "new_value"):
            try:
                v = float(rec[k])
            except ValueError:
                return f"non-numeric {k} {rec[k]!r}"
            if not math.isfinite(v):
                return f"invalid {k} {rec[k]!r}"
        if not TS_RE.match(rec["detected_at"]):
            return f"invalid detected_at {rec['detected_at']!r}"
        return None

    def _load_history(self):
        try:
            self._ensure_history_file()
            with open(self.history_path, "rb") as f:
                lines = f.read().splitlines(keepends=True)
        except OSError as e:
            raise StorageError(f"Could not read/create {self.history_path}: {e}")

        try:
            header = next(csv.reader([lines[0].decode("utf-8-sig").rstrip("\r\n")]))
        except (IndexError, StopIteration, UnicodeDecodeError, csv.Error):
            header = None
        if header != HISTORY_COLUMNS:
            raise StorageError(
                f"History schema mismatch in {self.history_path}. Expected {HISTORY_COLUMNS}, found {header}"
            )

        last_idx = max((i for i in range(1, len(lines)) if lines[i].strip()), default=None)
        errors, n = [], 0
        for i in range(1, len(lines)):
            if not lines[i].strip():
                continue
            try:
                fields = next(csv.reader([lines[i].decode("utf-8").rstrip("\r\n")], strict=True))
                err = self._history_row_error(fields)
            except (UnicodeDecodeError, csv.Error, StopIteration) as e:
                fields, err = None, f"unreadable record ({e})"
            if err:
                if i != last_idx and len(errors) < 10:
                    errors.append(f"  - line {i + 1}: {err}")
                elif i != last_idx:
                    errors.append("  - ...")
                continue
            self.last_change[(fields[0], fields[2])] = (num_str(fields[3]), num_str(fields[4]))
            n += 1
        if errors:
            raise StorageError(
                f"History integrity check failed for {self.history_path}. The file was NOT modified; "
                f"fix or restore it and run again. Problems:\n" + "\n".join(errors[:11])
            )
        try:
            self._repair_history_tail()
        except OSError as e:
            raise StorageError(f"Could not verify the end of {self.history_path}: {e}")
        logger.info(f"Loaded {n:,} history records from {os.path.basename(self.history_path)}.")

    def _repair_history_tail(self):
        path = self.history_path
        size = os.path.getsize(path)
        with open(path, "rb") as f:
            start = max(0, size - 8192)
            f.seek(start)
            tail = f.read()
        lines = tail.splitlines(keepends=True)
        if start > 0:
            lines = lines[1:]
        if not lines:
            raise StorageError(f"The last record of {path} is unreadable (too long); inspect the file manually.")
        last = lines[-1]
        terminated = last.endswith(b"\n")

        if not last.strip():
            if terminated:
                return
            err = "partial blank line"
        else:
            try:
                fields = next(csv.reader([last.decode("utf-8-sig").rstrip("\r\n")], strict=True))
                err = None if fields == HISTORY_COLUMNS else self._history_row_error(fields)
            except (UnicodeDecodeError, csv.Error, StopIteration) as e:
                err = f"unreadable ({e})"

        if err is None:
            if not terminated:
                with open(path, "ab") as f:
                    f.write(b"\n" if last.endswith(b"\r") else b"\r\n")
                    f.flush()
                    os.fsync(f.fileno())
            return

        offset = size - len(last)
        sidecar = f"{path}.torn_{datetime.now().strftime('%Y%m%d_%H%M%S')}.bin"
        with open(sidecar, "wb") as f:
            f.write(last)
            f.flush()
            os.fsync(f.fileno())
        with open(path, "r+b") as f:
            f.truncate(offset)
            f.flush()
            os.fsync(f.fileno())
        logger.warning(
            f"Last record of {os.path.basename(path)} was incomplete ({err}); "
            f"fragment saved to {os.path.basename(sidecar)} and removed from the history file."
        )

    def upsert(self, parsed):
        lid = parsed["listing_id"]
        new_row = {c: cell(parsed.get(c)) for c in CSV_COLUMNS}
        old = self.rows.get(lid)

        if old is None:
            self.rows[lid] = new_row
            self.dirty += 1
            return "new", []

        changes = []
        for field in TRACKED_FIELDS:
            o, n = num_str(old.get(field)), num_str(parsed.get(field))
            if o and n and o != n:
                changes.append((field, o, n))

        merged = {c: (new_row[c] if new_row[c] != "" else old.get(c, "")) for c in CSV_COLUMNS}

        content_changed = any(
            c != "scraped_at" and not same_value(merged[c], old.get(c, ""))
            for c in CSV_COLUMNS
        )
        if not content_changed:
            return "same", []

        for field, o, n in changes:
            if self.last_change.get((lid, field)) == (o, n):
                logger.info(f"Change already recorded in history ({lid} {field}: {o} -> {n}); not duplicating.")
                continue
            self.pending_history.append({
                "listing_id": lid,
                "category": merged.get("category", ""),
                "field_changed": field,
                "old_value": o,
                "new_value": n,
                "price_currency": merged.get("price_currency", ""),
                "detected_at": parsed["scraped_at"],
            })
            self.last_change[(lid, field)] = (o, n)
            self.history_recorded += 1

        self.rows[lid] = merged
        self.dirty += 1
        return ("updated" if changes else "same"), changes

    def maybe_flush(self):
        if self.dirty >= self._threshold:
            ok = self.flush()
            self._threshold = FLUSH_BATCH if ok else self.dirty + FLUSH_BATCH

    def flush(self):
        if self.dirty == 0 and not self.pending_history and not self.pending_archive:
            return True
        if self.pending_history and not self._append_history():
            return False
        if self.pending_archive and not self._write_archive():
            return False
        if self.dirty and not self._write_current():
            return False
        return True

    def _append_history(self):
        size_before = None
        try:
            self._ensure_history_file()
            self._repair_history_tail()
            size_before = os.path.getsize(self.history_path)
            with open(self.history_path, "a", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=HISTORY_COLUMNS, quoting=csv.QUOTE_MINIMAL)
                writer.writerows(self.pending_history)
                f.flush()
                os.fsync(f.fileno())
            self.pending_history = []
            return True
        except Exception as e:
            logger.error(f"Failed to append to {self.history_path}: {e} (kept in memory; will retry)")
            if size_before is not None:
                try:
                    os.truncate(self.history_path, size_before)
                except Exception:
                    pass
            return False

    def _write_archive(self):
        tmp = None
        try:
            dir_name = os.path.dirname(os.path.abspath(self.archive_path)) or "."
            os.makedirs(dir_name, exist_ok=True)
            fd, tmp = tempfile.mkstemp(dir=dir_name, suffix=".tmp")
            os.close(fd)
            exists = os.path.exists(self.archive_path) and os.path.getsize(self.archive_path) > 0
            if exists:
                shutil.copyfile(self.archive_path, tmp)
                with open(tmp, "rb") as f:
                    f.seek(-1, os.SEEK_END)
                    needs_newline = f.read(1) not in (b"\n", b"\r")
                f = open(tmp, "a", newline="", encoding="utf-8")
                if needs_newline:
                    f.write("\r\n")
                writer = csv.DictWriter(f, fieldnames=ARCHIVE_COLUMNS, quoting=csv.QUOTE_MINIMAL)
            else:
                f = open(tmp, "w", newline="", encoding="utf-8-sig")
                writer = csv.DictWriter(f, fieldnames=ARCHIVE_COLUMNS, quoting=csv.QUOTE_MINIMAL)
                writer.writeheader()
            with f:
                writer.writerows(self.pending_archive)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self.archive_path)
            tmp = None
            self.pending_archive = []
            return True
        except Exception as e:
            logger.error(f"Failed to write {self.archive_path}: {e} (kept in memory; will retry)")
            if tmp and os.path.exists(tmp):
                try:
                    os.remove(tmp)
                except OSError:
                    pass
            return False

    def _write_current(self):
        tmp = None
        try:
            dir_name = os.path.dirname(os.path.abspath(self.path)) or "."
            os.makedirs(dir_name, exist_ok=True)

            if not self._backup_done:
                self._backup_done = True
                if os.path.exists(self.path) and os.path.getsize(self.path) > 0:
                    try:
                        shutil.copy2(self.path, self.path + ".bak")
                    except OSError as e:
                        logger.warning(f"Could not create {self.path}.bak: {e}")

            fd, tmp = tempfile.mkstemp(dir=dir_name, suffix=".tmp")
            with os.fdopen(fd, "w", newline="", encoding="utf-8-sig") as f:
                writer = csv.DictWriter(f, fieldnames=CSV_COLUMNS, quoting=csv.QUOTE_MINIMAL)
                writer.writeheader()
                writer.writerows(self.rows.values())
                f.flush()
                os.fsync(f.fileno())
            if os.path.exists(self.path):
                try:
                    shutil.copymode(self.path, tmp)
                except OSError:
                    pass
            os.replace(tmp, self.path)
            tmp = None
            self.dirty = 0
            return True
        except Exception as e:
            logger.error(f"Failed to save {self.path}: {e} (data is kept in memory; will retry)")
            if tmp and os.path.exists(tmp):
                try:
                    os.remove(tmp)
                except OSError:
                    pass
            return False

    def emergency_dump(self):
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        if self.dirty:
            backup = f"{self.path}.backup_{stamp}.csv"
            try:
                with open(backup, "w", newline="", encoding="utf-8-sig") as f:
                    writer = csv.DictWriter(f, fieldnames=CSV_COLUMNS)
                    writer.writeheader()
                    writer.writerows(self.rows.values())
                logger.error(f"[BACKUP] Could not write main CSV. Full dataset saved to: {os.path.abspath(backup)}")
            except Exception as e:
                logger.error(f"[CRITICAL] Emergency backup failed: {e}")
        if self.pending_archive:
            abackup = f"{self.archive_path}.pending_{stamp}.csv"
            try:
                with open(abackup, "w", newline="", encoding="utf-8-sig") as f:
                    writer = csv.DictWriter(f, fieldnames=ARCHIVE_COLUMNS)
                    writer.writeheader()
                    writer.writerows(self.pending_archive)
                logger.error(f"[BACKUP] Unsaved duplicate rows written to: {os.path.abspath(abackup)}")
            except Exception as e:
                logger.error(f"[CRITICAL] Archive emergency backup failed: {e}")
        if self.pending_history:
            hbackup = f"{self.history_path}.pending_{stamp}.csv"
            try:
                with open(hbackup, "w", newline="", encoding="utf-8-sig") as f:
                    writer = csv.DictWriter(f, fieldnames=HISTORY_COLUMNS)
                    writer.writeheader()
                    writer.writerows(self.pending_history)
                logger.error(f"[BACKUP] Unsaved history rows written to: {os.path.abspath(hbackup)} (append them manually)")
            except Exception as e:
                logger.error(f"[CRITICAL] History emergency backup failed: {e}")

# ---------------------------------------------------------------------------
# Network
# ---------------------------------------------------------------------------

def create_session():
    session = requests.Session(impersonate="chrome120")
    session.headers.update(HEADERS)
    return session


def polite_sleep(delay):
    if delay > 0:
        time.sleep(delay + random.uniform(0, min(1.0, delay * 0.5)))


def parse_retry_after(header_value):
    if not header_value:
        return None
    header_value = header_value.strip()
    if header_value.isdigit():
        return min(int(header_value), MAX_RETRY_AFTER_SECONDS)
    try:
        dt = parsedate_to_datetime(header_value)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        delta = (dt - datetime.now(timezone.utc)).total_seconds()
        return min(max(1, int(delta)), MAX_RETRY_AFTER_SECONDS)
    except Exception:
        return None


def fetch_page(session, url, stats, retries=MAX_RETRIES):
    blocked_once = False
    for attempt in range(1, retries + 1):
        try:
            resp = session.get(url, timeout=30)
            code = resp.status_code

            if code == 200:
                return resp.text, 200
            if code == 404:
                logger.info(f"[HTTP 404] Not found: {url}")
                return None, 404
            if code == 403:
                stats.http_errors += 1
                if not blocked_once:
                    blocked_once = True
                    wait = BLOCK_COOLDOWN_SECONDS + random.uniform(0, 10)
                    logger.warning(f"[BLOCKED?] HTTP 403 on {url}. One cooldown retry in {round(wait)}s...")
                    time.sleep(wait)
                    continue
                logger.error(f"[BLOCKED] HTTP 403 persists on {url}.")
                return None, 403
            if code == 429:
                stats.http_errors += 1
                parsed_wait = parse_retry_after(resp.headers.get("Retry-After"))
                wait = parsed_wait if parsed_wait else min(60, (2 ** attempt) + random.uniform(1, 3))
                logger.warning(f"[RATE-LIMITED] 429 on {url}. Backing off {round(wait, 1)}s...")
                if attempt < retries:
                    time.sleep(wait)
            elif code in (500, 502, 503, 504):
                stats.http_errors += 1
                wait = (2 ** attempt) + random.uniform(0.5, 2.0)
                logger.warning(f"[SERVER ERROR {code}] on {url}. Retrying in {round(wait, 1)}s...")
                if attempt < retries:
                    time.sleep(wait)
            else:
                logger.warning(f"[HTTP {code}] Unexpected status for {url}")
                stats.http_errors += 1
                return None, code
        except requests.exceptions.Timeout:
            stats.http_errors += 1
            logger.warning(f"[TIMEOUT] Attempt {attempt}/{retries} for {url}")
            if attempt < retries:
                time.sleep((2 ** attempt) + random.uniform(0, 1))
        except Exception as e:
            stats.http_errors += 1
            logger.warning(f"[REQUEST ERROR] Attempt {attempt}/{retries} for {url}: {e}")
            if attempt < retries:
                time.sleep((2 ** attempt) + random.uniform(0, 1))

    logger.error(f"[FATAL HTTP] Max retries reached for {url}")
    return None, 0


def extract_next_data(html_text):
    if not html_text:
        return None
    soup = BeautifulSoup(html_text, "html.parser")
    script = soup.find("script", id="__NEXT_DATA__")
    if not script or not script.string:
        logger.warning("Missing <script id='__NEXT_DATA__'> in HTML response.")
        return None
    try:
        return json.loads(script.string)
    except json.JSONDecodeError as e:
        logger.error(f"JSON decode error parsing __NEXT_DATA__: {e}")
        return None

# ---------------------------------------------------------------------------
# Scraper engine (direct, no price splitting)
# ---------------------------------------------------------------------------

def scrape_search_page(session, url, stats):
    empty = ([], 0, 0, 0, 0)
    html, code = fetch_page(session, url, stats)
    if code == 404:
        return ("404",) + empty
    if code == 403:
        return ("403",) + empty
    if not html:
        return ("ERROR",) + empty

    data = extract_next_data(html)
    if not isinstance(data, dict):
        return ("PARSE_ERROR",) + empty

    try:
        search_result = data["props"]["pageProps"]["searchResult"]
    except (KeyError, TypeError):
        logger.warning(f"Missing props.pageProps.searchResult for {url}")
        return ("PARSE_ERROR",) + empty
    if not isinstance(search_result, dict):
        return ("PARSE_ERROR",) + empty

    raw_items = search_result.get("listings")
    meta = search_result.get("meta")
    if not isinstance(raw_items, list) or not isinstance(meta, dict):
        logger.warning(f"Malformed 'listings' or 'meta' for {url}")
        return ("PARSE_ERROR",) + empty

    current_page = meta.get("page")
    total_pages = meta.get("page_count")
    total_count = meta.get("total_count")
    ints = (current_page, total_pages, total_count)
    if not all(isinstance(v, int) and not isinstance(v, bool) for v in ints):
        logger.warning(f"Invalid pagination metadata types for {url}")
        return ("PARSE_ERROR",) + empty
    if total_count == 0 or total_pages == 0:
        return "EMPTY", [], current_page if current_page >= 1 else 0, 0, 0, 0
    if current_page < 1 or total_pages < 1 or total_count < 0:
        logger.warning(f"Out-of-range pagination values for {url}")
        return ("PARSE_ERROR",) + empty

    properties = []
    for item in raw_items:
        if isinstance(item, dict) and item.get("listing_type") == LISTING_TYPE:
            p = item.get("property")
            if isinstance(p, dict):
                properties.append(p)
            else:
                logger.warning("Property item without a valid property dictionary.")

    return "OK", properties, current_page, total_pages, total_count, len(raw_items)


def process_page_items(props, category, store, stats, page, curr_p, total_p, target_date):
    new_c = same_c = upd_c = fail_c = skip_c = 0
    for prop in props:
        stats.discovered += 1
        parsed = parse_listing(prop, category)
        if not parsed:
            stats.failed += 1
            fail_c += 1
            continue

        if not matches_target_day(parsed.get("listed_date"), target_date):
            stats.skipped_other_date += 1
            skip_c += 1
            continue

        result, changes = store.upsert(parsed)
        if result == "new":
            stats.extracted += 1
            new_c += 1
            if parsed["category"] == "buy":
                stats.sale_count += 1
            else:
                stats.rent_count += 1
        elif result == "updated":
            stats.updated += 1
            upd_c += 1
            desc = ", ".join(f"{fld}: {o} -> {n}" for fld, o, n in changes)
            logger.info(f"Updated listing {parsed['listing_id']} ({desc})")
        else:
            stats.unchanged += 1
            same_c += 1

    logger.info(
        f"     Page {page:>3} ({curr_p}/{total_p}): +{new_c} new | {same_c} unchanged | "
        f"{upd_c} updated | {skip_c} other-day | {fail_c} failed"
    )
    store.maybe_flush()
    return new_c, upd_c


def scrape_url_pages(session, category, search_path, label, store, stats, max_pages, delay, target_date, first_page_res=None):
    page = 1
    failures = 0
    empty_pages = 0

    while True:
        if page == 1 and first_page_res is not None:
            res = first_page_res
            first_page_res = None
        else:
            sep = "&" if "?" in search_path else "?"
            url = f"{BASE_URL}{search_path}" if page == 1 else f"{BASE_URL}{search_path}{sep}page={page}"
            res = scrape_search_page(session, url, stats)

        status, props, curr_p, total_p, total_cnt, raw_count = res

        if status == "403":
            logger.error(f"Access blocked (403) on {label}. Stopping.")
            return "blocked"

        if status in ("404", "EMPTY"):
            if page == 1:
                logger.info(f"     0 listings ({status}) for {label}.")
                return "empty"
            logger.info(f"     Reached boundary ({status}) at page {page} for {label}.")
            break

        if status != "OK":
            failures += 1
            logger.warning(f"{status} on page {page} for {label}. Failure {failures}/{MAX_CONSECUTIVE_FAILURES}")
            if failures >= MAX_CONSECUTIVE_FAILURES:
                logger.error("Max consecutive failures reached. Aborting this target.")
                break
            polite_sleep(delay)
            continue
        failures = 0

        if page > 1 and curr_p < page:
            logger.info(f"     Pagination ended at page {curr_p} for {label}.")
            break

        if page == 1:
            logger.info(f"     [{label}] Available: {total_cnt:,} listings across {total_p:,} pages")

        new_c, upd_c = process_page_items(props, category, store, stats, page, curr_p, total_p, target_date)

        if new_c == 0 and upd_c == 0:
            empty_pages += 1
            if empty_pages >= EMPTY_PAGES_THRESHOLD:
                logger.info(
                    f"     {EMPTY_PAGES_THRESHOLD} consecutive pages with 0 new/updated listings. Skipping rest of {label}."
                )
                break
        else:
            empty_pages = 0

        if raw_count == 0 or page >= total_p or (max_pages and page >= max_pages):
            break

        page += 1
        polite_sleep(delay)

    return "ok"


def scrape_category(session, category, city, store, stats, max_pages, delay, target_date):
    logger.info(f"  -> Scraping: {category} in {city.upper()}")
    combined_path = URL_TEMPLATES[category].format(city=city)

    probe_res = None
    for attempt in range(MAX_CONSECUTIVE_FAILURES):
        probe_res = scrape_search_page(session, BASE_URL + combined_path, stats)
        if probe_res[0] in ("OK", "EMPTY", "404", "403"):
            break
        logger.warning(f"{probe_res[0]} probing {city} ({category}) attempt {attempt + 1}/{MAX_CONSECUTIVE_FAILURES}")
        polite_sleep(delay)

    status, _, _, total_p, total_cnt, _ = probe_res
    if status == "403":
        return "blocked"
    if status in ("404", "EMPTY"):
        logger.info(f"     No {category} listings available ({status}) in {city}.")
        return "ok"

    if status == "OK" and total_p <= PAGE_CAP:
        return scrape_url_pages(
            session, category, combined_path, f"{city} ({category}, all types)",
            store, stats, max_pages, delay, target_date, first_page_res=probe_res,
        )

    if status == "OK":
        logger.info(
            f"     Total in {city} ({category}): {total_cnt:,} listings across {total_p:,} pages "
            f"(iterating {len(TYPE_SLUGS_BY_CATEGORY[category])} property types directly, no price split)..."
        )

    for type_slug in TYPE_SLUGS_BY_CATEGORY[category]:
        type_path = f"/en/{category}/{city}/{type_slug}"
        type_name = type_slug.replace("-for-sale.html", "").replace("-for-rent.html", "")
        type_label = f"{city}/{type_name}"

        t_res = None
        for attempt in range(MAX_CONSECUTIVE_FAILURES):
            t_res = scrape_search_page(session, BASE_URL + type_path, stats)
            if t_res[0] in ("OK", "EMPTY", "404", "403"):
                break
            logger.warning(f"{t_res[0]} probing {type_label} attempt {attempt + 1}/{MAX_CONSECUTIVE_FAILURES}")
            polite_sleep(delay)

        t_status, *_ = t_res
        if t_status == "403":
            return "blocked"
        if t_status in ("404", "EMPTY"):
            polite_sleep(min(0.4, delay))
            continue
        if t_status != "OK":
            logger.error(f"Skipping {type_label} after repeated probe failures.")
            continue

        outcome = scrape_url_pages(
            session, category, type_path, type_label,
            store, stats, max_pages, delay, target_date, first_page_res=t_res,
        )
        if outcome == "blocked":
            return "blocked"

        store.flush()
        polite_sleep(min(0.5, delay))

    return "ok"


def run_inspect(session, locations, stats):
    city = locations[0]
    url = BASE_URL + URL_TEMPLATES["buy"].format(city=city)
    status, props, *_ = scrape_search_page(session, url, stats)
    if status != "OK" or not props:
        logger.error(f"[INSPECT] Could not read a search page ({status}): {url}")
        return 1

    rows = [r for r in (parse_listing(p, "buy") for p in props) if r]
    if not rows:
        logger.error("[INSPECT] No listing could be parsed (missing id or url).")
        return 1

    sample_path = os.path.join(WORK_DIR, "inspect_sample.json")
    with open(sample_path, "w", encoding="utf-8") as f:
        json.dump(props[0], f, ensure_ascii=False, indent=2)

    print(f"\nInspected {len(rows)} of {len(props)} listings from {url}\n")
    print(f"{'column':22s} {'filled':>8s}   first value")
    print("-" * 70)
    empty_cols = []
    for c in CSV_COLUMNS:
        filled = sum(1 for r in rows if cell(r.get(c)) != "")
        sample = next((cell(r.get(c)) for r in rows if cell(r.get(c)) != ""), "")
        print(f"{c:22s} {filled:>3}/{len(rows):<4}   {sample[:60]}")
        if filled == 0:
            empty_cols.append(c)
    print("-" * 70)
    if empty_cols:
        print("Always empty on this page: " + ", ".join(empty_cols))
    print(f"Raw first listing saved to {sample_path}")
    return 0

# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def parse_args():
    p = argparse.ArgumentParser(description="Property Finder Egypt - Direct Properties Scraper")
    p.add_argument("--pages", "-p", type=str, default="all",
                   help="Max pages per category/type per location (integer or 'all')")
    p.add_argument("--delay", "-d", type=float, default=DEFAULT_DELAY, help="Base delay between requests (seconds)")
    p.add_argument("--cities", "-c", type=str, default=None,
                   help="Comma-separated location slugs overriding the default list, e.g. cairo,giza")
    p.add_argument("--output", "-o", type=str, default=DEFAULT_CSV, help="Output CSV path")
    p.add_argument("--target-date", "--date", type=str, default="today",
                   help="Keep ONLY listings from a single day YYYY-MM-DD (default: 'today' in UTC; use 'all' to disable)")
    p.add_argument("--inspect", action="store_true",
                   help="Fetch one search page, show which of the 47 columns get filled, then exit")
    args, _ = p.parse_known_args()
    return args


def main():
    args = parse_args()

    if args.delay < 0:
        logger.error("Delay cannot be negative.")
        return 1

    target_date = None
    td_arg = str(args.target_date).strip().lower()
    if td_arg in ("today", "now"):
        target_date = datetime.now(timezone.utc).date()
    elif td_arg not in ("", "none", "all", "false"):
        try:
            target_date = date.fromisoformat(str(args.target_date).strip())
        except ValueError:
            logger.error(f"Invalid --target-date '{args.target_date}'. Use YYYY-MM-DD, 'today', or 'all'.")
            return 1

    max_pages = None
    pages_arg = str(args.pages).strip().lower()
    if pages_arg not in ("all", "none"):
        try:
            max_pages = int(pages_arg)
        except ValueError:
            logger.error(f"Invalid --pages '{args.pages}'. Use an integer or 'all'.")
            return 1
        if max_pages < 1:
            logger.error("--pages must be at least 1.")
            return 1

    if args.cities:
        locations = [c.strip().lower() for c in args.cities.split(",") if c.strip()]
        if not locations:
            logger.error("--cities was given but empty.")
            return 1
    else:
        locations = DEFAULT_LOCATIONS

    if args.inspect:
        session = create_session()
        try:
            return run_inspect(session, locations, Stats())
        finally:
            session.close()

    logger.info("=" * 60)
    logger.info("  Property Finder Egypt - Direct Properties Scraper (47-col)")
    logger.info(f"  Volume Dir: {VOLUME_DIR}")
    if target_date:
        logger.info(f"  Single-day mode: ONLY listings on {target_date.isoformat()}")
    logger.info("=" * 60)

    out_dir = os.path.dirname(os.path.abspath(args.output)) or WORK_DIR
    os.makedirs(out_dir, exist_ok=True)
    sync_from_volume(VOLUME_DIR, out_dir)

    history_path = os.path.join(out_dir, HISTORY_FILENAME)
    store = Store(args.output, history_path)
    try:
        store.load()
    except StorageError as e:
        logger.error(f"[FATAL] {e}")
        return 1

    stats = Stats()
    session = create_session()
    exit_code = 0

    try:
        logger.info("Verifying website accessibility...")
        probe, code = fetch_page(session, BASE_URL + "/en/", stats)
        if code == 403:
            logger.error("[FATAL] Access denied (403) during accessibility check.")
            exit_code = 2
        elif not probe:
            logger.error("[FATAL] Could not connect to propertyfinder.eg. Check your network.")
            exit_code = 1
        else:
            for city in locations:
                logger.info("*" * 60)
                logger.info(f"  TARGET: {city.upper()}")
                logger.info("*" * 60)
                blocked = False
                for category in CATEGORIES:
                    outcome = scrape_category(
                        session, category, city, store, stats, max_pages, args.delay, target_date
                    )
                    store.flush()
                    if outcome == "blocked":
                        blocked = True
                        break
                sync_to_volume(out_dir, VOLUME_DIR)
                if blocked:
                    exit_code = 2
                    break
    except KeyboardInterrupt:
        logger.warning("[INTERRUPTED] Ctrl+C received. Saving progress...")
        exit_code = 130
    except Exception as e:
        logger.exception(f"[FATAL EXCEPTION] {e}")
        exit_code = 1
    finally:
        session.close()
        logger.info("HTTP session closed.")
        if not store.flush():
            store.emergency_dump()
        stats.report(args.output, history_path, store.history_recorded)
        sync_to_volume(out_dir, VOLUME_DIR)

    return exit_code


if __name__ == "__main__":
    _code = main()
    if _code != 0:
        if "ipykernel" in sys.modules:
            raise RuntimeError(f"Scraper exited with code {_code}")
        sys.exit(_code)