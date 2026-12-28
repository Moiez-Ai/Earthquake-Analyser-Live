"""
All the cleaning rules from the proposal live in this file. It does not touch
RabbitMQ or Postgres, so it can be tested on its own (see tests/).
"""
import csv
import io
import json
import math
from datetime import datetime, timezone

# Rough box around Pakistan. It is not the real border, just good enough
# to decide if an event is "near Pakistan".
PK_LAT_MIN, PK_LAT_MAX = 23.5, 37.2
PK_LON_MIN, PK_LON_MAX = 60.8, 77.9

CSV_COLUMNS = ("event_id", "event_time", "magnitude", "depth_km", "place", "lat", "lon")


# ---- small converters ---------------------------------------------------
def to_number(value):
    """Return a float, or None if the value is missing or not a real number."""
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if math.isnan(number) or math.isinf(number):
        return None
    return number


def parse_time(value):
    """
    USGS gives epoch milliseconds (a number), EMSC and the CSV give ISO text.
    Both become a timezone aware UTC datetime. Returns None if it can't be read.
    """
    if value is None or isinstance(value, bool) or value == "":
        return None

    if isinstance(value, (int, float)):
        try:
            return datetime.fromtimestamp(value / 1000, tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None

    text = str(value).strip().replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)  # no zone given, assume UTC
    return parsed.astimezone(timezone.utc)


def clean_text(value):
    """Trim the place text and squash repeated spaces."""
    if value is None:
        return None
    text = " ".join(str(value).split())
    return text or None


# ---- derived fields -----------------------------------------------------
def severity_for(magnitude):
    if magnitude < 3:
        return "micro"
    if magnitude < 4:
        return "minor"
    if magnitude < 5:
        return "light"
    if magnitude < 6:
        return "moderate"
    if magnitude < 7:
        return "strong"
    return "major"


def depth_class_for(depth_km):
    if depth_km is None:
        return None
    if depth_km < 70:
        return "shallow"
    if depth_km <= 300:
        return "intermediate"
    return "deep"


def is_near_pakistan(lat, lon):
    return PK_LAT_MIN <= lat <= PK_LAT_MAX and PK_LON_MIN <= lon <= PK_LON_MAX


def alert_for(magnitude, near_pakistan, place, severity):
    """5.0 and up always alerts. Near Pakistan the limit is 4.0."""
    if magnitude >= 5.0:
        level = "high"
    elif near_pakistan and magnitude >= 4.0:
        level = "watch"
    else:
        return None

    message = f"M{magnitude:.1f} {severity} earthquake, {place or 'unknown location'}"
    if near_pakistan:
        message += " (near Pakistan)"
    return {"level": level, "message": message}


# ---- one row -------------------------------------------------------------
def build_row(source, event_id, time_value, magnitude, depth, place, lat, lon):
    """
    Validate one earthquake and put it in the common layout.
    Returns None when the row is bad (it is then counted as rejected).
    """
    event_id = str(event_id).strip() if event_id is not None else ""
    event_time = parse_time(time_value)
    mag = to_number(magnitude)
    lat = to_number(lat)
    lon = to_number(lon)

    if not event_id or event_time is None or mag is None or lat is None or lon is None:
        return None
    if not (-90 <= lat <= 90) or not (-180 <= lon <= 180):
        return None

    depth = to_number(depth)
    depth_km = abs(depth) if depth is not None else None  # always stored as a positive number

    place = clean_text(place)
    near = is_near_pakistan(lat, lon)
    severity = severity_for(mag)

    return {
        "source": source,
        "event_id": event_id,
        "event_time": event_time,
        "magnitude": mag,
        "depth_km": depth_km,
        "depth_class": depth_class_for(depth_km),
        "place": place,
        "lat": lat,
        "lon": lon,
        "severity": severity,
        "near_pakistan": near,
        "alert": alert_for(mag, near, place, severity),
    }


# ---- one parser per source ----------------------------------------------
def _features(raw):
    data = json.loads(raw)
    if not isinstance(data, dict) or not isinstance(data.get("features"), list):
        raise ValueError("response has no 'features' list")
    return data["features"]


def _coords(feature):
    geometry = feature.get("geometry") or {}
    coords = geometry.get("coordinates") or []
    return list(coords) + [None] * (3 - len(coords))  # always 3 items: lon, lat, depth


def parse_usgs(raw):
    rows, rejected = [], 0
    for feature in _features(raw):
        if not isinstance(feature, dict):
            rejected += 1
            continue
        props = feature.get("properties") or {}
        lon, lat, depth = _coords(feature)[:3]
        row = build_row(
            "usgs", feature.get("id"), props.get("time"), props.get("mag"),
            depth, props.get("place"), lat, lon,
        )
        if row is None:
            rejected += 1
        else:
            rows.append(row)
    return rows, rejected


def parse_emsc(raw):
    rows, rejected = [], 0
    for feature in _features(raw):
        if not isinstance(feature, dict):
            rejected += 1
            continue
        props = feature.get("properties") or {}
        lon, lat, depth = _coords(feature)[:3]

        # the properties hold lat/lon/depth, the geometry is only a fallback
        row = build_row(
            "emsc",
            props.get("unid") or feature.get("id"),
            props.get("time"),
            props.get("mag"),
            props.get("depth") if props.get("depth") is not None else depth,
            props.get("flynn_region"),
            props.get("lat") if props.get("lat") is not None else lat,
            props.get("lon") if props.get("lon") is not None else lon,
        )
        if row is None:
            rejected += 1
        else:
            rows.append(row)
    return rows, rejected


def parse_csv(raw):
    text = raw.decode("utf-8-sig")  # utf-8-sig also removes the BOM that Excel adds
    reader = csv.DictReader(io.StringIO(text))
    if not reader.fieldnames:
        raise ValueError("csv file is empty")

    reader.fieldnames = [name.strip().lower() for name in reader.fieldnames]
    missing = [col for col in CSV_COLUMNS if col not in reader.fieldnames]
    if missing:
        # the whole file is unusable, so this is a failure of the batch, not a bad row
        raise ValueError("csv is missing columns: " + ", ".join(missing))

    rows, rejected = [], 0
    for line in reader:
        row = build_row(
            "manual", line.get("event_id"), line.get("event_time"), line.get("magnitude"),
            line.get("depth_km"), line.get("place"), line.get("lat"), line.get("lon"),
        )
        if row is None:
            rejected += 1
        else:
            rows.append(row)
    return rows, rejected


PARSERS = {"usgs": parse_usgs, "emsc": parse_emsc, "manual": parse_csv}


def dedupe_rows(rows):
    """If an event shows up twice in one batch, keep the last one."""
    latest = {}
    for row in rows:
        latest[(row["source"], row["event_id"])] = row
    return list(latest.values())
