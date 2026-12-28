"""
Run from the worker folder:   python -m unittest discover -s tests -v
Uses the sample responses from the proposal.
"""
import json
import os
import sys
import unittest
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import transform  # noqa: E402

USGS_SAMPLE = json.dumps({
    "features": [{
        "id": "us7000abcd",
        "properties": {"mag": 4.6, "place": "45 km NW of Gilgit, Pakistan",
                       "time": 1796520000000, "updated": 1796520900000},
        "geometry": {"coordinates": [74.0, 36.2, 33.1]},
    }]
}).encode()

EMSC_SAMPLE = json.dumps({
    "features": [{
        "id": "20261206_0000011",
        "properties": {"unid": "20261206_0000011", "time": "2026-12-06T01:20:00.0Z",
                       "lat": 36.19, "lon": 74.01, "depth": 33.0, "mag": 4.5,
                       "flynn_region": "NORTHERN PAKISTAN"},
    }]
}).encode()

CSV_SAMPLE = (
    "event_id,event_time,magnitude,depth_km,place,lat,lon\n"
    "fld-001,2026-12-06T02:10:00Z,3.8,15,Near Quetta (field report),30.18,66.99\n"
    "fld-002,2026-12-06T02:25:00Z,4.4,60,Hindu Kush region,36.50,70.80\n"
    "fld-003,2026-12-06T02:40:00Z,5.2,10,Near Muzaffarabad,34.37,73.47\n"
).encode()


class SeverityAndDepth(unittest.TestCase):
    def test_severity_borders(self):
        cases = [(2.9, "micro"), (3.0, "minor"), (3.9, "minor"), (4.0, "light"),
                 (4.9, "light"), (5.0, "moderate"), (5.9, "moderate"), (6.0, "strong"),
                 (6.9, "strong"), (7.0, "major"), (8.8, "major")]
        for magnitude, expected in cases:
            self.assertEqual(transform.severity_for(magnitude), expected, magnitude)

    def test_depth_class_borders(self):
        self.assertEqual(transform.depth_class_for(10), "shallow")
        self.assertEqual(transform.depth_class_for(69.9), "shallow")
        self.assertEqual(transform.depth_class_for(70), "intermediate")
        self.assertEqual(transform.depth_class_for(300), "intermediate")
        self.assertEqual(transform.depth_class_for(300.1), "deep")
        self.assertIsNone(transform.depth_class_for(None))


class Alerts(unittest.TestCase):
    def test_big_quake_anywhere(self):
        alert = transform.alert_for(5.0, False, "Chile", "moderate")
        self.assertEqual(alert["level"], "high")

    def test_near_pakistan_lower_limit(self):
        self.assertEqual(transform.alert_for(4.0, True, "x", "light")["level"], "watch")
        self.assertIsNone(transform.alert_for(3.9, True, "x", "minor"))

    def test_medium_quake_far_away_has_no_alert(self):
        self.assertIsNone(transform.alert_for(4.6, False, "Japan", "light"))


class ParsersWithProposalSamples(unittest.TestCase):
    def test_usgs(self):
        rows, rejected = transform.parse_usgs(USGS_SAMPLE)
        self.assertEqual(rejected, 0)
        row = rows[0]
        self.assertEqual(row["source"], "usgs")
        self.assertEqual(row["event_id"], "us7000abcd")
        self.assertEqual(row["event_time"], datetime.fromtimestamp(1796520000, tz=timezone.utc))
        self.assertEqual((row["lat"], row["lon"]), (36.2, 74.0))  # geojson order is lon, lat
        self.assertEqual(row["depth_km"], 33.1)
        self.assertEqual(row["depth_class"], "shallow")
        self.assertEqual(row["severity"], "light")
        self.assertTrue(row["near_pakistan"])
        self.assertEqual(row["alert"]["level"], "watch")

    def test_emsc(self):
        rows, rejected = transform.parse_emsc(EMSC_SAMPLE)
        self.assertEqual(rejected, 0)
        row = rows[0]
        self.assertEqual(row["source"], "emsc")
        self.assertEqual(row["event_id"], "20261206_0000011")
        self.assertEqual(row["event_time"], datetime(2026, 12, 6, 1, 20, tzinfo=timezone.utc))
        self.assertEqual(row["place"], "NORTHERN PAKISTAN")
        self.assertTrue(row["near_pakistan"])

    def test_csv(self):
        rows, rejected = transform.parse_csv(CSV_SAMPLE)
        self.assertEqual(rejected, 0)
        self.assertEqual([r["event_id"] for r in rows], ["fld-001", "fld-002", "fld-003"])
        self.assertTrue(all(r["source"] == "manual" for r in rows))
        self.assertIsNone(rows[0]["alert"])                      # 3.8, below every limit
        self.assertEqual(rows[1]["alert"]["level"], "watch")     # 4.4 near Pakistan
        self.assertEqual(rows[2]["alert"]["level"], "high")      # 5.2
        self.assertEqual(rows[2]["severity"], "moderate")


class Validation(unittest.TestCase):
    def test_bad_rows_are_counted(self):
        text = (
            "event_id,event_time,magnitude,depth_km,place,lat,lon\n"
            "ok,2026-12-06T02:10:00Z,4.0,10,fine,30,66\n"
            "bad-mag,2026-12-06T02:10:00Z,abc,10,x,30,66\n"
            "bad-lat,2026-12-06T02:10:00Z,4.0,10,x,95,66\n"
            "bad-lon,2026-12-06T02:10:00Z,4.0,10,x,30,181\n"
            "no-time,,4.0,10,x,30,66\n"
            "nan-mag,2026-12-06T02:10:00Z,nan,10,x,30,66\n"
        ).encode()
        rows, rejected = transform.parse_csv(text)
        self.assertEqual([r["event_id"] for r in rows], ["ok"])
        self.assertEqual(rejected, 5)

    def test_usgs_event_with_null_magnitude_is_rejected(self):
        raw = json.dumps({"features": [{
            "id": "x", "properties": {"mag": None, "time": 1796520000000},
            "geometry": {"coordinates": [10, 10, 5]}}]}).encode()
        rows, rejected = transform.parse_usgs(raw)
        self.assertEqual((rows, rejected), ([], 1))

    def test_negative_depth_is_stored_positive(self):
        row = transform.build_row("emsc", "a", "2026-12-06T01:20:00Z", 4.0, -12.5, "x", 10, 10)
        self.assertEqual(row["depth_km"], 12.5)

    def test_place_text_is_trimmed(self):
        row = transform.build_row("manual", "a", "2026-12-06T01:20:00Z", 4.0, 5, "  Near   Quetta \n", 30, 66)
        self.assertEqual(row["place"], "Near Quetta")

    def test_time_without_zone_is_treated_as_utc(self):
        row = transform.build_row("manual", "a", "2026-12-06T01:20:00", 4.0, 5, "x", 30, 66)
        self.assertEqual(row["event_time"], datetime(2026, 12, 6, 1, 20, tzinfo=timezone.utc))


class WholeBatchFailures(unittest.TestCase):
    """These must raise, so the worker retries and finally dead-letters the batch."""

    def test_csv_without_required_columns(self):
        with self.assertRaises(ValueError):
            transform.parse_csv(b"foo,bar\n1,2\n")

    def test_empty_csv(self):
        with self.assertRaises(ValueError):
            transform.parse_csv(b"")

    def test_json_that_is_not_json(self):
        with self.assertRaises(ValueError):
            transform.parse_usgs(b"<html>502 Bad Gateway</html>")

    def test_json_without_features(self):
        with self.assertRaises(ValueError):
            transform.parse_emsc(b'{"hello": "world"}')


class Duplicates(unittest.TestCase):
    def test_last_row_wins(self):
        a = transform.build_row("usgs", "same", "2026-12-06T01:20:00Z", 4.0, 5, "first", 30, 66)
        b = transform.build_row("usgs", "same", "2026-12-06T01:20:00Z", 4.3, 5, "second", 30, 66)
        other_source = transform.build_row("emsc", "same", "2026-12-06T01:20:00Z", 4.1, 5, "x", 30, 66)
        result = transform.dedupe_rows([a, other_source, b])
        self.assertEqual(len(result), 2)  # same id from another agency is a different event
        self.assertEqual([r["place"] for r in result if r["source"] == "usgs"], ["second"])


if __name__ == "__main__":
    unittest.main()
