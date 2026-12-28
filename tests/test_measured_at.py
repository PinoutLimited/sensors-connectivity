"""Run: python -m unittest tests.test_measured_at"""
import time
import unittest
from unittest import mock

from substrateinterface import Keypair, KeypairType

from connectivity.src.sensors.sensors_types import altruist as altruist_mod
from connectivity.src.sensors.sensors_types.altruist import Altruist, parse_measured_at
from connectivity.src.stations import httpstation

VALUES = "t:21.5,h:40,p1:12.0,p2:6.0"
KEY = Keypair.create_from_mnemonic(Keypair.generate_mnemonic(), crypto_type=KeypairType.ED25519)


def body(signed: str, **extra) -> dict:
    d = {
        "robonomics_address": KEY.ss58_address,
        "owner": KEY.ss58_address,
        "signature": KEY.sign(signed).hex(),
        "GPS_lat": 34.7,
        "GPS_lon": 33.0,
        "sensordatavalues": VALUES,
    }
    d.update(extra)
    return d


@mock.patch.object(Altruist, "_is_address_in_subscription", return_value=True)
class MeasuredAtTest(unittest.TestCase):
    def test_old_form_still_uses_arrival_time(self, _):
        now = int(time.time())
        a = Altruist(body(f"{VALUES},time:{str(now)[:-2]}"))
        self.assertTrue(a.measurement)
        self.assertLessEqual(abs(a.timestamp - now), 2)

    def test_late_reading_keeps_measured_time(self, _):
        t = int(time.time()) - 3 * 3600
        a = Altruist(body(f"{VALUES},measured_at:{t}", measured_at=t))
        self.assertEqual(a.timestamp, t)
        self.assertEqual(a.measurement["timestamp"], t)

    def test_no_fallback_to_time_form(self, _):
        now = int(time.time())
        a = Altruist(body(f"{VALUES},time:{str(now)[:-2]}", measured_at=now))
        self.assertFalse(a.measurement)

    def test_window(self, _):
        now = int(time.time())
        for t in (now - altruist_mod.BACKFILL_MAX_AGE_S - 60, now + altruist_mod.BACKFILL_MAX_FUTURE_S + 60, 0):
            a = Altruist(body(f"{VALUES},measured_at:{t}", measured_at=t))
            self.assertFalse(a.measurement, t)

    def test_parse(self, _):
        self.assertEqual(parse_measured_at(1798000000), 1798000000)
        self.assertEqual(parse_measured_at("1798000000"), 1798000000)
        for bad in ("01798000000", "-5", "1798000000.0", 1798000000.0, True, "١٢", "", None, -1):
            self.assertIsNone(parse_measured_at(bad), bad)


class LateReadingsTest(unittest.TestCase):
    """Real HTTP station on a local port; late readings must reach the feeders once."""

    @classmethod
    def setUpClass(cls):
        import socket
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            cls.port = sock.getsockname()[1]
        cls.station = httpstation.HTTPStation({"httpstation": {"port": cls.port}})
        for _ in range(50):
            try:
                socket.create_connection(("127.0.0.1", cls.port), timeout=0.1).close()
                break
            except OSError:
                time.sleep(0.05)

    def setUp(self):
        httpstation.sessions.clear()
        httpstation.late_readings.clear()
        httpstation.late_counts.clear()
        httpstation.seen_times.clear()

    def post(self, t: int) -> int:
        import json, urllib.error, urllib.request
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/",
            data=json.dumps(body(f"{VALUES},measured_at:{t}", measured_at=t)).encode(),
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=5) as r:
                return r.status
        except urllib.error.HTTPError as e:
            return e.code

    @mock.patch.object(Altruist, "_is_address_in_subscription", return_value=True)
    def test_old_form_does_not_touch_replay_table(self, _):
        now = int(time.time())
        a = Altruist(body(f"{VALUES},time:{str(now)[:-2]}"))
        with httpstation.thlock:
            httpstation.sessions[a.id] = a
        self.post(now)
        self.assertEqual(list(httpstation.seen_times), [KEY.ss58_address])
        httpstation.seen_times.clear()
        import json, urllib.request
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/",
            data=json.dumps(body(f"{VALUES},time:{str(now)[:-2]}")).encode(),
            headers={"Content-Type": "application/json"},
        )
        urllib.request.urlopen(req, timeout=5).close()
        self.assertEqual(httpstation.seen_times, {})

    def test_expired_sensors_leave_replay_table(self):
        httpstation.seen_times["old"] = {1: time.time() - httpstation.SEEN_TTL_S - 1}
        httpstation.seen_times["fresh"] = {2: time.time()}
        self.station.get_data()
        self.assertEqual(list(httpstation.seen_times), ["fresh"])

    def _check_all_once(self, sent):
        first = self.station.get_data()
        self.assertEqual(sorted(m.timestamp for m in first), sorted(sent))
        second = self.station.get_data()
        self.assertEqual([m.timestamp for m in second], [max(sent)])

    @mock.patch.object(Altruist, "_is_address_in_subscription", return_value=True)
    def test_backlog_oldest_first_reaches_feeders_once(self, _):
        now = int(time.time())
        sent = [now - 450, now - 300, now - 150, now]
        for t in sent:
            self.assertEqual(self.post(t), 200)
        self._check_all_once(sent)

    @mock.patch.object(Altruist, "_is_address_in_subscription", return_value=True)
    def test_backlog_newest_first_reaches_feeders_once(self, _):
        now = int(time.time())
        sent = [now, now - 150, now - 300, now - 450]
        for t in sent:
            self.assertEqual(self.post(t), 200)
        self._check_all_once(sent)

    @mock.patch.object(Altruist, "_is_address_in_subscription", return_value=True)
    def test_replayed_reading_is_queued_once(self, _):
        now = int(time.time())
        self.post(now)
        for _ in range(3):
            self.assertEqual(self.post(now - 600), 200)
        self.assertEqual(self.post(now), 200)
        self.assertEqual(sorted(m.timestamp for m in self.station.get_data()), [now - 600, now])

    @mock.patch.object(Altruist, "_is_address_in_subscription", return_value=True)
    def test_per_sensor_cap_refuses_with_503(self, _):
        now = int(time.time())
        with mock.patch.object(httpstation, "LATE_READINGS_PER_SENSOR_MAX", 2):
            self.assertEqual(self.post(now - 300), 200)
            self.assertEqual(self.post(now - 200), 200)
            self.assertEqual(self.post(now - 100), 503)
        self.assertEqual(sorted(m.timestamp for m in self.station.get_data()), [now - 300, now - 200])
        self.assertEqual(self.post(now - 100), 200)
        self.assertEqual([m.timestamp for m in self.station.get_data()], [now - 100])


if __name__ == "__main__":
    unittest.main()
