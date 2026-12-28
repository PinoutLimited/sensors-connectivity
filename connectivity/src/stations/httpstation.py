# -*- coding: utf-8 -*-
"""Station to input data via HTTP."""
import cgi
import json
import logging.config
import threading
import time
import typing as tp
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from prometheus_client import Gauge

from connectivity.config.logging import LOGGING_CONFIG

from connectivity.constants import STATION_VERSION
from connectivity.src.sensors import SensorsFabcric
from .istation import IStation


logging.config.dictConfig(LOGGING_CONFIG)
logger = logging.getLogger("sensors-connectivity")
thlock = threading.RLock()
sessions = dict()
# Readings that carry their own measured time. Each goes to the feeders once,
# whatever order a device sends its backlog in; sessions still keeps the
# latest one per sensor for the online count and sensor rotation.
late_readings: tp.List = []
LATE_READINGS_MAX = 50000
# Per sensor between two feeder runs; one sensor cannot crowd out the rest.
LATE_READINGS_PER_SENSOR_MAX = 1500
late_counts: tp.Dict[str, int] = {}
# (sensor id -> accepted measured times) for the 24 h window, so a replayed
# signed reading is ignored instead of queued again.
seen_times: tp.Dict[str, tp.Dict[int, float]] = {}
SEEN_TTL_S = 24 * 60 * 60 + 300


def _expire_seen() -> None:
    """Caller holds thlock. Drops sensors with nothing inside the replay window."""
    now = time.time()
    for sensor_id in list(seen_times):
        times = seen_times[sensor_id]
        for t in [t for t, at in times.items() if now - at > SEEN_TTL_S]:
            del times[t]
        if not times:
            del seen_times[sensor_id]


def _seen_before(sensor_id: str, timestamp: int) -> bool:
    """Caller holds thlock. Records the pair and says whether it was already there."""
    now = time.time()
    times = seen_times.setdefault(sensor_id, {})
    if len(times) > LATE_READINGS_PER_SENSOR_MAX:
        for t in [t for t, at in times.items() if now - at > SEEN_TTL_S]:
            del times[t]
        for t in sorted(times)[: max(0, len(times) - 2 * LATE_READINGS_PER_SENSOR_MAX)]:
            del times[t]
    if timestamp in times:
        return True
    times[timestamp] = now
    return False
last_sensors_update = time.time()

ALIVE_SENSORS_METRIC = Gauge("connectivity_sensors_alive_total", "return number of active sessions")


class RequestHandler(BaseHTTPRequestHandler):
    """Service class to handle HTTP requests."""

    def _set_headers(self, id: str = None) -> None:
        """Service functions to set headers for requests.
        It checks if the sensor has sent data to this station already and
        sends the count of the active sensors back to the sensor. It allows to
        distribute sensors evenly across multiple servers.

        :param id: Unique id of the sensor. Used to check wether the sensor is on the station or no.
        """

        global last_sensors_update
        global sessions
        self.send_response(200)
        self.send_header("Content-type", "application/json")
        updating_sensors_interval = 60 * 60  # 1hr, how often sensors will switch server
        if (time.time() - last_sensors_update) > updating_sensors_interval:
            self.send_header("sensors-count", "0")
            last_sensors_update = time.time()
            logger.debug(f"sessions before rotation: {sessions}")
            with thlock:
                sessions.clear()
            logger.debug(f"sessions after rotation: {sessions}")
        else:
            self.send_header("sensors-count", f"{len(sessions)}")
        if id is not None:
            self.send_header("on-server", f"{str(id) in sessions}")
        self.end_headers()

    def do_HEAD(self) -> None:
        """Service function to set headers."""
        self._set_headers()

    def do_GET(self) -> None:
        """Callback for get requests."""

        # logger.info("GET request,\nPath: %s\nHeaders:\n%s\n", str(self.path), str(self.headers))
        id = self.headers["Sensor-id"]
        self._set_headers(id)
        logger.info(f"HTTP Station session length: {len(sessions)}")

    def do_POST(self) -> None:
        """Callback for post requests. Save unparsed data into `sessions`."""

        global sessions
        ctype, pdict = cgi.parse_header(self.headers["content-type"])
        length = int(self.headers.get("content-length"))
        d = self.rfile.read(length).decode().replace("SDS_P1", "SDS_pm10").replace("SDS_P2", "SDS_pm25")
        data = json.loads(d)
        meas = SensorsFabcric.get_sensor(data)
        if meas is None: 
            self.send_response(500)
            self.end_headers()
            return
        with thlock:
            if meas:
                # Only signature-verified readings with measured_at touch the
                # replay table; unsigned sensor types choose their own ids.
                queue_it = getattr(meas, "has_measured_at", False)
                if queue_it and _seen_before(meas.id, meas.timestamp):
                    self._set_headers()
                    return
                if queue_it and (len(late_readings) >= LATE_READINGS_MAX
                                 or late_counts.get(meas.id, 0) >= LATE_READINGS_PER_SENSOR_MAX):
                    # 503 keeps the reading on the device for a later retry.
                    del seen_times[meas.id][meas.timestamp]
                    logger.warning(f"HTTP Station: queue full for {meas.id}, refused {meas.timestamp}")
                    self.send_response(503)
                    self.end_headers()
                    return
                latest = sessions.get(meas.id)
                if latest is None or meas.timestamp >= latest.timestamp:
                    sessions[meas.id] = meas
                if queue_it:
                    late_readings.append(meas)
                    late_counts[meas.id] = late_counts.get(meas.id, 0) + 1
        self._set_headers()


class HTTP_server(threading.Thread):
    """Servcie class to run HTTP server."""

    def __init__(self, port: int):
        threading.Thread.__init__(self, daemon=True)
        self.port: int = port

    def run(self) -> None:
        self.server_address = ("", self.port)
        logger.debug(f"HTTP Station on port: {self.port}")
        # Threaded: one slow request (signature + RWS subscription lookup over
        # websocket) must not block every other sensor queued behind it.
        self.httpd = ThreadingHTTPServer(self.server_address, RequestHandler)
        self.httpd.daemon_threads = True
        self.httpd.serve_forever()


class HTTPStation(IStation):
    """Station to input data via HTTP."""

    def __init__(self, config: dict) -> None:
        """Start HTTP server on the port from config.

        :param config: Dict with configuration file.
        """

        port: int = int(config["httpstation"]["port"])
        self.version = STATION_VERSION
        HTTP_server(port).start()
        self.DEAD_SENSOR_TIME: int = 60 * 60  # 1 hour

    def get_data(self) -> tp.List[dict]:
        """Main function of the class.

        :return: Formatetd data.
        """

        global sessions
        global thlock
        result = []
        with thlock:
            stripped = self.drop_dead_sensors(sessions)
            ALIVE_SENSORS_METRIC.set(len(stripped))
            late = late_readings[:]
            late_readings.clear()
            late_counts.clear()
            _expire_seen()
        queued = {(m.id, m.timestamp) for m in late}
        for k, v in stripped.items():
            # A latest reading that carries measured_at is already in the queue
            # the first time; after that it is re-read from sessions as before.
            if (v.id, v.timestamp) not in queued:
                result.append(v)
        result.extend(late)
        return result
