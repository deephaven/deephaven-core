#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#

import datetime
import sys
import types
import unittest
import unittest.mock
import zoneinfo
from time import sleep

import numpy as np
import pandas as pd

from deephaven.time import *
from tests.testbase import BaseTestCase

_JDateTimeUtils = jpy.get_type("io.deephaven.time.DateTimeUtils")


class TimeTestCase(BaseTestCase):
    # region: CLock

    def test_dh_now(self):
        for system in [True, False]:
            for resolution in ["ns", "ms"]:
                dt = dh_now(system=system, resolution=resolution)
                sleep(1)
                dt1 = dh_now(system=system, resolution=resolution)
                self.assertGreaterEqual(_JDateTimeUtils.diffNanos(dt, dt1), 100000000)

    def test_dh_today(self):
        tz = _JDateTimeUtils.timeZone("UTC")
        td = dh_today(tz)
        target = datetime.datetime.utcnow().date().strftime("%Y-%m-%d")
        self.assertEqual(td, target)

    def test_dh_time_zone(self):
        tz = dh_time_zone()
        self.assertEqual(str(tz), "Etc/UTC")

    # endregion

    # region: Time Zone

    def test_time_zone_alias_add_rm(self):
        alias = "TestAlias"
        tz_str = "Etc/UTC"

        with self.assertRaises(DHError) as cm:
            to_j_time_zone(alias)

        self.assertFalse(time_zone_alias_rm(alias))
        time_zone_alias_add(alias, tz_str)
        tz = to_j_time_zone(alias)
        self.assertEqual(str(tz), tz_str)
        self.assertTrue(time_zone_alias_rm(alias))

        with self.assertRaises(DHError) as cm:
            to_j_time_zone(alias)

    # endregion

    # region Conversions: Python To Java

    def test_to_j_time_zone(self):
        tz = to_j_time_zone("America/New_York")
        self.assertEqual(str(tz), "America/New_York")

        tz = to_j_time_zone("CT")
        self.assertEqual(str(tz), "America/Chicago")

        pytz = datetime.datetime.now().astimezone().tzinfo
        tz = to_j_time_zone(pytz)
        self.assertEqual(str(tz), "UTC")

        pytz = datetime.datetime.now()
        with self.assertRaises(DHError):
            tz = to_j_time_zone(pytz)
            self.fail("Expected DHError")

        pytz = datetime.datetime.now().astimezone()
        tz = to_j_time_zone(pytz)
        self.assertEqual(str(tz), "UTC")

        pytz = pd.Timestamp("2021-12-10T14:21:17.123456Z")
        tz = to_j_time_zone(pytz)
        self.assertEqual(str(tz), "UTC")

        tz = to_j_time_zone(None)
        self.assertEqual(tz, None)

        tz = to_j_time_zone(pd.Timestamp("NaT"))
        self.assertEqual(tz, None)

        tz1 = to_j_time_zone("CT")
        tz2 = to_j_time_zone(tz1)
        self.assertEqual(tz1, tz2)

        ts = pd.Timestamp("2022-07-07", tz="America/New_York")
        self.assertEqual(to_j_time_zone(ts), to_j_time_zone("America/New_York"))

        dttz = datetime.timezone(offset=datetime.timedelta(hours=5), name="XYZ")
        dt = datetime.datetime(2022, 7, 7, 14, 21, 17, 123456, tzinfo=dttz)
        self.assertEqual(to_j_time_zone(dttz), to_j_time_zone("UTC+5"))
        self.assertEqual(to_j_time_zone(dt), to_j_time_zone("UTC+5"))

        dttz = datetime.timezone(offset=-datetime.timedelta(hours=5), name="XYZ")
        dt = datetime.datetime(2022, 7, 7, 14, 21, 17, 123456, tzinfo=dttz)
        self.assertEqual(to_j_time_zone(dttz), to_j_time_zone("UTC-5"))
        self.assertEqual(to_j_time_zone(dt), to_j_time_zone("UTC-5"))

        dttz = datetime.timezone(
            offset=-datetime.timedelta(hours=5, microseconds=10), name="XYZ"
        )
        dt = datetime.datetime(2022, 7, 7, 14, 21, 17, 123456, tzinfo=dttz)

        with self.assertRaises(DHError):
            to_j_time_zone(dttz)
            self.fail("Expected DHError")

        with self.assertRaises(DHError):
            to_j_time_zone(dt)
            self.fail("Expected DHError")

        dttz = zoneinfo.ZoneInfo("America/New_York")
        dt = datetime.datetime(2022, 7, 7, 14, 21, 17, 123456, tzinfo=dttz)
        self.assertEqual(to_j_time_zone(dttz), to_j_time_zone("America/New_York"))
        self.assertEqual(to_j_time_zone(dt), to_j_time_zone("America/New_York"))

        with self.assertRaises(TypeError):
            to_j_time_zone(False)
            self.fail("Expected TypeError")

    def test_to_j_local_date(self):
        ld = to_j_local_date("2021-12-10")
        self.assertEqual(str(ld), "2021-12-10")

        d = datetime.date(2021, 12, 10)
        ld = to_j_local_date(d)
        self.assertEqual(str(ld), "2021-12-10")

        d = datetime.datetime(2021, 12, 10, 14, 21, 17, 123456)
        ld = to_j_local_date(d)
        self.assertEqual(str(ld), "2021-12-10")

        d = np.datetime64("2021-12-10")
        ld = to_j_local_date(d)
        self.assertEqual(str(ld), "2021-12-10")

        d = pd.Timestamp("2021-12-10T14:21:17.123456Z")
        ld = to_j_local_date(d)
        self.assertEqual(str(ld), "2021-12-10")

        ld = to_j_local_date(None)
        self.assertEqual(ld, None)

        ld = to_j_local_date(pd.Timestamp("NaT"))
        self.assertEqual(ld, None)

        ld1 = to_j_local_date("2021-12-10")
        ld2 = to_j_local_date(ld1)
        self.assertEqual(ld1, ld2)

        with self.assertRaises(TypeError):
            to_j_local_date(False)
            self.fail("Expected TypeError")

    def test_to_j_local_date_np_datetime64_units(self) -> None:
        cases = [
            (np.datetime64("2024-09-02T23:00:00.000000001", "ns"), "2024-09-02"),
            # Before the epoch, the date must round down.
            (np.datetime64("1969-12-31T23:59:59.999999999", "ns"), "1969-12-31"),
            (np.datetime64("1677-09-21T00:12:44", "ns"), "1677-09-21"),
            (np.datetime64("2024-09-02T23:00:00.000001", "us"), "2024-09-02"),
            (np.datetime64("2024-09-02T23", "h"), "2024-09-02"),
            (np.datetime64("2024-02", "M"), "2024-02-01"),
            # Out of range for nanosecond units.
            (np.datetime64("3000-01-01", "D"), "3000-01-01"),
            # Out of range for microsecond units.
            (np.datetime64("300000-01-01", "D"), "+300000-01-01"),
            # Units with a multiplier: 3 * 2 days after the epoch.
            (np.datetime64(3, "2D"), "1970-01-07"),
            # Units with a multiplier, out of range for plain nanosecond units.
            (np.datetime64(3250368000000000000, "10ns"), "3000-01-01"),
            # Finer than nanoseconds.
            (np.datetime64("1970-01-02T01:02:03.123456789", "ps"), "1970-01-02"),
        ]
        for dt64, expected in cases:
            with self.subTest(dt64=dt64, dtype=dt64.dtype):
                self.assertEqual(str(to_j_local_date(dt64)), expected)

        # The result of to_np_datetime64 has nanosecond units.
        dt64 = to_np_datetime64(to_j_instant("2024-09-02T23:00:00.000000001Z"))
        self.assertEqual(str(to_j_local_date(dt64)), "2024-09-02")

    def test_to_j_local_time(self):
        lt = to_j_local_time("14:21:17.123456")
        self.assertEqual(str(lt), "14:21:17.123456")

        ltn = lt.toNanoOfDay()
        lt = to_j_local_time(ltn)
        self.assertEqual(str(lt), "14:21:17.123456")

        t = datetime.time(14, 21, 17, 123456)
        lt = to_j_local_time(t)
        self.assertEqual(str(lt), "14:21:17.123456")

        t = datetime.datetime(2021, 12, 10, 14, 21, 17, 123456)
        lt = to_j_local_time(t)
        self.assertEqual(str(lt), "14:21:17.123456")

        t = np.datetime64(t)
        lt = to_j_local_time(t)
        self.assertEqual(str(lt), "14:21:17.123456")

        t = pd.Timestamp("2021-12-10T14:21:17.123456789Z")
        lt = to_j_local_time(t)
        self.assertEqual(str(lt), "14:21:17.123456789")

        lt = to_j_local_time(None)
        self.assertEqual(lt, None)

        lt = to_j_local_time(np.datetime64("NaT"))
        self.assertEqual(lt, None)

        lt = to_j_local_time(pd.Timestamp("NaT"))
        self.assertEqual(lt, None)

        lt1 = to_j_local_time("14:21:17.123456")
        lt2 = to_j_local_time(lt1)
        self.assertEqual(lt1, lt2)

        with self.assertRaises(TypeError):
            to_j_local_time(False)
            self.fail("Expected TypeError")

    def test_to_j_local_time_np_datetime64_units(self) -> None:
        cases = [
            (
                np.datetime64("2024-04-11T08:00:00.123456789", "ns"),
                "08:00:00.123456789",
            ),
            # Before the epoch, the time must still count from the start of the day.
            (
                np.datetime64("1969-12-31T23:59:59.999999999", "ns"),
                "23:59:59.999999999",
            ),
            (np.datetime64("1677-09-21T00:12:44", "ns"), "00:12:44"),
            (np.datetime64("2024-04-11T08:00:00.123456", "us"), "08:00:00.123456"),
            (np.datetime64("2024-04-11T08", "h"), "08:00"),
            # A date with no time is the start of the day.
            (np.datetime64("2024-01-01", "D"), "00:00"),
            (np.datetime64("2024-01-04", "W"), "00:00"),
            (np.datetime64("2024-02", "M"), "00:00"),
            (np.datetime64("2024", "Y"), "00:00"),
            # Out of range for nanosecond units.
            (np.datetime64("3000-01-01T01:02:03", "s"), "01:02:03"),
            # Units with a multiplier: 5 * 10 minutes after the epoch.
            (np.datetime64(5, "10m"), "00:50"),
            # Units with a multiplier, out of range for plain nanosecond units.
            (np.datetime64(3250368000000000001, "10ns"), "00:00:00.000000010"),
            # Finer than nanoseconds.
            (
                np.datetime64("1970-01-02T01:02:03.123456789", "ps"),
                "01:02:03.123456789",
            ),
        ]
        for dt64, expected in cases:
            with self.subTest(dt64=dt64, dtype=dt64.dtype):
                self.assertEqual(str(to_j_local_time(dt64)), expected)

        # The result of to_np_datetime64 has nanosecond units.
        dt64 = to_np_datetime64(to_j_instant("2024-04-11T08:00:00.123456789Z"))
        self.assertEqual(str(to_j_local_time(dt64)), "08:00:00.123456789")

    def test_to_j_instant(self):
        target = _JDateTimeUtils.parseZonedDateTime("2021-12-10T19:21:17.123456Z")

        dt = to_j_instant("2021-12-10T14:21:17.123456 ET")
        self.assertEqual(str(target), str(dt))

        dtn = _JDateTimeUtils.epochNanos(dt)
        dt = to_j_instant(dtn)
        self.assertEqual(str(target), str(dt))

        # 1 ns is a rounding error
        target = _JDateTimeUtils.parseZonedDateTime("2021-12-10T19:21:17.123456001Z")
        x = datetime.datetime(
            2021, 12, 10, 19, 21, 17, 123456, tzinfo=datetime.timezone.utc
        )
        dt = to_j_instant(x)
        self.assertEqual(str(target), str(dt))

        target = _JDateTimeUtils.parseZonedDateTime("2021-12-10T19:21:17.123456Z")
        x = np.datetime64(x)
        dt = to_j_instant(x)
        self.assertEqual(str(target), str(dt))

        # 1 ns is a rounding error
        target = _JDateTimeUtils.parseZonedDateTime("2021-12-10T19:21:17.123456001Z")
        x = pd.Timestamp(x)
        dt = to_j_instant(x)
        self.assertEqual(str(target), str(dt))

        dt = to_j_instant(None)
        self.assertEqual(dt, None)

        dt = to_j_instant(pd.NaT)
        self.assertEqual(dt, None)

        dt = to_j_instant(np.datetime64("NaT"))
        self.assertEqual(dt, None)

        dt1 = target.toInstant()
        dt2 = to_j_instant(dt1)
        self.assertEqual(dt1, dt2)

        with self.assertRaises(TypeError):
            to_j_instant(False)
            self.fail("Expected TypeError")

    def test_to_j_zdt(self):
        target = _JDateTimeUtils.parseZonedDateTime(
            "2021-12-10T14:21:17.123456-05:00[America/New_York]"
        )

        dt = to_j_zdt("2021-12-10T14:21:17.123456 ET")
        self.assertEqual(str(target), str(dt))

        # 1 ns is a rounding error
        target = _JDateTimeUtils.parseZonedDateTime(
            "2021-12-10T14:21:17.123456001Z[Etc/UTC]"
        )
        x = datetime.datetime(2021, 12, 10, 14, 21, 17, 123456)
        dt = to_j_zdt(x)
        self.assertEqual(str(target), str(dt))

        # 1 ns is a rounding error
        target = _JDateTimeUtils.parseZonedDateTime(
            "2021-12-10T14:21:17.123456001Z[Etc/UTC]"
        )
        x = pd.Timestamp(x)
        dt = to_j_zdt(x)
        self.assertEqual(str(target), str(dt))

        target = _JDateTimeUtils.parseZonedDateTime(
            "2021-12-10T14:21:17.123456Z[Etc/UTC]"
        )
        x = np.datetime64(x)
        dt = to_j_zdt(x)
        self.assertEqual(str(target), str(dt))

        dt = to_j_zdt(None)
        self.assertEqual(dt, None)

        dt = to_j_zdt(np.datetime64("NaT"))
        self.assertEqual(dt, None)

        dt = to_j_zdt(pd.Timestamp("NaT"))
        self.assertEqual(dt, None)

        dt = to_j_zdt(target)
        self.assertEqual(dt, target)

        with self.assertRaises(TypeError):
            to_j_zdt(False)
            self.fail("Expected TypeError")

    def test_to_j_duration(self):
        d = to_j_duration("PT1H")
        self.assertEqual(str(d), "PT1H")

        d = to_j_duration(2)
        self.assertEqual(str(d), "PT0.000000002S")

        x = datetime.timedelta(
            hours=1, minutes=2, seconds=3, milliseconds=4, microseconds=5
        )
        dt = to_j_duration(x)
        self.assertEqual(dt, _JDateTimeUtils.parseDuration("PT1H2M3.004005S"))

        x = np.timedelta64(x)
        dt = to_j_duration(x)
        self.assertEqual(dt, _JDateTimeUtils.parseDuration("PT1H2M3.004005S"))

        x = pd.Timedelta(x)
        dt = to_j_duration(x)
        self.assertEqual(dt, _JDateTimeUtils.parseDuration("PT1H2M3.004005S"))

        d = to_j_duration(None)
        self.assertEqual(d, None)

        d = to_j_duration(np.timedelta64("NaT"))
        self.assertEqual(d, None)

        d = to_j_duration(pd.Timedelta("NaT"))
        self.assertEqual(d, None)

        d1 = to_j_duration("PT1H")
        d2 = to_j_duration(d1)
        self.assertEqual(d1, d2)

        with self.assertRaises(TypeError):
            to_j_duration(False)
            self.fail("Expected TypeError")

    def test_to_j_period(self):
        p = to_j_period("P2W")
        self.assertEqual(str(p), "P14D")

        x = datetime.timedelta(days=2)
        p = to_j_period(x)
        self.assertEqual(str(p), "P2D")

        x = pd.Timedelta(days=2)
        p = to_j_period(x)
        self.assertEqual(str(p), "P2D")

        x = np.timedelta64(2, "D")
        p = to_j_period(x)
        self.assertEqual(str(p), "P2D")

        x = np.timedelta64(2, "W")
        p = to_j_period(x)
        self.assertEqual(str(p), "P14D")

        x = np.timedelta64(2, "M")
        p = to_j_period(x)
        self.assertEqual(str(p), "P2M")

        x = np.timedelta64(2, "Y")
        p = to_j_period(x)
        self.assertEqual(str(p), "P2Y")

        p = to_j_period(None)
        self.assertEqual(p, None)

        d = to_j_period(np.timedelta64("NaT"))
        self.assertEqual(d, None)

        d = to_j_period(pd.Timedelta("NaT"))
        self.assertEqual(d, None)

        p1 = to_j_period("P2W")
        p2 = to_j_period(p1)
        self.assertEqual(p1, p2)

        with self.assertRaises(TypeError):
            to_j_period(False)
            self.fail("Expected TypeError")

        with self.assertRaises(ValueError):
            x = datetime.timedelta(days=2, seconds=1)
            to_j_period(x)
            self.fail("Expected ValueError")

        with self.assertRaises(ValueError):
            x = datetime.timedelta(days=2, microseconds=1)
            to_j_period(x)
            self.fail("Expected ValueError")

        with self.assertRaises(ValueError):
            x = datetime.timedelta(days=2.3)
            to_j_period(x)
            self.fail("Expected ValueError")

        with self.assertRaises(ValueError):
            x = pd.Timedelta(days=2, seconds=1)
            to_j_period(x)
            self.fail("Expected ValueError")

        with self.assertRaises(ValueError):
            x = pd.Timedelta(days=2, microseconds=1)
            to_j_period(x)
            self.fail("Expected ValueError")

        with self.assertRaises(ValueError):
            x = pd.Timedelta(days=2, nanoseconds=1)
            to_j_period(x)
            self.fail("Expected ValueError")

        with self.assertRaises(ValueError):
            x = pd.Timedelta(days=2.3)
            to_j_period(x)
            self.fail("Expected ValueError")

        with self.assertRaises(ValueError):
            x = np.timedelta64(2, "h")
            to_j_period(x)
            self.fail("Expected ValueError")

    # endregion

    # region Conversions: Java To Python

    def test_to_date(self):
        target = datetime.date(2021, 12, 10)

        ld = _JDateTimeUtils.parseLocalDate("2021-12-10")
        dt = to_date(ld)
        self.assertEqual(dt, target)

        lt = _JDateTimeUtils.parseZonedDateTime("2021-12-10T14:21:17.123456 ET")
        dt = to_date(lt)
        self.assertEqual(dt, target)

        dt = to_date(None)
        self.assertEqual(dt, None)

        with self.assertRaises(TypeError):
            to_date(False)
            self.fail("Expected TypeError")

    def test_to_time(self):
        target = datetime.time(14, 21, 17, 123456)

        lt = _JDateTimeUtils.parseLocalTime("14:21:17.123456")
        dt = to_time(lt)
        self.assertEqual(dt, target)

        lt = _JDateTimeUtils.parseZonedDateTime("2023-07-11T14:21:17.123456 ET")
        dt = to_time(lt)
        self.assertEqual(dt, target)

        dt = to_time(None)
        self.assertEqual(dt, None)

        with self.assertRaises(TypeError):
            to_time(False)
            self.fail("Expected TypeError")

    def test_to_datetime(self):
        target = datetime.datetime(2021, 12, 10, 14, 21, 17, 123456)

        dt = _JDateTimeUtils.parseInstant("2021-12-10T14:21:17.123456Z")
        dt = to_datetime(dt)
        self.assertEqual(dt, target)

        dt = _JDateTimeUtils.parseZonedDateTime("2021-12-10T14:21:17.123456Z")
        dt = to_datetime(dt)
        self.assertEqual(dt, target)

        dt = to_datetime(None)
        self.assertEqual(dt, None)

        with self.assertRaises(TypeError):
            to_datetime(False)
            self.fail("Expected TypeError")

    @unittest.skipIf(
        sys.platform == "win32" and sys.version_info < (3, 15),
        "datetime.fromtimestamp() can't convert times before 1970 on Windows before Python 3.15",
    )
    def test_to_datetime_before_1970(self):
        for text in ("1969-07-20T20:17:40.123456Z", "1900-01-01T00:00:00Z"):
            with self.subTest(text=text):
                expected = (
                    datetime.datetime.fromisoformat(text.replace("Z", "+00:00"))
                    .astimezone()
                    .replace(tzinfo=None)
                )
                self.assertEqual(
                    to_datetime(_JDateTimeUtils.parseInstant(text)), expected
                )

    def test_to_datetime_windows_limit(self):
        # Before Python 3.15, datetime.fromtimestamp() raises OSError on Windows for times before 1970
        import deephaven.time as dh_time

        class WindowsDatetime(datetime.datetime):
            @classmethod
            def fromtimestamp(cls, t, *args, **kwargs):
                if t < 0:
                    raise OSError(22, "Invalid argument")
                return datetime.datetime.fromtimestamp(t, *args, **kwargs)

        windows = types.SimpleNamespace(datetime=WindowsDatetime)
        with unittest.mock.patch.object(dh_time, "datetime", windows):
            with unittest.mock.patch.object(
                dh_time, "_WINDOWS_FROMTIMESTAMP_LIMITED", True
            ):
                for dt in (
                    _JDateTimeUtils.parseInstant("1969-07-20T20:17:40Z"),
                    _JDateTimeUtils.parseZonedDateTime("1969-07-20T20:17:40Z"),
                ):
                    with self.subTest(dt=str(dt)):
                        with self.assertRaises(DHError) as cm:
                            to_datetime(dt)
                        self.assertIn("Python 3.15", str(cm.exception))
                later = _JDateTimeUtils.parseInstant("2021-12-10T14:21:17Z")
                self.assertEqual(
                    to_datetime(later),
                    datetime.datetime.fromtimestamp(1639146077),
                )
            # Elsewhere, the OSError is reported as before
            with unittest.mock.patch.object(
                dh_time, "_WINDOWS_FROMTIMESTAMP_LIMITED", False
            ):
                with self.assertRaises(DHError) as cm:
                    to_datetime(_JDateTimeUtils.parseInstant("1969-07-20T20:17:40Z"))
                self.assertNotIn("Python 3.15", str(cm.exception))
                self.assertIsInstance(cm.exception.__cause__, OSError)

    def test_to_pd_timestamp(self):
        target = pd.Timestamp(
            year=2021,
            month=12,
            day=10,
            hour=14,
            minute=21,
            second=17,
            microsecond=123456,
            nanosecond=789,
        )

        dt = _JDateTimeUtils.parseInstant("2021-12-10T14:21:17.123456789Z")
        dt = to_pd_timestamp(dt)
        self.assertEqual(dt, target)

        dt = _JDateTimeUtils.parseZonedDateTime("2021-12-10T14:21:17.123456789Z")
        dt = to_pd_timestamp(dt)
        self.assertEqual(dt, target)

        dt = to_pd_timestamp(None)
        self.assertEqual(dt, None)

        with self.assertRaises(TypeError):
            to_pd_timestamp(False)

    def test_to_np_datetime64(self):
        target = np.datetime64("2021-12-10T14:21:17.123456Z")

        dt = _JDateTimeUtils.parseInstant("2021-12-10T14:21:17.123456Z")
        dt = to_np_datetime64(dt)
        self.assertEqual(dt, target)

        dt = _JDateTimeUtils.parseZonedDateTime("2021-12-10T14:21:17.123456Z")
        dt = to_np_datetime64(dt)
        self.assertEqual(dt, target)

        dt = to_np_datetime64(None)
        self.assertEqual(dt, None)

        with self.assertRaises(TypeError):
            to_np_datetime64(False)
            self.fail("Expected TypeError")

    def test_to_timedelta(self):
        target = datetime.timedelta(
            hours=1, minutes=2, seconds=3, milliseconds=4, microseconds=5
        )

        d = _JDateTimeUtils.parseDuration("PT1H2M3.004005S")
        dt = to_timedelta(d)
        self.assertEqual(dt, target)

        target = datetime.timedelta(days=2)
        d = _JDateTimeUtils.parsePeriod("P2D")
        dt = to_timedelta(d)
        self.assertEqual(dt, target)

        target = datetime.timedelta(days=14)
        d = _JDateTimeUtils.parsePeriod("P2W")
        dt = to_timedelta(d)
        self.assertEqual(dt, target)

        d = to_timedelta(None)
        self.assertEqual(d, None)

        d = _JDateTimeUtils.parsePeriod("P1Y")
        with self.assertRaises(ValueError):
            to_timedelta(d)
            self.fail("Expected ValueError")

        d = _JDateTimeUtils.parsePeriod("P1M")
        with self.assertRaises(ValueError):
            to_timedelta(d)
            self.fail("Expected ValueError")

        with self.assertRaises(TypeError):
            to_timedelta(False)
            self.fail("Expected TypeError")

    def test_to_pd_timedelta(self):
        target = pd.Timedelta(
            hours=1, minutes=2, seconds=3, milliseconds=4, microseconds=5
        )

        d = _JDateTimeUtils.parseDuration("PT1H2M3.004005S")
        dt = to_pd_timedelta(d)
        self.assertEqual(dt, target)

        target = datetime.timedelta(days=2)
        d = _JDateTimeUtils.parsePeriod("P2D")
        dt = to_pd_timedelta(d)
        self.assertEqual(dt, target)

        target = datetime.timedelta(days=14)
        d = _JDateTimeUtils.parsePeriod("P2W")
        dt = to_pd_timedelta(d)
        self.assertEqual(dt, target)

        d = to_pd_timedelta(None)
        self.assertEqual(d, None)

        d = _JDateTimeUtils.parsePeriod("P1Y")
        with self.assertRaises(ValueError):
            to_pd_timedelta(d)
            self.fail("Expected ValueError")

        d = _JDateTimeUtils.parsePeriod("P1M")
        with self.assertRaises(ValueError):
            to_pd_timedelta(d)
            self.fail("Expected ValueError")

        with self.assertRaises(TypeError):
            to_pd_timedelta(False)
            self.fail("Expected TypeError")

    def test_to_np_timedelta64(self):
        target = (
            np.timedelta64(1, "h")
            + np.timedelta64(2, "m")
            + np.timedelta64(3, "s")
            + np.timedelta64(4, "ms")
            + np.timedelta64(5, "us")
        )

        d = _JDateTimeUtils.parseDuration("PT1H2M3.004005S")
        dt = to_np_timedelta64(d)
        self.assertEqual(dt, target)

        target = np.timedelta64(2, "D")
        d = _JDateTimeUtils.parsePeriod("P2D")
        dt = to_np_timedelta64(d)
        self.assertEqual(dt, target)

        target = np.timedelta64(14, "D")
        d = _JDateTimeUtils.parsePeriod("P2W")
        dt = to_np_timedelta64(d)
        self.assertEqual(dt, target)

        d = to_np_timedelta64(None)
        self.assertEqual(d, None)

        target = np.timedelta64(2, "Y")
        d = _JDateTimeUtils.parsePeriod("P2Y")
        dt = to_np_timedelta64(d)
        self.assertEqual(dt, target)

        target = np.timedelta64(2, "M")
        d = _JDateTimeUtils.parsePeriod("P2M")
        dt = to_np_timedelta64(d)
        self.assertEqual(dt, target)

        target = np.timedelta64(0, "D")
        d = _JDateTimeUtils.parsePeriod("P0M")
        dt = to_np_timedelta64(d)
        self.assertEqual(dt, target)

        d = _JDateTimeUtils.parsePeriod("P1Y1M")
        with self.assertRaises(ValueError):
            to_np_timedelta64(d)
            self.fail("Expected ValueError")

        d = _JDateTimeUtils.parsePeriod("P1Y1D")
        with self.assertRaises(ValueError):
            to_np_timedelta64(d)
            self.fail("Expected ValueError")

        d = _JDateTimeUtils.parsePeriod("P1M1D")
        with self.assertRaises(ValueError):
            to_np_timedelta64(d)
            self.fail("Expected ValueError")

        with self.assertRaises(TypeError):
            to_np_timedelta64(False)
            self.fail("Expected TypeError")

    # endregion

    # region: Utilities

    def test_simple_date_format(self):
        s = "12/10/2021 14:21:17 CST"
        i = _JDateTimeUtils.parseInstant("2021-12-10T14:21:17 CT")
        sdf = simple_date_format("MM/dd/yyyy HH:mm:ss z")
        self.assertEqual(sdf.parse(s).toInstant(), i)

        with self.assertRaises(DHError):
            simple_date_format("junk")
            self.fail("Expected DHError")

    # endregion


if __name__ == "__main__":
    unittest.main()
