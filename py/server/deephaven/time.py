#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#

"""This module defines functions for handling Deephaven date/time data."""

import datetime
import math
import zoneinfo
from typing import Literal, TypeAlias

import jpy
import numpy
import pandas

try:
    import pytz
except ImportError:
    pytz = None  # type: ignore[assignment]

from deephaven import DHError
from deephaven.dtypes import (
    Duration,
    Instant,
    LocalDate,
    LocalTime,
    Period,
    TimeZone,
    ZonedDateTime,
)

_JDateTimeUtils = jpy.get_type("io.deephaven.time.DateTimeUtils")
_JPythonTimeComponents = jpy.get_type(
    "io.deephaven.integrations.python.PythonTimeComponents"
)
_JLocalDate = jpy.get_type("java.time.LocalDate")
_JLocalTime = jpy.get_type("java.time.LocalTime")
_JInstant = jpy.get_type("java.time.Instant")
_JZoneId = jpy.get_type("java.time.ZoneId")
_JZonedDateTime = jpy.get_type("java.time.ZonedDateTime")
_JDuration = jpy.get_type("java.time.Duration")
_JPeriod = jpy.get_type("java.time.Period")
_JSimpleDateFormat = jpy.get_type("java.text.SimpleDateFormat")

_NANOS_PER_SECOND = 1000000000
_NANOS_PER_MICRO = 1000

TimeZoneLike: TypeAlias = (
    TimeZone | str | datetime.tzinfo | datetime.datetime | pandas.Timestamp
)
"""A Union representing objects that can be coerced into a TimeZone."""

LocalDateLike: TypeAlias = (
    LocalDate
    | str
    | datetime.date
    | datetime.datetime
    | numpy.datetime64
    | pandas.Timestamp
)
"""A Union representing objects that can be coerced into a LocalDate."""

LocalTimeLike: TypeAlias = (
    LocalTime
    | int
    | str
    | datetime.time
    | datetime.datetime
    | numpy.datetime64
    | pandas.Timestamp
)
"""A Union representing objects that can be coerced into a LocalTime."""

InstantLike: TypeAlias = (
    Instant | int | str | datetime.datetime | numpy.datetime64 | pandas.Timestamp
)
"""A Union representing objects that can be coerced into an Instant."""

ZonedDateTimeLike: TypeAlias = (
    ZonedDateTime | str | datetime.datetime | numpy.datetime64 | pandas.Timestamp
)
"""A Union representing objects that can be coerced into a ZonedDateTime."""

DurationLike: TypeAlias = (
    Duration | int | str | datetime.timedelta | numpy.timedelta64 | pandas.Timedelta
)
"""A Union representing objects that can be coerced into a Duration."""

PeriodLike: TypeAlias = (
    Period | str | datetime.timedelta | numpy.timedelta64 | pandas.Timedelta
)
"""A Union representing objects that can be coerced into a Period."""

# region Clock


def dh_now(system: bool = False, resolution: Literal["ns", "ms"] = "ns") -> Instant:
    """Provides the current datetime according to the current Deephaven clock.

    Query strings should use the built-in "now" function instead of this function.
    The build-in "now" function is pure Java and will be more efficient
    because fewer Java/Python boundary crossings will be needed.

    Args:
        system (bool): True to use the system clock; False to use the default clock.  Under most circumstances,
            the default clock will return the current system time, but during replay simulations, the default
            clock can return the replay time.
        resolution (Literal["ns", "ms"]): The resolution of the returned time.  The default "ns" will return nanosecond resolution times
            if possible. "ms" will return millisecond resolution times.

    Returns:
        Instant

    Raises:
        DHError, TypeError
    """
    try:
        if resolution == "ns":
            if system:
                return _JDateTimeUtils.nowSystem()
            else:
                return _JDateTimeUtils.now()
        elif resolution == "ms":
            if system:
                return _JDateTimeUtils.nowSystemMillisResolution()
            else:
                return _JDateTimeUtils.nowMillisResolution()
        else:
            raise TypeError("Unsupported time resolution: " + resolution)
    except TypeError as e:
        raise e
    except Exception as e:
        raise DHError(e) from e


def dh_today(tz: TimeZone | None = None) -> str:
    """Provides the current date string according to the current Deephaven clock.
    Under most circumstances, this method will return the date according to current system time,
    but during replay simulations, this method can return the date according to replay time.

    Query strings should use the built-in "today" function instead of this function.
    The build-in "today" function is pure Java and will be more efficient
    because fewer Java/Python boundary crossings will be needed.

    Args:
        tz (TimeZone | None): Time zone to use when determining the date.
            If None is provided, the Deephaven system default time zone is used.

    Returns:
        Date string

    Raises:
        DHError
    """
    try:
        if tz is None:
            tz = _JDateTimeUtils.timeZone()

        return _JDateTimeUtils.today(tz)
    except Exception as e:
        raise DHError(e) from e


def dh_time_zone() -> TimeZone:
    """Provides the current Deephaven system time zone.

    Query strings should use the built-in "timeZone" function instead of this function.
    The build-in "timeZone" function is pure Java and will be more efficient
    because fewer Java/Python boundary crossings will be needed.

    Returns:
        TimeZone

    Raises:
        DHError
    """
    try:
        return _JDateTimeUtils.timeZone()
    except Exception as e:
        raise DHError(e) from e


# endregion


# region Time Zone


def time_zone_alias_add(alias: str, tz: str) -> None:
    """Adds a new time zone alias.

    Args:
        alias (str): Alias name.
        tz (str): Time zone name.

    Returns:
        None

    Raises:
        DHError
    """
    try:
        return _JDateTimeUtils.timeZoneAliasAdd(alias, tz)
    except Exception as e:
        raise DHError(e) from e


def time_zone_alias_rm(alias: str) -> bool:
    """Removes a time zone alias.

    Args:
        alias (str): Alias name.

    Returns:
        True if the alias was present; False if the alias was not present.

    Raises:
        DHError
    """
    try:
        return _JDateTimeUtils.timeZoneAliasRm(alias)
    except Exception as e:
        raise DHError(e) from e


# endregion


# region Conversions: Python To Java


def _tzinfo_to_j_time_zone(tzi: datetime.tzinfo | None = None) -> TimeZone:
    """
    Converts a Python time zone to a Java TimeZone.

    Args:
        tzi (datetime.tzinfo | None): time zone info

    Returns:
        Java TimeZone
    """

    if not tzi:
        return None

    # Handle pytz time zones
    if pytz and isinstance(tzi, pytz.tzinfo.BaseTzInfo):
        return _JDateTimeUtils.parseTimeZone(tzi.zone)

    # Handle zoneinfo time zones
    if isinstance(tzi, zoneinfo.ZoneInfo):
        return _JDateTimeUtils.parseTimeZone(tzi.key)

    # Handle constant UTC offset time zones (datetime.timezone)

    if isinstance(tzi, datetime.timezone):
        offset = tzi.utcoffset(None)

        if offset is None:
            raise ValueError("Unable to determine the time zone UTC offset")

        if not offset:
            return _JDateTimeUtils.parseTimeZone("UTC")

        if offset.microseconds != 0 or offset.seconds % 60 != 0:
            raise ValueError(
                f"Unsupported time zone offset contains fractions of a minute: {offset}"
            )

        ts = offset.total_seconds()

        if ts >= 0:
            sign = "+"
        else:
            sign = "-"
            ts = -ts

        hours = int(ts / 3600)
        minutes = int((ts % 3600) / 60)
        return _JDateTimeUtils.parseTimeZone(f"UTC{sign}{hours:02d}:{minutes:02d}")

    details = "\n\t".join(
        [f"type={type(tzi).mro()}"]
        + [
            f"obj.{attr}={getattr(tzi, attr)}"
            for attr in dir(tzi)
            if not attr.startswith("_")
        ]
    )
    raise TypeError(
        f"Unsupported conversion: {str(type(tzi))} -> TimeZone\n\tDetails:\n\t{details}"
    )


def to_j_time_zone(tz: TimeZoneLike | None) -> TimeZone | None:
    """
    Converts a time zone value to a Java TimeZone.
    Time zone values can be None, a Java TimeZone, a string, a datetime.tzinfo, a datetime.datetime,
    or a pandas.Timestamp.

    Args:
        tz (TimeZoneLike | None): A time zone value.
            If None is provided, None is returned.
            If a string is provided, it is parsed as a time zone name.

    Returns:
        TimeZone

    Raises:
        DHError, TypeError
    """
    try:
        if tz is None or pandas.isnull(tz):  # type: ignore[arg-type]
            return None
        elif isinstance(tz, TimeZone.j_type):
            return tz
        elif isinstance(tz, str):
            return _JDateTimeUtils.parseTimeZone(tz)
        elif isinstance(tz, datetime.tzinfo):
            return _tzinfo_to_j_time_zone(tz)
        elif isinstance(tz, datetime.datetime):
            tzi = tz.tzinfo
            rst = _tzinfo_to_j_time_zone(tzi)

            if not rst:
                raise ValueError("datetime is not time zone aware")

            return rst
        else:
            raise TypeError("Unsupported conversion: " + str(type(tz)) + " -> TimeZone")
    except TypeError as e:
        raise e
    except Exception as e:
        raise DHError(e) from e


def to_j_local_date(dt: LocalDateLike | None) -> LocalDate | None:
    """
    Converts a date time value to a Java LocalDate.
    Date time values can be None, a Java LocalDate, a string, a datetime.date, a datetime.datetime,
    a numpy.datetime64, or a pandas.Timestamp.

    Date strings can be formatted according to the ISO 8601 date time format as 'YYYY-MM-DD'.

    Args:
        dt (LocalDateLike | None): A date time value. If None is provided, None is returned.

    Returns:
        LocalDate

    Raises:
        DHError, TypeError
    """

    try:
        if dt is None or pandas.isnull(dt):
            return None
        elif isinstance(dt, LocalDate.j_type):
            return dt
        elif isinstance(dt, str):
            return _JDateTimeUtils.parseLocalDate(dt)
        elif (
            isinstance(dt, datetime.date)
            or isinstance(dt, datetime.datetime)
            or isinstance(dt, pandas.Timestamp)
        ):
            return _JLocalDate.of(dt.year, dt.month, dt.day)
        elif isinstance(dt, numpy.datetime64):
            return to_j_local_date(dt.astype(datetime.date))
        else:
            raise TypeError(
                "Unsupported conversion: " + str(type(dt)) + " -> LocalDate"
            )
    except TypeError as e:
        raise e
    except Exception as e:
        raise DHError(e) from e


def to_j_local_time(dt: LocalTimeLike | None) -> LocalTime | None:
    """
    Converts a date time value to a Java LocalTime.
    Date time values can be None, a Java LocalTime, an int, a string, a datetime.time, a datetime.datetime,
    a numpy.datetime64, or a pandas.Timestamp.

    int values are the number of nanoseconds since the start of the day.

    Time strings can be formatted as 'hh:mm:ss[.nnnnnnnnn]'.

    Args:
        dt (LocalTimeLike | None): A date time value.  If None is provided, None is returned.

    Returns:
        LocalTime

    Raises:
        DHError, TypeError
    """

    try:
        if dt is None or pandas.isnull(dt):  # type: ignore[arg-type]
            return None
        elif isinstance(dt, LocalTime.j_type):
            return dt
        elif isinstance(dt, int) and not isinstance(dt, bool):
            return _JLocalTime.ofNanoOfDay(dt)
        elif isinstance(dt, str):
            return _JDateTimeUtils.parseLocalTime(dt)
        elif isinstance(dt, pandas.Timestamp):
            return _JLocalTime.of(
                dt.hour,
                dt.minute,
                dt.second,
                dt.microsecond * _NANOS_PER_MICRO + dt.nanosecond,
            )
        elif isinstance(dt, datetime.time) or isinstance(dt, datetime.datetime):
            return _JLocalTime.of(
                dt.hour, dt.minute, dt.second, dt.microsecond * _NANOS_PER_MICRO
            )
        elif isinstance(dt, numpy.datetime64):
            # Conversion only supports micros resolution
            return to_j_local_time(dt.astype(datetime.time))
        else:
            raise TypeError(
                "Unsupported conversion: " + str(type(dt)) + " -> LocalTime"
            )
    except TypeError as e:
        raise e
    except Exception as e:
        raise DHError(e) from e


def to_j_instant(dt: InstantLike | None) -> Instant | None:
    """
    Converts a date time value to a Java Instant.
    Date time values can be None, a Java Instant, an int, a string, a datetime.datetime,
    a numpy.datetime64, or a pandas.Timestamp.

    int values are the number of nanoseconds since the Epoch.

    Instant strings can be formatted according to the ISO 8601 date time format
    'yyyy-MM-ddThh:mm:ss[.SSSSSSSSS] TZ' and others.
    Additionally, date time strings can be integer values that are nanoseconds, microseconds, milliseconds, or seconds
    from the Epoch.  Expected date ranges are used to infer the units.

    Args:
        dt (InstantLike | None): A date time value. If None is provided, None is returned.

    Returns:
        Instant

    Raises:
        DHError, TypeError
    """
    try:
        if dt is None or pandas.isnull(dt):
            return None
        elif isinstance(dt, Instant.j_type):
            return dt
        elif isinstance(dt, int) and not isinstance(dt, bool):
            return _JDateTimeUtils.epochNanosToInstant(dt)
        elif isinstance(dt, str):
            return _JDateTimeUtils.parseInstant(dt)
        elif isinstance(dt, datetime.datetime):
            epoch_time = dt.timestamp()
            epoch_sec = int(epoch_time)
            nanos = int((epoch_time - epoch_sec) * _NANOS_PER_SECOND)
            return _JInstant.ofEpochSecond(epoch_sec, nanos)
        elif isinstance(dt, numpy.datetime64):
            epoch_nanos = dt.astype("datetime64[ns]").astype(numpy.int64)
            epoch_sec, nanos = divmod(epoch_nanos, _NANOS_PER_SECOND)
            return _JInstant.ofEpochSecond(int(epoch_sec), int(nanos))
        elif isinstance(dt, pandas.Timestamp):
            return _JDateTimeUtils.epochNanosToInstant(dt.value)
        else:
            raise TypeError("Unsupported conversion: " + str(type(dt)) + " -> Instant")
    except TypeError as e:
        raise e
    except Exception as e:
        raise DHError(e) from e


def to_j_zdt(dt: ZonedDateTimeLike | None) -> ZonedDateTime | None:
    """
    Converts a date time value to a Java ZonedDateTime.
    Date time values can be None, a Java ZonedDateTime, a string, a datetime.datetime,
    a numpy.datetime64, or a pandas.Timestamp.

    Date time strings can be formatted according to the ISO 8601 date time format
    ``'yyyy-MM-ddThh:mm:ss[.SSSSSSSSS] TZ'`` and others.

    Converting a datetime.datetime or pandas.Timestamp to a ZonedDateTime will use the datetime's timezone information.
    Converting a numpy.datetime64 to a ZonedDateTime will use the Deephaven default time zone.

    Args:
        dt (ZonedDateTimeLike | None): A date time value. If None is provided, None is returned.

    Returns:
        ZonedDateTime

    Raises:
        DHError, TypeError
    """
    try:
        if dt is None or pandas.isnull(dt):
            return None
        elif isinstance(dt, ZonedDateTime.j_type):
            return dt
        elif isinstance(dt, str):
            return _JDateTimeUtils.parseZonedDateTime(dt)
        elif isinstance(dt, datetime.datetime) or isinstance(dt, pandas.Timestamp):
            instant = to_j_instant(dt)
            tz = to_j_time_zone(dt.tzinfo)

            if tz is None:
                tz = dh_time_zone()

            return _JZonedDateTime.ofInstant(instant, tz)
        elif isinstance(dt, numpy.datetime64):
            instant = to_j_instant(dt)
            tz = _JDateTimeUtils.timeZone()
            return _JZonedDateTime.ofInstant(instant, tz)
        else:
            raise TypeError(
                "Unsupported conversion: " + str(type(dt)) + " -> ZonedDateTime"
            )
    except TypeError as e:
        raise e
    except Exception as e:
        raise DHError(e) from e


def to_j_duration(dt: DurationLike | None) -> Duration | None:
    """
    Converts a time duration value to a Java Duration,
    which is a unit of time in terms of clock time (24-hour days, hours, minutes, seconds, and nanoseconds).
    Time duration values can be None, a Java Duration, an int, a string, a datetime.timedelta, a numpy.timedelta64,
    or a pandas.Timedelta.

    int values are nanoseconds.

    Duration strings can be formatted according to the ISO-8601 duration format as '[-]PnDTnHnMn.nS', where the
    coefficients can be positive or negative.  Zero coefficients can be omitted.  Optionally, the string can
    begin with a negative sign.

    Examples:
        |    "PT20.345S" -- parses as "20.345 seconds"
        |    "PT15M"     -- parses as "15 minutes" (where a minute is 60 seconds)
        |    "PT10H"     -- parses as "10 hours" (where an hour is 3600 seconds)
        |    "P2D"       -- parses as "2 days" (where a day is 24 hours or 86400 seconds)
        |    "P2DT3H4M"  -- parses as "2 days, 3 hours and 4 minutes"
        |    "PT-6H3M"    -- parses as "-6 hours and +3 minutes"
        |    "-PT6H3M"    -- parses as "-6 hours and -3 minutes"
        |    "-PT-6H+3M"  -- parses as "+6 hours and -3 minutes"

    Args:
        dt (DurationLike | None): A time duration value. If None is provided, None is returned.

    Returns:
        Duration

    Raises:
        DHError, TypeError
    """
    try:
        if dt is None or pandas.isnull(dt):
            return None
        elif isinstance(dt, Duration.j_type):
            return dt
        elif isinstance(dt, int) and not isinstance(dt, bool):
            return _JDuration.ofNanos(dt)
        elif isinstance(dt, str):
            return _JDateTimeUtils.parseDuration(dt)
        elif isinstance(dt, pandas.Timedelta):
            return _JDuration.ofNanos(dt.value)
        elif isinstance(dt, datetime.timedelta):
            nanos = int((dt / datetime.timedelta(microseconds=1)) * _NANOS_PER_MICRO)
            return _JDuration.ofNanos(nanos)
        elif isinstance(dt, numpy.timedelta64):
            nanos = int(dt.astype("timedelta64[ns]").astype(numpy.int64))
            return _JDuration.ofNanos(nanos)
        else:
            raise TypeError("Unsupported conversion: " + str(type(dt)) + " -> Duration")
    except TypeError as e:
        raise e
    except Exception as e:
        raise DHError(e) from e


def to_j_period(dt: PeriodLike | None) -> Period | None:
    """
    Converts a time duration value to a Java Period,
    which is a unit of time in terms of calendar time (days, weeks, months, years, etc.).
    Time duration values can be None, a Java Period, a string, a datetime.timedelta, a numpy.timedelta64,
    or a pandas.Timedelta.

    Period strings can be formatted according to the ISO-8601 duration format as 'PnYnMnD' and 'PnW', where the
    coefficients can be positive or negative.  Zero coefficients can be omitted.  Optionally, the string can
    begin with a negative sign.

    Examples:
        |    "P2Y"             -- 2 Years
        |    "P3M"             -- 3 Months
        |    "P4W"             -- 4 Weeks
        |    "P5D"             -- 5 Days
        |    "P1Y2M3D"         -- 1 Year, 2 Months, 3 Days
        |    "P-1Y2M"          -- -1 Year, 2 Months
        |    "-P1Y2M"          -- -1 Year, -2 Months

    Args:
        dt (PeriodLike | None): A Python period or period string. If None is provided, None is returned.

    Returns:
        Period

    Raises:
        DHError, TypeError, ValueError
    """
    try:
        if dt is None or pandas.isnull(dt):
            return None
        elif isinstance(dt, Period.j_type):
            return dt
        elif isinstance(dt, str):
            return _JDateTimeUtils.parsePeriod(dt)
        elif isinstance(dt, pandas.Timedelta):
            if dt.seconds or dt.microseconds or dt.nanoseconds:
                raise ValueError(
                    "Unsupported conversion: "
                    + str(type(dt))
                    + " -> Period: Periods must only be days or weeks"
                )
            elif dt.days:
                return _JPeriod.ofDays(dt.days)
            else:
                raise ValueError(
                    "Unsupported conversion: " + str(type(dt)) + " -> Period"
                )
        elif isinstance(dt, datetime.timedelta):
            if dt.seconds or dt.microseconds:
                raise ValueError(
                    "Unsupported conversion: "
                    + str(type(dt))
                    + " -> Period: Periods must only be days or weeks"
                )
            elif dt.days:
                return _JPeriod.ofDays(dt.days)
            else:
                raise ValueError(
                    "Unsupported conversion: " + str(type(dt)) + " -> Period"
                )
        elif isinstance(dt, numpy.timedelta64):
            data = numpy.datetime_data(dt)
            units = data[0]
            value = int(dt.astype(numpy.int64))

            if units == "D":
                return _JPeriod.ofDays(value)
            elif units == "W":
                return _JPeriod.ofDays(value * 7)
            elif units == "M":
                return _JPeriod.ofMonths(value)
            elif units == "Y":
                return _JPeriod.ofYears(value)
            else:
                raise ValueError(
                    "Unsupported conversion: "
                    + str(type(dt))
                    + " -> Period: numpy.datetime64 must have units of 'D', 'W', 'M', or 'Y'"
                )
        else:
            raise TypeError("Unsupported conversion: " + str(type(dt)) + " -> Period")
    except ValueError as e:
        raise e
    except TypeError as e:
        raise e
    except Exception as e:
        raise DHError(e) from e


# endregion


# region Conversions: Java To Python


def to_date(dt: None | LocalDate | ZonedDateTime) -> datetime.date | None:
    """
    Converts a Java date time to a datetime.date.

    Args:
        dt (LocalDate | ZonedDateTime | None): A Java date time.
            If None is provided, None is returned.

    Returns:
        datetime.date

    Raises:
        DHError, TypeError
    """
    try:
        if dt is None:
            return None
        if isinstance(dt, LocalDate.j_type):
            year, month_value, day_of_month = (
                _JPythonTimeComponents.getLocalDateComponents(dt)
            )
            return datetime.date(year, month_value, day_of_month)
        if isinstance(dt, ZonedDateTime.j_type):
            year, month_value, day_of_month = (
                _JPythonTimeComponents.getLocalDateComponents(dt)
            )
            return datetime.date(year, month_value, day_of_month)
        else:
            raise TypeError(
                "Unsupported conversion: " + str(type(dt)) + " -> datetime.date"
            )
    except TypeError as e:
        raise e
    except Exception as e:
        raise DHError(e) from e


def to_time(dt: None | LocalTime | ZonedDateTime) -> datetime.time | None:
    """
    Converts a Java date time to a datetime.time.

    Args:
        dt (LocalTime | ZonedDateTime | None): A Java date time.
            If None is provided, None is returned.

    Returns:
        datetime.time

    Raises:
        DHError, TypeError
    """
    try:
        if dt is None:
            return None
        elif isinstance(dt, LocalTime.j_type):
            hour, minute, second, nano = _JPythonTimeComponents.getLocalTimeComponents(
                dt
            )
            return datetime.time(hour, minute, second, nano // _NANOS_PER_MICRO)
        elif isinstance(dt, ZonedDateTime.j_type):
            hour, minute, second, nano = _JPythonTimeComponents.getLocalTimeComponents(
                dt
            )
            return datetime.time(hour, minute, second, nano // _NANOS_PER_MICRO)
        else:
            raise TypeError(
                "Unsupported conversion: " + str(type(dt)) + " -> datetime.time"
            )
    except TypeError as e:
        raise e
    except Exception as e:
        raise DHError(e) from e


# Seconds in 400 Gregorian years. The calendar repeats exactly every 400 years.
_SECONDS_PER_400_YEARS = 146097 * 86400

# A winter and a summer time in a recent year (2025-01-15 and 2025-07-15, 12:00 UTC), for comparing time zones
_ZONE_CHECK_TIMESTAMPS = (1736942400, 1752580800)


def _jvm_zone_is_python_zone() -> bool:
    """Whether the JVM's default time zone gives the same UTC offsets as Python's local time zone, in a recent winter
    and summer. They normally do, since both come from the operating system's setting, unless one is overridden, for
    example with -Duser.timezone or TZ.

    Matching offsets don't prove the zones are the same: two zones can agree today and differ in the past. That only
    matters where Python's local zone has a history of its own, and _local_datetime only calls this when fromtimestamp
    fails, which is on Windows. There, Python's local zone is either the Windows time zone setting, which the JVM's
    default zone is derived from and which has no history before 1970, or a POSIX-style TZ such as EST5EDT, never an
    IANA zone such as America/Detroit."""
    rules = _JZoneId.systemDefault().getRules()
    for ts in _ZONE_CHECK_TIMESTAMPS:
        python_offset = datetime.datetime.fromtimestamp(ts).astimezone().utcoffset()
        jvm_offset = rules.getOffset(_JInstant.ofEpochSecond(ts)).getTotalSeconds()
        if python_offset is None or python_offset.total_seconds() != jvm_offset:
            return False
    return True


def _local_datetime(ts: float) -> datetime.datetime:
    """The local date time for an epoch timestamp, as datetime.datetime.fromtimestamp(ts) returns it, in Python's local
    time zone.

    On Windows, fromtimestamp can't convert times before 1970, and Windows has no history of a zone's UTC offset and
    daylight saving time rules for them. Those times use the JVM's rules for its default time zone, which has that
    history, when that zone matches Python's local zone. Otherwise they are shifted by whole 400-year cycles into the
    range fromtimestamp handles, converted there, and shifted back, which keeps the date right but applies the rules
    of the shifted year."""
    try:
        return datetime.datetime.fromtimestamp(ts)
    except (OSError, OverflowError, ValueError):
        # Split ts into whole seconds and microseconds the way fromtimestamp does: round half to even, then carry
        frac, whole = math.modf(ts)
        seconds, micros = int(whole), round(frac * 1_000_000)
        if micros >= 1_000_000:
            seconds, micros = seconds + 1, micros - 1_000_000
        elif micros < 0:
            seconds, micros = seconds - 1, micros + 1_000_000
        if _jvm_zone_is_python_zone():
            zdt = _JInstant.ofEpochSecond(seconds).atZone(_JZoneId.systemDefault())
            year, month, day = _JPythonTimeComponents.getLocalDateComponents(zdt)
            hour, minute, second, _ = _JPythonTimeComponents.getLocalTimeComponents(zdt)
            # fold=1 marks the second occurrence of a local time repeated when the clocks go back, as fromtimestamp sets
            fold = int(zdt.withEarlierOffsetAtOverlap().toEpochSecond() != seconds)
            return datetime.datetime(
                year, month, day, hour, minute, second, micros, fold=fold
            )
        cycles = -(seconds // _SECONDS_PER_400_YEARS)
        shifted = datetime.datetime.fromtimestamp(
            seconds + cycles * _SECONDS_PER_400_YEARS
        )
        return shifted.replace(year=shifted.year - 400 * cycles, microsecond=micros)


def to_datetime(dt: None | Instant | ZonedDateTime) -> datetime.datetime | None:
    """
    Converts a Java date time to a datetime.datetime.

    Args:
        dt (Instant | ZonedDateTime | None): A Java date time.
            If None is provided, None is returned.

    Returns:
        datetime.datetime

    Raises:
        DHError, TypeError
    """
    try:
        if dt is None:
            return None
        elif isinstance(dt, Instant.j_type):
            epoch_second, nano = _JPythonTimeComponents.getInstantComponents(dt)
            ts = epoch_second + (nano / _NANOS_PER_SECOND)
            return _local_datetime(ts)
        elif isinstance(dt, ZonedDateTime.j_type):
            epoch_second, nano = _JPythonTimeComponents.getInstantComponents(dt)
            ts = epoch_second + (nano / _NANOS_PER_SECOND)
            return _local_datetime(ts)
        else:
            raise TypeError(
                "Unsupported conversion: " + str(type(dt)) + " -> datetime.datetime"
            )
    except TypeError as e:
        raise e
    except Exception as e:
        raise DHError(e) from e


def to_pd_timestamp(
    dt: None | Instant | ZonedDateTime,
) -> pandas.Timestamp | None:
    """
    Converts a Java date time to a pandas.Timestamp.

    Args:
        dt (Instant | ZonedDateTime | None): A Java date time.
            If None is provided, None is returned.

    Returns:
        pandas.Timestamp

    Raises:
        DHError, TypeError
    """
    try:
        if dt is None:
            return None
        elif isinstance(dt, Instant.j_type) or isinstance(dt, ZonedDateTime.j_type):
            ts = _JDateTimeUtils.epochNanos(dt)
            return pandas.Timestamp(ts_input=ts, unit="ns")
        else:
            raise TypeError(
                "Unsupported conversion: " + str(type(dt)) + " -> pandas.Timestamp"
            )
    except TypeError as e:
        raise e
    except Exception as e:
        raise DHError(e) from e


def to_np_datetime64(
    dt: None | Instant | ZonedDateTime,
) -> numpy.datetime64 | None:
    """
    Converts a Java date time to a numpy.datetime64.

    Args:
        dt (Instant | ZonedDateTime | None): A Java date time.
            If None is provided, None is returned.

    Returns:
        numpy.datetime64

    Raises:
        DHError, TypeError
    """
    try:
        if dt is None:
            return None
        elif isinstance(dt, Instant.j_type):
            epoch_second, nano = _JPythonTimeComponents.getInstantComponents(dt)
            ts = epoch_second * _NANOS_PER_SECOND + nano
            return numpy.datetime64(ts, "ns")
        elif isinstance(dt, ZonedDateTime.j_type):
            epoch_second, nano = _JPythonTimeComponents.getInstantComponents(dt)
            ts = epoch_second * _NANOS_PER_SECOND + nano
            return numpy.datetime64(ts, "ns")
        else:
            raise TypeError(
                "Unsupported conversion: " + str(type(dt)) + " -> datetime.datetime"
            )
    except TypeError as e:
        raise e
    except Exception as e:
        raise DHError(e) from e


def to_timedelta(dt: None | Duration) -> datetime.timedelta | None:
    """
    Converts a Java time duration to a datetime.timedelta.

    Args:
        dt (Duration | None): A Java time duration.  If None is provided, None is returned.

    Returns:
        datetime.timedelta

    Raises:
        DHError, TypeError, ValueError
    """
    try:
        if dt is None:
            return None
        elif isinstance(dt, Duration.j_type):
            seconds, nano = _JPythonTimeComponents.getDurationComponents(dt)
            return datetime.timedelta(
                seconds=seconds, microseconds=nano // _NANOS_PER_MICRO
            )
        elif isinstance(dt, Period.j_type):
            y, m, d = _JPythonTimeComponents.getPeriodComponents(dt)

            if y or m:
                raise ValueError(
                    "Unsupported conversion: "
                    + str(type(dt))
                    + " -> datetime.timedelta: Periods must only be days or weeks"
                )

            return datetime.timedelta(days=d)
        else:
            raise TypeError(
                "Unsupported conversion: " + str(type(dt)) + " -> datetime.timedelta"
            )
    except ValueError as e:
        raise e
    except TypeError as e:
        raise e
    except Exception as e:
        raise DHError(e) from e


def to_pd_timedelta(dt: None | Duration) -> pandas.Timedelta | None:
    """
    Converts a Java time duration to a pandas.Timedelta.

    Args:
        dt (Duration | None): A Java time duration.  If None is provided, None is returned.

    Returns:
        pandas.Timedelta

    Raises:
        DHError, TypeError, ValueError
    """
    try:
        if dt is None:
            return None
        elif isinstance(dt, Duration.j_type):
            seconds, nano = _JPythonTimeComponents.getDurationComponents(dt)
            micros, nanos = divmod(nano, _NANOS_PER_MICRO)
            return pandas.Timedelta(
                seconds=seconds,
                microseconds=micros,
                nanoseconds=nanos,  # type: ignore[call-arg]
            )
        elif isinstance(dt, Period.j_type):
            y, m, d = _JPythonTimeComponents.getPeriodComponents(dt)

            if y or m:
                raise ValueError(
                    "Unsupported conversion: "
                    + str(type(dt))
                    + " -> datetime.timedelta: Periods must only be days or weeks"
                )

            return pandas.Timedelta(days=d)
        else:
            raise TypeError(
                "Unsupported conversion: " + str(type(dt)) + " -> pandas.Timedelta"
            )
    except ValueError as e:
        raise e
    except TypeError as e:
        raise e
    except Exception as e:
        raise DHError(e) from e


def to_np_timedelta64(dt: None | Duration | Period) -> numpy.timedelta64 | None:
    """
    Converts a Java time durationto a numpy.timedelta64.

    Args:
        dt (Duration | Period | None): A Java time period.  If None is provided, None is returned.

    Returns:
        numpy.timedelta64

    Raises:
        DHError, TypeError, ValueError
    """
    try:
        if dt is None:
            return None
        elif isinstance(dt, Duration.j_type):
            return numpy.timedelta64(dt.toNanos(), "ns")
        elif isinstance(dt, Period.j_type):
            y, m, d = _JPythonTimeComponents.getPeriodComponents(dt)

            count = (1 if d else 0) + (1 if m else 0) + (1 if y else 0)

            if count == 0:
                return numpy.timedelta64(0, "D")
            elif count > 1:
                raise ValueError(
                    "Unsupported conversion: "
                    + str(type(dt))
                    + " -> datetime.timedelta64: Periods must be days, months, or years"
                )
            elif y:
                return numpy.timedelta64(y, "Y")
            elif m:
                return numpy.timedelta64(m, "M")
            elif d:
                return numpy.timedelta64(d, "D")
            else:
                raise ValueError(
                    "Unsupported conversion: "
                    + str(type(dt))
                    + " -> datetime.timedelta64: ("
                    + dt
                    + ")"
                )
        else:
            raise TypeError(
                "Unsupported conversion: " + str(type(dt)) + " -> datetime.timedelta64"
            )
    except ValueError as e:
        raise e
    except TypeError as e:
        raise e
    except Exception as e:
        raise DHError(e) from e


# endregion

# region Utility


def simple_date_format(pattern: str) -> jpy.JType:
    """Creates a Java SimpleDateFormat from a date-time format pattern.

    This method is intended for use in Python code when a SimpleDateFormat is needed.
    It should not be used directly in query strings.
    The most common use case will use this function to construct a SimpleDateFormat
    in Python and then use the result in query strings.

    Args:
        pattern (str): A date-time format pattern string.

    Returns:
        JObject

    Raises:
        DHError
    """
    try:
        # Returning a Java object directly to avoid Python/Java boundary crossings in query strings
        return _JSimpleDateFormat(pattern)
    except Exception as e:
        raise DHError(e) from e


# endregion
