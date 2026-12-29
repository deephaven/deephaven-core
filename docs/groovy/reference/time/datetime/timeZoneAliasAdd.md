---
title: timeZoneAliasAdd
---

`timeZoneAliasAdd` adds a time zone alias, which is a short name to use in place of a full time zone name. For example, `ET` is a default alias for `America/New_York`. To learn more, see [Time zones and aliases](../../../conceptual/time-in-deephaven.md#time-zones-and-aliases).

> [!WARNING]
> Do not use this method in a table operation. It changes a setting for the whole server, and table operations should _never_ change server-wide settings.

## Syntax

```groovy syntax
timeZoneAliasAdd(alias, timeZone)
```

## Parameters

<ParamTable>
<Param name="alias" type="String">

The new alias. An alias that is already in use, or that is a full time zone name, causes an exception.

</Param>
<Param name="timeZone" type="String">

The full name of the time zone, such as `America/Puerto_Rico`. An unknown name causes an exception. Each time zone can have only one alias. A time zone that already has one causes an exception. To replace an alias, remove the old one first with [`timeZoneAliasRm`](./timeZoneAliasRm.md).

</Param>
</ParamTable>

## Returns

This method does not return a value.

## Examples

The following example adds an alias, and then uses it to get the time zone.

```groovy order=:log reset
timeZoneAliasAdd("PTR", "America/Puerto_Rico")

println timeZone("PTR")
```

The following example replaces the default alias `ET` with `NYC`.

```groovy order=:log reset
timeZoneAliasRm("ET")
timeZoneAliasAdd("NYC", "America/New_York")

println timeZone("NYC")
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [`timeZone`](./timeZone.md)
- [`timeZoneAliasRm`](./timeZoneAliasRm.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#timeZoneAliasAdd(java.lang.String,java.lang.String))
