---
title: timeZoneAliasRm
---

`timeZoneAliasRm` removes a time zone alias. It can remove an alias added with [`timeZoneAliasAdd`](./timeZoneAliasAdd.md) or a default alias, such as `ET`. To learn more, see [Time zones and aliases](../../../conceptual/time-in-deephaven.md#time-zones-and-aliases).

> [!WARNING]
> Do not use this method in a table operation. It changes a setting for the whole server, and table operations should _never_ change server-wide settings.

## Syntax

```groovy syntax
timeZoneAliasRm(alias)
```

## Parameters

<ParamTable>
<Param name="alias" type="String">

The alias to remove. Each time zone can have only one alias, so to replace an alias, remove it before adding the new one with [`timeZoneAliasAdd`](./timeZoneAliasAdd.md).

</Param>
</ParamTable>

## Returns

`true` if the alias was removed, or `false` if it did not exist.

## Examples

The following example removes the default alias `ET`. After that, [`parseTimeZoneQuiet`](./parseTimeZoneQuiet.md) returns `null` because `ET` is no longer a time zone name.

```groovy order=:log reset
println timeZoneAliasRm("ET")

println parseTimeZoneQuiet("ET")
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [`parseTimeZoneQuiet`](./parseTimeZoneQuiet.md)
- [`timeZoneAliasAdd`](./timeZoneAliasAdd.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#timeZoneAliasRm(java.lang.String))
