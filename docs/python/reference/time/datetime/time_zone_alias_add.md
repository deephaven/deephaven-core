---
title: time_zone_alias_add
---

`time_zone_alias_add` adds a time zone alias, which is a short name to use in place of a full time zone name. For example, `ET` is a default alias for `America/New_York`. To learn more, see [Time zones and aliases](../../../conceptual/time-in-deephaven.md#time-zones-and-aliases).

> [!WARNING]
> Do not use this function in a table operation. It changes a setting for the whole server, and table operations should _never_ change server-wide settings.

## Syntax

```python syntax
time_zone_alias_add(alias: str, tz: str) -> None
```

## Parameters

<ParamTable>
<Param name="alias" type="str">

The new alias. An alias that is already in use, or that is a full time zone name, raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

</Param>
<Param name="tz" type="str">

The full name of the time zone, such as `America/Puerto_Rico`. An unknown name raises a `DHError`. Each time zone can have only one alias. A time zone that already has one raises a `DHError`. To replace an alias, remove the old one first with [`time_zone_alias_rm`](./time_zone_alias_rm.md).

</Param>
</ParamTable>

## Returns

`None`.

## Examples

The following example adds an alias, and then uses it to get the time zone.

```python order=:log reset
from deephaven.time import time_zone_alias_add, to_j_time_zone

time_zone_alias_add("PTR", "America/Puerto_Rico")

print(to_j_time_zone("PTR"))
```

The following example replaces the default alias `ET` with `NYC`.

```python order=:log reset
from deephaven.time import (
    time_zone_alias_add,
    time_zone_alias_rm,
    to_j_time_zone,
)

time_zone_alias_rm("ET")
time_zone_alias_add("NYC", "America/New_York")

print(to_j_time_zone("NYC"))
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [`time_zone_alias_rm`](./time_zone_alias_rm.md)
- [`to_j_time_zone`](./to_j_time_zone.md)
- [Pydoc](/core/pydoc/code/deephaven.time.html#deephaven.time.time_zone_alias_add)
