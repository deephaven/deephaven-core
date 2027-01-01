---
title: time_zone_alias_rm
---

`time_zone_alias_rm` removes a time zone alias. It can remove an alias added with [`time_zone_alias_add`](./time_zone_alias_add.md) or a default alias, such as `ET`. To learn more, see [Time zones and aliases](../../../conceptual/time-in-deephaven.md#time-zones-and-aliases).

> [!WARNING]
> Do not use this function in a table operation. It changes a setting for the whole server, and table operations should _never_ change server-wide settings.

## Syntax

```python syntax
time_zone_alias_rm(alias: str) -> bool
```

## Parameters

<ParamTable>
<Param name="alias" type="str">

The alias to remove. Each time zone can have only one alias, so to replace an alias, remove it before adding the new one with [`time_zone_alias_add`](./time_zone_alias_add.md).

</Param>
</ParamTable>

## Returns

`True` if the alias was removed, or `False` if it did not exist.

## Examples

The following example removes the default alias `MT`. The second call returns `False` because the alias no longer exists.

```python order=:log reset
from deephaven.time import time_zone_alias_rm

print(time_zone_alias_rm("MT"))
print(time_zone_alias_rm("MT"))
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [`time_zone_alias_add`](./time_zone_alias_add.md)
- [Pydoc](/core/pydoc/code/deephaven.time.html#deephaven.time.time_zone_alias_rm)
