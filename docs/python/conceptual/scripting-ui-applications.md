---
title: How scripted UIs and applications work
---

With Deephaven, you can build a live dashboard the same way you build a query: by writing a Python script. There is no separate front-end project, no JavaScript, and no API for you to design between your data and your screen. Tables and plots in the dashboard update as their data changes, and controls such as pickers and sliders change what the dashboard shows.

This guide explains the ideas that make that work:

- How [`deephaven.ui`](/core/ui/docs/) describes a user interface
- Where your component code runs
- How a component stays current with live data
- How [Application Mode](../how-to-guides/application-mode.md) turns a script you ran into an application that is ready whenever the server is
- When to choose [`deephaven.ui`](/core/ui/docs/) over the [JS API](../how-to-guides/use-jsapi.md)

For step-by-step instructions, see the [`deephaven.ui` guide](../how-to-guides/deephaven-ui.md) and the [`deephaven.ui` chapter of the Crash Course](../getting-started/crash-course/deephaven-ui.md).

> [!NOTE]
> [`deephaven.ui`](/core/ui/docs/), the library that builds these dashboards, is a plugin. The `ghcr.io/deephaven/server` Docker image includes it. For other installations, see [Install and use plugins](../how-to-guides/install-use-plugins.md).

## A UI is a recipe, too

In Deephaven, a [table is a recipe, not a snapshot](./deephaven-mental-model.md#tables-are-recipes-not-data). You describe how to compute a result, and Deephaven keeps the result current as the data changes.

[`deephaven.ui`](/core/ui/docs/) applies the same idea to the user interface. A component is a Python function that returns a description of what to show: a heading here, a picker there, a table below them. It describes what the screen looks like for the current data and the current choices a user has made. It doesn't say how to change the screen from one state to the next. When the component's state, or data it reads into Python, changes, Deephaven runs the function again and works out what is different.

The following component shows prices for one stock symbol at a time. A picker chooses the symbol, the table shows that symbol's rows, and a line of text shows its latest price:

```python ticking-table order=null
from deephaven import time_table, ui

prices = time_table("PT1s").update(
    [
        "Sym = ii % 2 == 0 ? `AAPL` : `MSFT`",
        "Price = 100 + randomDouble(-5.0, 5.0)",
    ]
)


@ui.component
def price_watch():
    # The symbol the user has chosen, and a function that changes it
    symbol, set_symbol = ui.use_state("AAPL")

    # A table of that symbol's rows, and a table of its latest price
    filtered = ui.use_memo(lambda: prices.where(f"Sym = `{symbol}`"), [symbol])
    latest = ui.use_memo(lambda: filtered.tail(1).view("Price"), [filtered])

    # The latest price, read from the table
    last_price = ui.use_cell_data(latest)

    return ui.flex(
        ui.picker(
            "AAPL", "MSFT", label="Symbol", selected_key=symbol, on_change=set_symbol
        ),
        ui.text(
            "Waiting for data"
            if last_price is None
            else f"Latest price: {last_price:.2f}"
        ),
        ui.table(filtered),
        direction="column",
    )


watch = price_watch()
```

Nothing in this code updates the screen directly. [`use_state`](/core/ui/docs/hooks/use_state/) holds the chosen symbol, and choosing a new one calls `set_symbol`, which runs `price_watch` again with the new value. [`use_memo`](/core/ui/docs/hooks/use_memo/) keeps the filtered table from being rebuilt on every run, so it's created again only when the symbol changes. The rest is a description of the screen.

## Where the code runs

In many web frameworks, the user interface code runs in the browser and fetches data from a server. [`deephaven.ui`](/core/ui/docs/) works the other way around. Your component functions run on the Deephaven server, in Python, next to your tables. The browser draws whatever the server describes, and sends the events your component handles, such as a click or a new selection, back to the server.

This has some useful effects:

- **Your component can use anything the server can.** Tables, Python libraries, and other server-side code are directly available inside a component. There is no API to design and no data to copy into the browser first.
- **Each person who opens a component gets their own copy.** When you open `watch` from the **Panels** menu and a colleague opens it too, Deephaven runs `price_watch` separately for each of you. Each copy has its own state, so your choice of symbol doesn't change theirs.
- **The browser only draws.** Choosing a symbol sends a message to the server, the server runs the component again, and the browser draws the new result. You write the logic once, in Python.

For the details of how the server and the browser exchange these messages, see the [`deephaven.ui` architecture](/core/ui/docs/architecture/) page. For how Deephaven servers and clients relate in general, see [Servers and clients](./client-server-model.md).

## How a component stays live

A component built on a live table updates in two ways, and neither requires you to poll or refresh anything.

- **Tables and plots update in the browser.** When a component returns a table, such as [`ui.table(filtered)`](/core/ui/docs/components/table/) above, the browser displays it like any other Deephaven table. Changes arrive in the browser as the table updates, and the component doesn't need to run again.
- **Components run again when the data they read changes.** Hooks such as [`use_cell_data`](/core/ui/docs/hooks/use_cell_data/) and [`use_table_data`](/core/ui/docs/hooks/use_table_data/) read values from a table into your Python code. They listen to the table, so when an [update cycle](./table-update-model.md) changes it, the component runs again with the new values. In the example, this is how the latest price stays current.

Both paths come from the same place: the [update graph](./dag.md) that keeps every live table current. A component reads from that graph like any other query does, so there is no separate layer to keep in sync with your data.

Running a component again costs more than updating a table in place. The table hooks are best for small amounts of data, such as one value or a few rows. Display large or fast-changing tables with [`ui.table`](/core/ui/docs/components/table/) or a plot, and let the browser handle the updates.

## From a script you ran to an application you shipped

When you run code in the console, the tables and components it creates live in the server's memory. Anyone connected to the same server can open them from the **Panels** menu. They last only until the server restarts, though, and they exist only after someone runs the script.

[Application Mode](../how-to-guides/application-mode.md) closes that gap. You list your scripts in an application file, and the server runs them each time it starts, before it accepts any connections. Whatever the scripts publish is ready the moment anyone opens the IDE. This is the difference between a script you ran and an application you shipped.

An application file, such as `prices.app`, names the scripts to run. The server resolves a relative path in a `file_` entry against the directory that holds the application file, so in this example `prices.py` sits next to `prices.app`:

```properties
type=script
scriptType=python
enabled=true
id=prices.dashboard
name=Price dashboard
file_0=prices.py
```

The script builds its tables and components as usual, then publishes them through the [`ApplicationState`](/core/pydoc/code/deephaven.appmode.html#deephaven.appmode.ApplicationState) for its application:

```python skip-test
from deephaven import time_table, ui
from deephaven.appmode import ApplicationState, get_app_state

prices = time_table("PT1s").update(
    [
        "Sym = ii % 2 == 0 ? `AAPL` : `MSFT`",
        "Price = 100 + randomDouble(-5.0, 5.0)",
    ]
)


@ui.component
def price_watch():
    # Replace this line and the next with the body of price_watch from the first example
    ...


def start(app: ApplicationState):
    app["price_dashboard"] = ui.dashboard(
        ui.row(
            ui.panel(prices, title="All prices"),
            ui.panel(price_watch(), title="Watch a symbol"),
        )
    )


start(get_app_state())
```

When the server starts with this application, `price_dashboard` appears in the **Panels** menu for everyone who connects. Each person who opens it still gets their own copy of `price_watch`, with their own choice of symbol, because the dashboard holds a description of the component, not one shared instance of it.

To set up an application, including where the server looks for application files, see [Application Mode](../how-to-guides/application-mode.md). To package an application and its scripts into a Docker image, see [Use Application Mode scripts](../how-to-guides/application-mode-script.md).

## `deephaven.ui` or the JS API?

[`deephaven.ui`](/core/ui/docs/) isn't the only way to build a user interface on Deephaven data. The [JS API](../how-to-guides/use-jsapi.md) lets a JavaScript or TypeScript web application connect to a Deephaven server and work with its tables, and [`web-client-ui`](https://github.com/deephaven/web-client-ui) provides the React components that the Deephaven IDE itself is built from.

| If you want to…                                                                      | Use                                                                                                                                         |
| ------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------- |
| Build a dashboard or tool quickly, in Python, next to your queries                   | [`deephaven.ui`](/core/ui/docs/)                                                                                                            |
| Share a dashboard with people who use the Deephaven IDE                              | [`deephaven.ui`](/core/ui/docs/), published with [Application Mode](../how-to-guides/application-mode.md)                                   |
| Build your own web application, with your own branding and layout                    | The [JS API](../how-to-guides/use-jsapi.md), with [`web-client-ui`](https://github.com/deephaven/web-client-ui) components if you want them |
| Show a [`deephaven.ui`](/core/ui/docs/) component inside a web page you already have | [`deephaven.ui`](/core/ui/docs/), displayed in an [IFrame](../how-to-guides/use-iframes.md)                                                 |
| Work with Deephaven data inside a web application you already have                   | The [JS API](../how-to-guides/use-jsapi.md)                                                                                                 |
| Add a new kind of panel or widget to the Deephaven IDE                               | A [JavaScript plugin](../how-to-guides/create-js-plugins.md)                                                                                |

In short, choose [`deephaven.ui`](/core/ui/docs/) when you want to write the interface in Python next to your data, and the [JS API](../how-to-guides/use-jsapi.md) when you build the interface yourself, in JavaScript or TypeScript.

## Related documentation

- [How Deephaven works: A mental model and patterns of use](./deephaven-mental-model.md)
- [Deephaven's live directed acyclic graph (DAG)](./dag.md)
- [Incremental update model](./table-update-model.md)
- [Servers and clients](./client-server-model.md)
- [Crash Course: `deephaven.ui`](../getting-started/crash-course/deephaven-ui.md)
- [Application Mode](../how-to-guides/application-mode.md)
- [Create a JavaScript plugin](../how-to-guides/create-js-plugins.md)
- [Create interactive, real-time browser dashboards with deephaven.ui](../how-to-guides/deephaven-ui.md)
- [Embed tables and charts in an IFrame](../how-to-guides/use-iframes.md)
- [Install and use plugins](../how-to-guides/install-use-plugins.md)
- [Use Application Mode scripts](../how-to-guides/application-mode-script.md)
- [Use the JS API](../how-to-guides/use-jsapi.md)
- [`tail`](../reference/table-operations/filter/tail.md)
- [`time_table`](../reference/table-operations/create/timeTable.md)
- [`update`](../reference/table-operations/select/update.md)
- [`view`](../reference/table-operations/select/view.md)
- [`where`](../reference/table-operations/filter/where.md)
- [`deephaven.ui` documentation](/core/ui/docs/)
- [`deephaven.ui` architecture](/core/ui/docs/architecture/)
- [`ui.component`](/core/ui/docs/describing/your_first_component/)
- [`ui.dashboard`](/core/ui/docs/components/dashboard/)
- [`ui.flex`](/core/ui/docs/components/flex/)
- [`ui.panel`](/core/ui/docs/components/panel/)
- [`ui.picker`](/core/ui/docs/components/picker/)
- [`ui.row`](/core/ui/docs/components/dashboard/)
- [`ui.table`](/core/ui/docs/components/table/)
- [`ui.text`](/core/ui/docs/components/text/)
- [`use_cell_data`](/core/ui/docs/hooks/use_cell_data/)
- [`use_memo`](/core/ui/docs/hooks/use_memo/)
- [`use_state`](/core/ui/docs/hooks/use_state/)
- [`use_table_data`](/core/ui/docs/hooks/use_table_data/)
- [`deephaven.appmode` Pydoc](/core/pydoc/code/deephaven.appmode.html)
