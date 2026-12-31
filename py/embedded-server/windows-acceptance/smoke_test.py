#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#
"""Starts the embedded Deephaven server from the installed deephaven-server wheel and runs a small query."""

from deephaven_server import Server

s = Server(
    host="127.0.0.1",
    port=10000,
    jvm_args=[
        "-Xmx2g",
        "-DAuthHandlers=io.deephaven.auth.AnonymousAuthenticationHandler",
    ],
)
s.start()
print("server started on port", s.port)

from deephaven import agg, empty_table
from deephaven.pandas import to_pandas

t = empty_table(10).update(["X = i", "Y = X * X", "G = X % 2 == 0 ? `even` : `odd`"])
a = t.agg_by([agg.sum_("SumY = Y"), agg.count_("N")], by="G")
print(to_pandas(t).tail(3))
print(to_pandas(a))
assert to_pandas(a).set_index("G").loc["even", "SumY"] == 0 + 4 + 16 + 36 + 64
print("SMOKE TEST PASSED")
