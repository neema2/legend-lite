# Demo notebooks

One notebook per slice of the stack. Each opens with that slice's commit description, then runs what the slice
adds, and ends with a scale or speed table. They are saved with their outputs, so they can be read without running.

| Notebook | Slice |
| --- | --- |
| `2a_rates_core.ipynb` | 2a |

A notebook is run against its own slice: the outputs you see were produced by that slice's code. Timings are from one
run on a laptop with DuckDB in process, and are indicative only.

To run one again you need what `//python:pricing_test` has: the native compiler library (`//native:compiler`,
`LEGEND_LITE_LIBRARY`), and the Pure project files (`PRICING_PROJECT_FILES`, `CORE_CALENDAR_PROJECT_FILES`). There is
no Bazel target for the notebooks yet, and nothing checks that they still run after a later change.
