# Pricing on legend-lite: architecture and tenets

A relational linear-rates pricing core written in Pure (`projects/pricing`). legend-lite compiles it to SQL and the database computes every value.

Start with the [design tenets](DESIGN_TENETS.md). These pages describe the code in this commit and nothing later; each grows as the stack does.

| Page | What it covers |
| --- | --- |
| [DESIGN_TENETS.md](DESIGN_TENETS.md) | The rules the code holds to, and what checks each one |
| [architecture/model_and_store.md](architecture/model_and_store.md) | Tables, keys, model bindings, curve interpolation, the valuation query |
| [architecture/discount_factors.md](architecture/discount_factors.md) | The one discount-factor lookup: refusals as data, keyed by market |
| [architecture/error_handling.md](architecture/error_handling.md) | Named refusals |

The project's exports and behaviour notes are in [`projects/pricing/MANIFEST.md`](../../../projects/pricing/MANIFEST.md).
