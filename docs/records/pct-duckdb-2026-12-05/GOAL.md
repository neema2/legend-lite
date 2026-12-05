# PCT on DuckDB, as close to the product as possible (the goal, 2026-12-05)

*The user, 2026-12-05, in their words: "I think we want to run PCT on duckdb in channel A and separately on channel B in
pure edition - I think we want it to match as close as possible to the pure reference implementation of upstream - in
channel A it should only fail if the serialization cannot match like empty string vs null or if the database cannot do
something like date ranges out of bounds, in channel B it should really only be the second one (db cannot represent) -
we should start there and also measure the speed/performance of those runs they should be couple minutes I think - if we
feel great about PCT in duckdb and both channel A and channel B are both going through product with no test harness
tricks and no test harness deviation from product, then that's an amazing signal that the base layer of product is
great"; "We should also take that opportunity to make sure the sql we generate at least for PCT is super lean - maybe
the super lean version we measure via lite mode and compare to pure mode"; "Then when we feel great about duckdb we run
against all the databases after in parallel"; "Remember one of the goals is to ensure the test is running as close to
product as possible".*

## The finish line, on DuckDB first

1. **Channel A** (`//pct:pct_duckdb`, legend-pure's edition): every case passes, or fails for one of two named reasons
   only: (S) the serialization cannot match (an empty string against a null, a spelling legend-pure's format has and the
   database's typed value cannot carry), or (D) the database cannot do it (a date range out of bounds, a type it lacks).
   Every other failure is a defect to fix.
2. **Channel B** (`//pct:pct_channel_b`, legend-pure's tests' bodies run whole, legend-pure's edition): every test
   passes, or fails for (D) alone.
3. **No harness deviation:** both channels go through the product's own path. Anything the harness or the test runner
   does that the product does not (beyond the ruled seams: the door's input, the door's presenter, the harness's door
   table, the test run's one conversation at an assert) is listed and removed.
4. **Fast:** each channel's run measured, alone; the aim is a couple of minutes each.
5. **Lean SQL:** the SQL the product writes for each PCT case measured in lite's edition and in legend-pure's; where
   legend-pure's is larger, each case's extra is the meaning legend-pure's edition asks for, or it is waste to remove.
6. **Then every database**, in parallel, by the same finish line.

## Work in order

1. Measure (no code changes): both channels' runs timed; every non-pass classified (S), (D) or OTHER with its message;
   every harness deviation on each channel's path, by file and line; the SQL size per case in both editions.
2. Fix OTHER and remove the deviations, each change measured by the two runs.
3. The other databases.
