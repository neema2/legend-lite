# DuckDB's wrong answers on the widened grid, grouped (run p1f, 80d865a20; 144 wrong lines) -- phase 4's work list

| Comparisons | Places that answer wrong | What is wrong |
|---|---|---|
| 70 | eq, removeDuplicatesBy, removeDuplicates-by-a-function, map-key-found, map-keys-are-one (keyed objects, alone and in every container) | A keyed object is compared by identity (every field) there, where == compares by keys. eq may be right by Pure's definition (a lane is reading it); the two dedup functions and a map's keys lack the comparable form (EqForm.form) the other list functions use |
| 17 | assertNotContains (host) | The host checker's own: an object with no key, a Decimal in a map's key |
| 20 | map-key-found / map-keys-are-one | A map's key: 1 found by '1' through Any (9), a time or an Integer/Decimal as Any not found (11) |
| 8 | removeDuplicates, isDistinct, distinct, removeDuplicatesBy, union, map key | An Integer and a Float through Number are ONE element (the database's own distinct over a promoted list) |
| 10 | table-in, table-equalAny, table group/distinct/partition/rank | Table operations: no types checked; concatenate unites an exact column with a Float's (named exceptions, not this program's) |
| ~19 | singles | a day cast to Number against an Integer; a time and its String one element; a day and a date-time one under distinct; date-times built to the hour and the minute; the enum-against-its-name leniency of the host; a table literal's Decimal column read by the host |

Order to fix (inside the equality classes): (1) the comparable form in removeDuplicatesBy, removeDuplicates by a
function and a map's keys (EqDistinct, EqSame); (2) eq as Pure defines it, and the grid's expected answer for it;
(3) numbers of two families under the dedup functions (a mixed list path); (4) the host checker's
assertNotContains; (5) the singles.
