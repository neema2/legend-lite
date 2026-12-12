# Step 2: every wire pin that changed, before and after (Jetty 12.1.16 in place of the JDK's server)

**Accepted by the user, 2026-12-12: "4 - okay"** (`PLAN.md`, section 3), `WriteStallTest`'s deletion with it.

For the user, before step 2 lands (PR #270). The pins are `ServerWireTest`'s and `EdgeServerWireTest`'s
(`core/src/test/java/com/legend/server/`), recorded against the JDK's server by step 0 so that Jetty would show each
one it changes; both tests pass against Jetty with the pins below (`//core:core_tests_server`,
`//core:core_edge_tests`). The list is the diff of those two files and `Call.java` between step 0 and step 2.

## Summary

No route's status code or body changed. Five kinds of change, all in what the transport itself writes:

1. **`connection: close` on every answer to an HTTP/1.1 request that asked for the close** (the wire tests' client
   always asks). Jetty says it, as RFC 9112 section 9.6 asks; the JDK server closed and said nothing. An HTTP/1.0
   request's answer carries none, as before. No setting removes it. This is every changed line not listed under 2-5.
2. **Two reason phrases** (the words after the status code; the codes are the same): `422` had none (the JDK knows no
   phrase for it) and is now `422 Unprocessable Entity`; `500 Internal Server Error` is now `500 Server Error`
   (Jetty's table). Jetty 12's core has no setting for a reason phrase; a stream wrapper of our own (about 15
   lines) could restore the old words if wanted. Not done: it is a mechanism, not a setting.
3. **An answer of no bytes states `Content-Length: 0`**: `GET /test/answer?200` (a whole answer of an empty body) was
   sent chunked with no chunk (`chunked, whole`), now `length 0`; to an HTTP/1.0 client the same answer, and a
   streamed body of 0 bytes, were sent with no length and no body (`no body`), now `length 0`.
4. **An answer to a HEAD states the body's length** (and sends no body, as before): `no body` is now `length 15`
   (/health) and `length 5` (/test/answer?200&hello). RFC 9110 9.3.2 asks for it.
5. **A streamed body cut short** still ends with no last chunk (`chunked, cut`, unchanged), but every byte the route
   wrote before it failed now arrives (196608 of 196608): Jetty sends each write as it is made, the JDK server kept
   the last in its 4 KiB chunk buffer. The assertion on what came went from `< 196608` to `<= 196608`.

One helper changed with them: `Call.sameAs` (the same answer with and without a socket) now leaves `connection: close`
aside with the transport's other headers (`content-length`, `transfer-encoding`, the date): no route gives it.

Not a pin, new with the transport: its own refusals (a body over 64 MiB: 413; a request line it cannot read: 400)
are Jetty's error handler's, plain text by default (`HTTP ERROR 413 ...`), with no CORS headers.

**Added after "4 - okay", so not covered by it** (the limits as rebuilt on the user's question of 2026-12-12: D4,
`PLAN.md` section 3; no pin changed, and no status or body). Two things a client can notice, both in how long a
request waits and never in what it is answered:

- **Fewer queries inside at once by default on most machines:** the processors, where the first build and P0 ran
  `max(8, 2 x cores)` (4 in place of 8 on 4 processors; 2 in place of 8 on 2). One over the limit waits, as before;
  `--max-queries N` sets it.
- **The other routes have a limit of their own:** compile, plan, the LSP and the stores run the processors' count at
  once (4 at least), and one over it waits where before it queued for a thread behind the queries; `--max-control N`
  sets it. `/health` is under neither limit.

## ServerWireTest: every changed line

1. before: `GET /health => 200 OK |  | content-type: application/json | length 15 | {"status":"ok"}`
   after:  `GET /health => 200 OK |  | connection: close, content-type: application/json | length 15 | {"status":"ok"}`
2. before: `GET /health, from an allowed page => 200 OK | cors | content-type: application/json | length 15 | {"status":"ok"}`
   after:  `GET /health, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 15 | {"status":"ok"}`
3. before: `GET /health, from a stranger's page => 403 Forbidden |  | content-type: application/json | length 56 | {"error":"origin not allowed: https://attacker.example"}`
   after:  `GET /health, from a stranger's page => 403 Forbidden |  | connection: close, content-type: application/json | length 56 | {"error":"origin not allowed: https://attacker.example"}`
4. before: `HEAD /health => 200 OK |  | content-type: application/json | no body |\s`
   after:  `HEAD /health => 200 OK |  | connection: close, content-type: application/json | length 15 |\s`
5. before: `GET /healthz => 200 OK |  | content-type: application/json | length 15 | {"status":"ok"}`
   after:  `GET /healthz => 200 OK |  | connection: close, content-type: application/json | length 15 | {"status":"ok"}`
6. before: `GET /health/x => 200 OK |  | content-type: application/json | length 15 | {"status":"ok"}`
   after:  `GET /health/x => 200 OK |  | connection: close, content-type: application/json | length 15 | {"status":"ok"}`
7. before: `OPTIONS /anything, from an allowed page => 204 No Content | cors |  | no body |\s`
   after:  `OPTIONS /anything, from an allowed page => 204 No Content | cors | connection: close | no body |\s`
8. before: `OPTIONS /anything => 204 No Content |  |  | no body |\s`
   after:  `OPTIONS /anything => 204 No Content |  | connection: close | no body |\s`
9. before: `GET /nothing => 404 Not Found |  |  | length 0 |\s`
   after:  `GET /nothing => 404 Not Found |  | connection: close | length 0 |\s`
10. before: `POST /nothing, from an allowed page => 404 Not Found |  |  | length 0 |\s`
   after:  `POST /nothing, from an allowed page => 404 Not Found |  | connection: close | length 0 |\s`
11. before: `GET /nothing, from a stranger's page => 403 Forbidden |  | content-type: application/json | length 56 | {"error":"origin not allowed: https://attacker.example"}`
   after:  `GET /nothing, from a stranger's page => 403 Forbidden |  | connection: close, content-type: application/json | length 56 | {"error":"origin not allowed: https://attacker.example"}`
12. before: `POST /api/lite/v1 => 404 Not Found |  |  | length 0 |\s`
   after:  `POST /api/lite/v1 => 404 Not Found |  | connection: close | length 0 |\s`
13. before: `OPTIONS /lsp, from an allowed page => 204 No Content | cors |  | no body |\s`
   after:  `OPTIONS /lsp, from an allowed page => 204 No Content | cors | connection: close | no body |\s`
14. before: `GET /lsp, from an allowed page => 405 Method Not Allowed | cors | content-type: application/json | length 30 | {"error":"Method not allowed"}`
   after:  `GET /lsp, from an allowed page => 405 Method Not Allowed | cors | connection: close, content-type: application/json | length 30 | {"error":"Method not allowed"}`
15. before: `POST /lsp, a notification => 204 No Content |  | content-type: application/json | no body |\s`
   after:  `POST /lsp, a notification => 204 No Content |  | connection: close, content-type: application/json | no body |\s`
16. before: `POST /lsp, a request, from an allowed page => 200 OK | cors | content-type: application/json | length 38 | {"jsonrpc":"2.0","id":7,"result":null}`
   after:  `POST /lsp, a request, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 38 | {"jsonrpc":"2.0","id":7,"result":null}`
17. before: `POST /lsp, not JSON => 200 OK |  | content-type: application/json | length 75 | {"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Parse error"}}`
   after:  `POST /lsp, not JSON => 200 OK |  | connection: close, content-type: application/json | length 75 | {"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Parse error"}}`
18. before: `POST /lspx => 200 OK |  | content-type: application/json | length 38 | {"jsonrpc":"2.0","id":7,"result":null}`
   after:  `POST /lspx => 200 OK |  | connection: close, content-type: application/json | length 38 | {"jsonrpc":"2.0","id":7,"result":null}`
19. before: `OPTIONS /api/lite/v1/query/run, from an allowed page => 204 No Content | cors |  | no body |\s`
   after:  `OPTIONS /api/lite/v1/query/run, from an allowed page => 204 No Content | cors | connection: close | no body |\s`
20. before: `POST /api/lite/v1/model/check, from an allowed page => 200 OK | cors | content-type: application/json | length 13 | {"errors":[]}`
   after:  `POST /api/lite/v1/model/check, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 13 | {"errors":[]}`
21. before: `POST /api/lite/v1/model%2Fcheck => 200 OK |  | content-type: application/json | length 13 | {"errors":[]}`
   after:  `POST /api/lite/v1/model%2Fcheck => 200 OK |  | connection: close, content-type: application/json | length 13 | {"errors":[]}`
22. before: `GET /api/lite/v1/query/run => 400 Bad Request |  | content-type: application/json | length 91 | {"kind":"request","message":"lite's operations take POST, not GET: /api/lite/v1/query/run"}`
   after:  `GET /api/lite/v1/query/run => 400 Bad Request |  | connection: close, content-type: application/json | length 91 | {"kind":"request","message":"lite's operations take POST, not GET: /api/lite/v1/query/run"}`
23. before: `POST /api/lite/v1/nope => 400 Bad Request |  | content-type: application/json | length 73 | {"kind":"request","message":"no such legend-lite API: /api/lite/v1/nope"}`
   after:  `POST /api/lite/v1/nope => 400 Bad Request |  | connection: close, content-type: application/json | length 73 | {"kind":"request","message":"no such legend-lite API: /api/lite/v1/nope"}`
24. before: `query/run in JSON, from an allowed page => 200 OK | cors | content-type: application/json, legend-execution-id: (a run's id) | length 234 | {"shape":"RELATION","columns":[{"name":"id","type":"Integer"},{"name":"name","type":"String"},{"name":"joined","type":"StrictDate"}],"rows":[[1,"Meridian Capital","2021-03-04"],[922337203685 …(the body, unchanged)`
   after:  `query/run in JSON, from an allowed page => 200 OK | cors | connection: close, content-type: application/json, legend-execution-id: (a run's id) | length 234 | {"shape":"RELATION","columns":[{"name":"id","type":"Integer"},{"name":"name","type":"String"},{"name":"joined","type":"StrictDate"}],"rows":[[1,"Meridian Capital","2021-03 …(the body, unchanged)`
25. before: `query/run in CSV => 400 Bad Request |  | content-type: application/json | length 82 | {"kind":"request","message":"a query runs in the format json or arrow, not 'csv'"}`
   after:  `query/run in CSV => 400 Bad Request |  | connection: close, content-type: application/json | length 82 | {"kind":"request","message":"a query runs in the format json or arrow, not 'csv'"}`
26. before:
   `assertEquals("200 OK | " + (arrow.headers().isEmpty() ? "" : "cors") + " | content-type: "`
   after:
   `assertEquals("200 OK | " + (arrow.headers().isEmpty() ? "" : "cors") + " | "`
   `+ (arrow.version().equals("HTTP/1.0") ? "" : "connection: close, ") + "content-type: "`
27. before: `OPTIONS /api/lite/v1/user, from an allowed page => 204 No Content | cors |  | no body |\s`
   after:  `OPTIONS /api/lite/v1/user, from an allowed page => 204 No Content | cors | connection: close | no body |\s`
28. before: `POST /api/lite/v1/user, from an allowed page => 200 OK | cors | content-type: application/json | length 20 | {"user":"anonymous"}`
   after:  `POST /api/lite/v1/user, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 20 | {"user":"anonymous"}`
29. before: `GET /api/lite/v1/user => 400 Bad Request |  | content-type: application/json | length 105 | {"kind":"request","message":"lite's user operation is POST /api/lite/v1/user, not GET /api/lite/v1/user"}`
   after:  `GET /api/lite/v1/user => 400 Bad Request |  | connection: close, content-type: application/json | length 105 | {"kind":"request","message":"lite's user operation is POST /api/lite/v1/user, not GET /api/lite/v1/user"}`
30. before: `POST /api/lite/v1/userx => 400 Bad Request |  | content-type: application/json | length 107 | {"kind":"request","message":"lite's user operation is POST /api/lite/v1/user, not POST /api/lite/v1/userx"}`
   after:  `POST /api/lite/v1/userx => 400 Bad Request |  | connection: close, content-type: application/json | length 107 | {"kind":"request","message":"lite's user operation is POST /api/lite/v1/user, not POST /api/lite/v1/userx"}`
31. before: `OPTIONS /api/lite/v1/queries/q1, from an allowed page => 204 No Content | cors |  | no body |\s`
   after:  `OPTIONS /api/lite/v1/queries/q1, from an allowed page => 204 No Content | cors | connection: close | no body |\s`
32. before: `POST /api/lite/v1/queries, from an allowed page => 200 OK | cors | content-type: application/json | length 538 | {"id":"q1","name":"one","description":null,"groupId":"demo","artifactId":"trading","versionId":"0.0.0","originalVersionId":null,"executionContext":{"_type":"explicitExecutionContext","mapping":"demo::trading::TradingM …(the body, unchanged)`
   after:  `POST /api/lite/v1/queries, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 538 | {"id":"q1","name":"one","description":null,"groupId":"demo","artifactId":"trading","versionId":"0.0.0","originalVersionId":null,"executionContext":{"_type":"explicitExecutionContext","mapping":"demo …(the body, unchanged)`
33. before: `GET /api/lite/v1/queries/q1 => 200 OK |  | content-type: application/json | length 538 | {"id":"q1","name":"one","description":null,"groupId":"demo","artifactId":"trading","versionId":"0.0.0","originalVersionId":null,"executionContext":{"_type":"explicitExecutionContext","mapping":"demo::trading::TradingMapping","runtime":"demo: …(the body, unchanged)`
   after:  `GET /api/lite/v1/queries/q1 => 200 OK |  | connection: close, content-type: application/json | length 538 | {"id":"q1","name":"one","description":null,"groupId":"demo","artifactId":"trading","versionId":"0.0.0","originalVersionId":null,"executionContext":{"_type":"explicitExecutionContext","mapping":"demo::trading::TradingMappin …(the body, unchanged)`
34. before: `GET /api/lite/v1/queries/nope => 404 Not Found |  | content-type: application/json | length 64 | {"kind":"notFound","message":"no saved query has the ID 'nope'"}`
   after:  `GET /api/lite/v1/queries/nope => 404 Not Found |  | connection: close, content-type: application/json | length 64 | {"kind":"notFound","message":"no saved query has the ID 'nope'"}`
35. before: `GET /api/lite/v1/queries/%2E%2E%2Fq1 => 404 Not Found |  | content-type: application/json | length 65 | {"kind":"notFound","message":"no saved query has the ID '../q1'"}`
   after:  `GET /api/lite/v1/queries/%2E%2E%2Fq1 => 404 Not Found |  | connection: close, content-type: application/json | length 65 | {"kind":"notFound","message":"no saved query has the ID '../q1'"}`
36. before: `DELETE /api/lite/v1/queries/q1, from an allowed page => 204 No Content | cors |  | no body |\s`
   after:  `DELETE /api/lite/v1/queries/q1, from an allowed page => 204 No Content | cors | connection: close | no body |\s`
37. before: `DELETE /api/lite/v1/queries/q1 => 404 Not Found |  | content-type: application/json | length 62 | {"kind":"notFound","message":"no saved query has the ID 'q1'"}`
   after:  `DELETE /api/lite/v1/queries/q1 => 404 Not Found |  | connection: close, content-type: application/json | length 62 | {"kind":"notFound","message":"no saved query has the ID 'q1'"}`
38. before: `OPTIONS /engine/diagram, from an allowed page => 204 No Content | cors |  | no body |\s`
   after:  `OPTIONS /engine/diagram, from an allowed page => 204 No Content | cors | connection: close | no body |\s`
39. before: `GET /engine/diagram => 405 Method Not Allowed |  | content-type: application/json | length 30 | {"error":"Method not allowed"}`
   after:  `GET /engine/diagram => 405 Method Not Allowed |  | connection: close, content-type: application/json | length 30 | {"error":"Method not allowed"}`
40. before: `POST /engine/diagram, no code => 400 Bad Request |  | content-type: application/json | length 32 | {"error":"Missing 'code' field"}`
   after:  `POST /engine/diagram, no code => 400 Bad Request |  | connection: close, content-type: application/json | length 32 | {"error":"Missing 'code' field"}`
41. before: `POST /engine/diagram, from an allowed page => 200 OK | cors | content-type: application/json | length 200 | {"classes":[{"id":"a::A","name":"A","package":"a","stereotype":"","description":"","tags":[],"properties":[{"name":"x","type":"Integer","multiplicity":"[1]"}]}],"associations":[],"generalisations":[]}`
   after:  `POST /engine/diagram, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 200 | {"classes":[{"id":"a::A","name":"A","package":"a","stereotype":"","description":"","tags":[],"properties":[{"name":"x","type":"Integer","multiplicity":"[1]"}]}],"associations":[],"generalisations":[]}`
42. before: `POST /engine/diagram, not JSON => 500 Internal Server Error |  | content-type: application/json | length 49 | {"error":"Expected null literal at line 1 col 1"}`
   after:  `POST /engine/diagram, not JSON => 500 Server Error |  | connection: close, content-type: application/json | length 49 | {"error":"Expected null literal at line 1 col 1"}`
43. before: `OPTIONS /test/stream?size=10, from an allowed page => 204 No Content | cors |  | no body |\s`
   after:  `OPTIONS /test/stream?size=10, from an allowed page => 204 No Content | cors | connection: close | no body |\s`
44. before: `POST /test/stream?size=0 => 200 OK |  | content-type: application/octet-stream, x-test: streamed | length 0 |\s`
   after:  `POST /test/stream?size=0 => 200 OK |  | connection: close, content-type: application/octet-stream, x-test: streamed | length 0 |\s`
45. before: `POST /test/stream?size=10000, from an allowed page => 200 OK | cors | content-type: application/octet-stream, x-test: streamed | length 10000 | (10000 bytes, crc32 d1ffc4fc)`
   after:  `POST /test/stream?size=10000, from an allowed page => 200 OK | cors | connection: close, content-type: application/octet-stream, x-test: streamed | length 10000 | (10000 bytes, crc32 d1ffc4fc)`
46. before: `POST /test/stream?size=65536 => 200 OK |  | content-type: application/octet-stream, x-test: streamed | length 65536 | (65536 bytes, crc32 b11de6a1)`
   after:  `POST /test/stream?size=65536 => 200 OK |  | connection: close, content-type: application/octet-stream, x-test: streamed | length 65536 | (65536 bytes, crc32 b11de6a1)`
47. before: `POST /test/stream?size=65537 => 200 OK |  | content-type: application/octet-stream, x-test: streamed | chunked, whole | (65537 bytes, crc32 73626115)`
   after:  `POST /test/stream?size=65537 => 200 OK |  | connection: close, content-type: application/octet-stream, x-test: streamed | chunked, whole | (65537 bytes, crc32 73626115)`
48. before: `POST /test/stream?size=327803, from an allowed page => 200 OK | cors | content-type: application/octet-stream, x-test: streamed | chunked, whole | (327803 bytes, crc32 a204c5fa)`
   after:  `POST /test/stream?size=327803, from an allowed page => 200 OK | cors | connection: close, content-type: application/octet-stream, x-test: streamed | chunked, whole | (327803 bytes, crc32 a204c5fa)`
49. before: `POST /test/stream?size=10000&fail, from an allowed page => 422 | cors | content-type: application/json | length 60 | {"kind":"data","message":"the run failed after 10000 bytes"}`
   after:  `POST /test/stream?size=10000&fail, from an allowed page => 422 Unprocessable Entity | cors | connection: close, content-type: application/json | length 60 | {"kind":"data","message":"the run failed after 10000 bytes"}`
50. before: `POST /test/stream?size=100&none => 204 No Content |  | content-type: application/json | no body |\s`
   after:  `POST /test/stream?size=100&none => 204 No Content |  | connection: close, content-type: application/json | no body |\s`
51. before: `POST /test/stream?size=0, as HTTP/1.0 => 200 OK |  | content-type: application/octet-stream, x-test: streamed | no body |\s`
   after:  `POST /test/stream?size=0, as HTTP/1.0 => 200 OK |  | content-type: application/octet-stream, x-test: streamed | length 0 |\s`
52. before: `POST /test/stream?size=327803&fail, as HTTP/1.0 => 422 |  | content-type: application/json | length 61 | {"kind":"data","message":"the run failed after 327803 bytes"}`
   after:  `POST /test/stream?size=327803&fail, as HTTP/1.0 => 422 Unprocessable Entity |  | content-type: application/json | length 61 | {"kind":"data","message":"the run failed after 327803 bytes"}`
53. before:
   `assertEquals("200 OK |  | content-type: application/octet-stream, x-test: streamed | chunked, cut",`
   after:
   `assertEquals("200 OK |  | connection: close, content-type: application/octet-stream, x-test: streamed"`
   `+ " | chunked, cut",`
54. before:
   `assertTrue(cut.body().length >= LegendHttpServer.Streamed.HELD && cut.body().length < 196608,`
   after:
   `// what came is what the route wrote before it failed, no more: Jetty sends each write as it is made, so`
   `// every byte of them arrives (the JDK's server kept the last in its chunk buffer, and they never came);`
   `// the cut is the last chunk that never comes, pinned above`
   `assertTrue(cut.body().length >= LegendHttpServer.Streamed.HELD && cut.body().length <= 196608,`
55. before: `the server goes on serving => 200 OK |  | content-type: application/json | length 15 | {"status":"ok"}`
   after:  `the server goes on serving => 200 OK |  | connection: close, content-type: application/json | length 15 | {"status":"ok"}`
56. before: `GET /test/answer?200&hello, from an allowed page => 200 OK | cors | content-type: text/plain, x-test: whole | length 5 | hello`
   after:  `GET /test/answer?200&hello, from an allowed page => 200 OK | cors | connection: close, content-type: text/plain, x-test: whole | length 5 | hello`
57. before: `GET /test/answer?200 => 200 OK |  | content-type: text/plain, x-test: whole | chunked, whole |\s`
   after:  `GET /test/answer?200 => 200 OK |  | connection: close, content-type: text/plain, x-test: whole | length 0 |\s`
58. before: `GET /test/answer?404&gone => 404 Not Found |  | content-type: text/plain, x-test: whole | length 4 | gone`
   after:  `GET /test/answer?404&gone => 404 Not Found |  | connection: close, content-type: text/plain, x-test: whole | length 4 | gone`
59. before: `GET /test/answer?204, from an allowed page => 204 No Content | cors | x-test: whole | no body |\s`
   after:  `GET /test/answer?204, from an allowed page => 204 No Content | cors | connection: close, x-test: whole | no body |\s`
60. before: `GET /test/answer?204&ignored => 204 No Content |  | x-test: whole | no body |\s`
   after:  `GET /test/answer?204&ignored => 204 No Content |  | connection: close, x-test: whole | no body |\s`
61. before: `HEAD /test/answer?200&hello => 200 OK |  | content-type: text/plain, x-test: whole | no body |\s`
   after:  `HEAD /test/answer?200&hello => 200 OK |  | connection: close, content-type: text/plain, x-test: whole | length 5 |\s`
62. before: `GET /test/answer?200, as HTTP/1.0 => 200 OK |  | content-type: text/plain, x-test: whole | no body |\s`
   after:  `GET /test/answer?200, as HTTP/1.0 => 200 OK |  | content-type: text/plain, x-test: whole | length 0 |\s`
63. before: `the server goes on serving => 200 OK |  | content-type: application/json | length 15 | {"status":"ok"}`
   after:  `the server goes on serving => 200 OK |  | connection: close, content-type: application/json | length 15 | {"status":"ok"}`
64. before: `PUT /test/echo/a%20b%2Fc?x=%20y&z, from an allowed page => 200 OK | cors | content-type: application/json | length 95 | {"method":"PUT","path":"/test/echo/a b/c","query":"x=%20y&z","body":"line one\\r\\nline two\\né"}`
   after:  `PUT /test/echo/a%20b%2Fc?x=%20y&z, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 95 | {"method":"PUT","path":"/test/echo/a b/c","query":"x=%20y&z","body":"line one\\r\\nline two\\né"}`
65. before: `DELETE /test/raw/a%20b%2Fc?x=%20y&z, from an allowed page => 200 OK | cors | content-type: application/json | length 77 | {"method":"DELETE","path":"/test/raw/a%20b%2Fc","query":"x=%20y&z","body":""}`
   after:  `DELETE /test/raw/a%20b%2Fc?x=%20y&z, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 77 | {"method":"DELETE","path":"/test/raw/a%20b%2Fc","query":"x=%20y&z","body":""}`
66. before: `GET /test/echo => 200 OK |  | content-type: application/json | length 61 | {"method":"GET","path":"/test/echo","query":"null","body":""}`
   after:  `GET /test/echo => 200 OK |  | connection: close, content-type: application/json | length 61 | {"method":"GET","path":"/test/echo","query":"null","body":""}`

(66 changed pins in ServerWireTest.)

## EdgeServerWireTest: every changed line

1. before: `POST /api/lite/v1/model/check => 200 OK |  | content-type: application/json | length 13 | {"errors":[]}`
   after:  `POST /api/lite/v1/model/check => 200 OK |  | connection: close, content-type: application/json | length 13 | {"errors":[]}`
2. before: `GET /api/server/v1/currentUser => 200 OK |  | content-type: application/json | length 11 | "anonymous"`
   after:  `GET /api/server/v1/currentUser => 200 OK |  | connection: close, content-type: application/json | length 11 | "anonymous"`
3. before: `GET /api/pure/v1/query/q1 => 500 Internal Server Error |  | content-type: application/json | length 140 | {"code":-1,"message":"Query store has not been configured properly (legend-lite: start the server with --query-store DIR)","status":"error"}`
   after:  `GET /api/pure/v1/query/q1 => 500 Server Error |  | connection: close, content-type: application/json | length 140 | {"code":-1,"message":"Query store has not been configured properly (legend-lite: start the server with --query-store DIR)","status":"error"}`
4. before: `OPTIONS /api/pure/v1/execution/execute, from an allowed page => 204 No Content | cors |  | no body |\s`
   after:  `OPTIONS /api/pure/v1/execution/execute, from an allowed page => 204 No Content | cors | connection: close | no body |\s`
5. before: `POST /api/pure/v1/grammar/grammarToJson/lambda, from an allowed page => 200 OK | cors | content-type: application/json | length 257 | {"_type":"lambda","body":[{"_type":"integer","sourceInformation":{"endColumn":2,"endLine":1,"sourceId":"","startColumn":2,"startLine":1},"value":1}],"parameters":[],"sourceInformation":{"endColumn …(the body, unchanged)`
   after:  `POST /api/pure/v1/grammar/grammarToJson/lambda, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 257 | {"_type":"lambda","body":[{"_type":"integer","sourceInformation":{"endColumn":2,"endLine":1,"sourceId":"","startColumn":2,"startLine":1},"value":1}],"parameters":[],"sourceInfor …(the body, unchanged)`
6. before: `POST /api/pure/v1/grammar/grammarToJson%2Flambda => 200 OK |  | content-type: application/json | length 257 | {"_type":"lambda","body":[{"_type":"integer","sourceInformation":{"endColumn":2,"endLine":1,"sourceId":"","startColumn":2,"startLine":1},"value":1}],"parameters":[],"sourceInformation":{"endColumn":2,"endLine":1,"sourceI …(the body, unchanged)`
   after:  `POST /api/pure/v1/grammar/grammarToJson%2Flambda => 200 OK |  | connection: close, content-type: application/json | length 257 | {"_type":"lambda","body":[{"_type":"integer","sourceInformation":{"endColumn":2,"endLine":1,"sourceId":"","startColumn":2,"startLine":1},"value":1}],"parameters":[],"sourceInformation":{"endColumn":2," …(the body, unchanged)`
7. before: `GET /api/pure/v1/execution/generatePlan => 405 Method Not Allowed |  | content-type: application/json | length 30 | {"error":"Method not allowed"}`
   after:  `GET /api/pure/v1/execution/generatePlan => 405 Method Not Allowed |  | connection: close, content-type: application/json | length 30 | {"error":"Method not allowed"}`
8. before: `POST /api/pure/v1/no/such/route => 404 Not Found |  | content-type: application/json | length 109 | {"code":-1,"message":"no such legend-engine API in legend-lite: /api/pure/v1/no/such/route","status":"error"}`
   after:  `POST /api/pure/v1/no/such/route => 404 Not Found |  | connection: close, content-type: application/json | length 109 | {"code":-1,"message":"no such legend-engine API in legend-lite: /api/pure/v1/no/such/route","status":"error"}`
9. before: `GET /api/server/v1/currentUser, from an allowed page => 200 OK | cors | content-type: application/json | length 11 | "anonymous"`
   after:  `GET /api/server/v1/currentUser, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 11 | "anonymous"`
10. before: `lite's own route beside them => 200 OK |  | content-type: application/json | length 13 | {"errors":[]}`
   after:  `lite's own route beside them => 200 OK |  | connection: close, content-type: application/json | length 13 | {"errors":[]}`
11. before: `POST /api/pure/v1/execution/execute, from an allowed page => 200 OK | cors | content-type: application/json | length 652 | {"builder": {"_type":"tdsBuilder","columns":[{"name":"id","type":"Integer","relationalType":"INTEGER"},{"name":"name","type":"String","relationalType":"VARCHAR(1024)"},{"name":"joined","type":"StrictDate","r …(the body, unchanged)`
   after:  `POST /api/pure/v1/execution/execute, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 652 | {"builder": {"_type":"tdsBuilder","columns":[{"name":"id","type":"Integer","relationalType":"INTEGER"},{"name":"name","type":"String","relationalType":"VARCHAR(1024)"},{"name":"joined","ty …(the body, unchanged)`
12. before:
   `assertEquals("200 OK | " + (arrow.headers().isEmpty() ? "" : "cors") + " | content-type: "`
   after:
   `assertEquals("200 OK | " + (arrow.headers().isEmpty() ? "" : "cors") + " | "`
   `+ (arrow.version().equals("HTTP/1.0") ? "" : "connection: close, ") + "content-type: "`
13. before: `OPTIONS /api/pure/v1/query/q1, from an allowed page => 204 No Content | cors |  | no body |\s`
   after:  `OPTIONS /api/pure/v1/query/q1, from an allowed page => 204 No Content | cors | connection: close | no body |\s`
14. before: `POST /api/pure/v1/query, from an allowed page => 200 OK | cors | content-type: application/json | length 538 | {"id":"q1","name":"one","description":null,"groupId":"demo","artifactId":"trading","versionId":"0.0.0","originalVersionId":null,"executionContext":{"_type":"explicitExecutionContext","mapping":"demo::trading::TradingMap …(the body, unchanged)`
   after:  `POST /api/pure/v1/query, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 538 | {"id":"q1","name":"one","description":null,"groupId":"demo","artifactId":"trading","versionId":"0.0.0","originalVersionId":null,"executionContext":{"_type":"explicitExecutionContext","mapping":"demo:: …(the body, unchanged)`
15. before: `GET /api/pure/v1/query/q1 => 200 OK |  | content-type: application/json | length 538 | {"id":"q1","name":"one","description":null,"groupId":"demo","artifactId":"trading","versionId":"0.0.0","originalVersionId":null,"executionContext":{"_type":"explicitExecutionContext","mapping":"demo::trading::TradingMapping","runtime":"demo::t …(the body, unchanged)`
   after:  `GET /api/pure/v1/query/q1 => 200 OK |  | connection: close, content-type: application/json | length 538 | {"id":"q1","name":"one","description":null,"groupId":"demo","artifactId":"trading","versionId":"0.0.0","originalVersionId":null,"executionContext":{"_type":"explicitExecutionContext","mapping":"demo::trading::TradingMapping" …(the body, unchanged)`
16. before: `GET /api/lite/v1/queries/q1 => 200 OK |  | content-type: application/json | length 538 | {"id":"q1","name":"one","description":null,"groupId":"demo","artifactId":"trading","versionId":"0.0.0","originalVersionId":null,"executionContext":{"_type":"explicitExecutionContext","mapping":"demo::trading::TradingMapping","runtime":"demo: …(the body, unchanged)`
   after:  `GET /api/lite/v1/queries/q1 => 200 OK |  | connection: close, content-type: application/json | length 538 | {"id":"q1","name":"one","description":null,"groupId":"demo","artifactId":"trading","versionId":"0.0.0","originalVersionId":null,"executionContext":{"_type":"explicitExecutionContext","mapping":"demo::trading::TradingMappin …(the body, unchanged)`
17. before: `GET /api/pure/v1/query/nope => 404 Not Found |  | content-type: application/json | length 45 | {"message":"Can't find query with ID 'nope'"}`
   after:  `GET /api/pure/v1/query/nope => 404 Not Found |  | connection: close, content-type: application/json | length 45 | {"message":"Can't find query with ID 'nope'"}`
18. before: `GET /api/pure/v1/query/%2E%2E%2Fq1 => 404 Not Found |  | content-type: application/json | length 46 | {"message":"Can't find query with ID '../q1'"}`
   after:  `GET /api/pure/v1/query/%2E%2E%2Fq1 => 404 Not Found |  | connection: close, content-type: application/json | length 46 | {"message":"Can't find query with ID '../q1'"}`
19. before: `DELETE /api/pure/v1/query/q1, from an allowed page => 204 No Content | cors |  | no body |\s`
   after:  `DELETE /api/pure/v1/query/q1, from an allowed page => 204 No Content | cors | connection: close | no body |\s`

(19 changed pins in EdgeServerWireTest.)

