WITH
p AS (
  SELECT toInt64(intDiv(tsUs, 1000)) AS t, authorUUID = {uuid:String} AS me, bitAnd(flags, 5) = 5 AS ok, validCountNumber AS vc,
    toInt64OrNull(replaceRegexpAll(countContent, '[^0-9]', '')) AS typed,
    {split:Int64} > 0 AND ((validCountNumber - {offset:Int64}) % {split:Int64} + {split:Int64}) % {split:Int64} < 2 AS tr
  FROM post
  WHERE threadId = {thread:UInt16} AND bitAnd(flags, 1) = 1 AND bitAnd(flags, 64) = 0 AND tsUs >= {from:UInt64}
    AND intDiv(tsUs, 3600000000) IN (
      SELECT DISTINCT intDiv(tsUs, 3600000000) FROM post
      WHERE threadId = {thread:UInt16} AND authorUUID = {uuid:String} AND tsUs >= {from:UInt64}
    )
),
w AS (
  SELECT t, me, ok, tr,
    lagInFrame(t, 1) OVER b AS t1, lagInFrame(me, 1) OVER b AS m1, lagInFrame(ok, 1) OVER b AS o1,
    lagInFrame(t, 2) OVER b AS t2, lagInFrame(me, 2) OVER b AS m2, lagInFrame(ok, 2) OVER b AS o2,
    lagInFrame(t, 3) OVER b AS t3, lagInFrame(me, 3) OVER b AS m3, lagInFrame(ok, 3) OVER b AS o3,
    sum(toUInt32(NOT ok)) OVER (ORDER BY t ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS mg,
    max(vc) OVER (ORDER BY t ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS last_valid,
    typed
  FROM p
  WINDOW b AS (ORDER BY t ROWS BETWEEN 3 PRECEDING AND CURRENT ROW)
),
s AS (
  SELECT t, tr, mg, ok,
    multiIf(m1, t - t1, m2, t - t2, m3, t - t3, -1) AS c,
    ok AND o1 AND (m1 OR o2) AND (m1 OR m2 OR o3) AS clean,
    ok AND o1 AND o2 AND m2 AND NOT m1 AS duo
  FROM w WHERE me
),
x AS (
  SELECT t, c, NOT (clean AND c BETWEEN 60 AND 1500) AS brk,
    sum(toUInt32(NOT (clean AND c BETWEEN 60 AND 1500))) OVER (ORDER BY t ROWS UNBOUNDED PRECEDING) AS sg
  FROM s
),
r AS (
  SELECT c, sg, row_number() OVER (PARTITION BY sg ORDER BY t) AS k FROM x WHERE NOT brk
),
win AS (
  SELECT groupArray(c) AS cs, stddevPop(log(c)) AS sdl
  FROM r GROUP BY sg, intDiv(k - 1, 20) HAVING count() = 20
),
wrong AS (
  SELECT t, ok, typed, last_valid,
    leadInFrame(t, 1) OVER nx AS nt, leadInFrame(typed, 1) OVER nx AS ny, leadInFrame(ok, 1) OVER nx AS nok
  FROM w WHERE me
  WINDOW nx AS (ORDER BY t ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING)
),
since AS (
  SELECT c, duo, row_number() OVER (PARTITION BY mg ORDER BY t) AS j FROM s WHERE mg > 0 AND ok
),
ranked AS (
  SELECT cs, percent_rank() OVER (ORDER BY sdl DESC) AS pr FROM win
)
SELECT 'all' AS kind, count() AS n, quantilesExact(0.01, 0.1, 0.5, 0.9)(c) AS q FROM r
UNION ALL
SELECT 'locked' AS kind, count() AS n, quantilesExact(0.01, 0.1, 0.5, 0.9)(c) AS q
FROM (SELECT arrayJoin(cs) AS c FROM ranked WHERE pr >= 0.8)
UNION ALL
SELECT 'bump' AS kind, countIf(tr) AS n, [quantileExactIf(0.5)(c, NOT tr), quantileExactIf(0.5)(c, tr), 0, 0] AS q
FROM s WHERE clean AND c BETWEEN 60 AND 4000
UNION ALL
SELECT 'mistake' AS kind, countIf(j = 2) AS n,
  [quantileExactIf(0.5)(c, j > 20), quantileExactIf(0.5)(c, j = 2), quantileExactIf(0.5)(c, j = 3), quantileExactIf(0.5)(c, j IN (4, 5))] AS q
FROM since WHERE duo AND c BETWEEN 60 AND 4000
UNION ALL
SELECT 'notice' AS kind, count() AS n, [quantileExact(0.1)(nt - t), quantileExact(0.5)(nt - t), 0, 0] AS q
FROM wrong WHERE NOT ok AND typed = last_valid + 2 AND nt > t AND nt - t < 3000 AND ny = typed AND nok
FORMAT TSV
