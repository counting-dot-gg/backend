WITH
lifetime AS (
  SELECT authorUUID FROM post
  WHERE threadId = {thread:UInt16} AND bitAnd(flags, 5) = 5 AND bitAnd(flags, 64) = 0
  GROUP BY authorUUID HAVING count() < {small:UInt64}
),
recent AS (
  SELECT authorUUID AS who, toInt64(intDiv(tsUs, 1000)) AS t, toInt64(validCountNumber) AS vc
  FROM post
  WHERE threadId = {thread:UInt16} AND bitAnd(flags, 5) = 5 AND bitAnd(flags, 64) = 0
    AND authorUUID IN (SELECT authorUUID FROM lifetime)
),
own AS (
  SELECT who, t - lagInFrame(t, 1) OVER a AS c, vc - lagInFrame(vc, 1) OVER a AS gap, row_number() OVER a AS k
  FROM recent
  WINDOW a AS (PARTITION BY who ORDER BY t ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
),
per AS (
  SELECT who, count() AS n, quantilesExact(0.01, 0.1, 0.5, 0.9)(c) AS q
  FROM own
  WHERE k > 1 AND gap BETWEEN 1 AND {rotation:Int64} AND c BETWEEN 60 AND 1500
  GROUP BY who HAVING n >= {min_cycles:UInt64}
)
SELECT count(), median(q[1]), median(q[3]), median(100 * log(q[3] / q[2]) / 1.2816), median(100 * log(q[4] / q[3]) / 1.2816)
FROM per
FORMAT TSV
