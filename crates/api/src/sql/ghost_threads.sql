SELECT threadId, count()
FROM post
WHERE threadId IN {threads:Array(UInt16)} AND authorUUID = {uuid:String} AND bitAnd(flags, 5) = 5 AND bitAnd(flags, 64) = 0
  AND tsUs >= {floor:UInt64}
GROUP BY threadId
FORMAT TSV
