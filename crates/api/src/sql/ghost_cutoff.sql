SELECT tsUs
FROM post
WHERE threadId = {thread:UInt16} AND authorUUID = {uuid:String} AND bitAnd(flags, 5) = 5 AND bitAnd(flags, 64) = 0
  AND tsUs >= {floor:UInt64}
ORDER BY id DESC
LIMIT 1 OFFSET {cap:UInt32}
FORMAT TSV
