-- deletePath(): deletes the saved path and the path's steps, and keeps the nodes. Returns 1 when the path existed.
-- KEYS  <prefix>:paths, <prefix>:p:<id>, <prefix>:s:<id>
-- ARGV  prefix, id
local P, id = ARGV[1], ARGV[2]
if redis.call('SREM', KEYS[1], id) == 0 then
    return 0
end
for _, node in ipairs(redis.call('LRANGE', KEYS[3], 0, -1)) do
    redis.call('SREM', P .. ':u:' .. node, id)
end
redis.call('DEL', KEYS[2], KEYS[3])
return 1
