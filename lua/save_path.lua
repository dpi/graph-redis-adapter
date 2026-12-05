-- savePath(): stores the path's steps, replacing any previous steps, and merges the path's properties.
-- KEYS  <prefix>:keys, <prefix>:paths, <prefix>:p:<id>, <prefix>:s:<id>
-- ARGV  prefix, id, number of nodes n, the n nodes' qualified ids, then property name, JSON value pairs
local P, id, n = ARGV[1], ARGV[2], tonumber(ARGV[3])

local nodes = redis.call('HMGET', KEYS[1], unpack(ARGV, 4, 3 + n))
for i = 1, n do
    if not nodes[i] then
        return redis.error_reply('GRAPH Unknown node in path')
    end
end

for _, node in ipairs(redis.call('LRANGE', KEYS[4], 0, -1)) do
    redis.call('SREM', P .. ':u:' .. node, id)
end
redis.call('DEL', KEYS[4])
redis.call('RPUSH', KEYS[4], unpack(nodes))
for _, node in ipairs(nodes) do
    redis.call('SADD', P .. ':u:' .. node, id)
end

redis.call('SADD', KEYS[2], id)
if #ARGV > 3 + n then
    redis.call('HSET', KEYS[3], unpack(ARGV, 4 + n))
end
return 1
