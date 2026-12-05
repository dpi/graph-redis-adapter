-- upsertNode(): makes a key for a new node, and merges the node's properties.
-- KEYS  <prefix>:keys, <prefix>:ids, <prefix>:seq
-- ARGV  prefix, qualified id, then property name, JSON value pairs
local P, id = ARGV[1], ARGV[2]

local key = redis.call('HGET', KEYS[1], id)
if not key then
    key = tostring(redis.call('INCR', KEYS[3]))
    redis.call('HSET', KEYS[1], id, key)
    redis.call('HSET', KEYS[2], key, id)
end
if #ARGV > 2 then
    redis.call('HSET', P .. ':n:' .. key, unpack(ARGV, 3))
end
return key
