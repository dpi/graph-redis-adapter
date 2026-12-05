-- import(): returns the nodes' keys in the order of the ids, making a key for each new node.
-- KEYS  <prefix>:keys, <prefix>:ids, <prefix>:seq
-- ARGV  qualified ids
local keys = redis.call('HMGET', KEYS[1], unpack(ARGV))
for i, id in ipairs(ARGV) do
    if not keys[i] then
        local key = redis.call('HGET', KEYS[1], id) -- the same id earlier in ARGV
        if not key then
            key = tostring(redis.call('INCR', KEYS[3]))
            redis.call('HSET', KEYS[1], id, key)
            redis.call('HSET', KEYS[2], key, id)
        end
        keys[i] = key
    end
end
return keys
