-- disconnect(): deletes the edge and the edge's properties. Returns 1 when the edge existed.
-- KEYS  <prefix>:keys
-- ARGV  prefix, from, to (qualified ids)
local P = ARGV[1]
local keys = redis.call('HMGET', KEYS[1], ARGV[2], ARGV[3])
if not keys[1] or not keys[2] then
    return 0
end
local out, to = P .. ':o:' .. keys[1], keys[2]
if redis.call('HEXISTS', out, to .. '|') == 0 then
    return 0
end

-- Fields are <to>| and <to>|<prop>. Split at the first |, because a node key (a number) never contains |.
local doomed = {}
for _, f in ipairs(redis.call('HKEYS', out)) do
    if string.match(f, '^[^|]*') == to then
        doomed[#doomed + 1] = f
    end
end
redis.call('HDEL', out, unpack(doomed))
redis.call('SREM', P .. ':i:' .. to, keys[1])
return 1
