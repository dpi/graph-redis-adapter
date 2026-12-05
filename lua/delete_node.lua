-- deleteNode(): deletes the node and every edge into or out of the node, unless a saved path goes through the node.
-- Returns 1 when the node existed.
-- KEYS  <prefix>:keys, <prefix>:ids
-- ARGV  prefix, qualified id, the node's name for error messages
local P, id, named = ARGV[1], ARGV[2], ARGV[3]

local key = redis.call('HGET', KEYS[1], id)
if not key then
    return 0
end
local path = redis.call('SRANDMEMBER', P .. ':u:' .. key)
if path then
    return redis.error_reply("GRAPH Node '" .. named .. "' is on saved path '" .. path .. "'")
end

-- Outgoing edges: remove this node from each target node's inbound set.
for _, f in ipairs(redis.call('HKEYS', P .. ':o:' .. key)) do
    local target, prop = string.match(f, '^(.*)|([%w_]*)$')
    if prop == '' then
        redis.call('SREM', P .. ':i:' .. target, key)
    end
end

-- Incoming edges: remove the edge to this node, and the edge's properties, from each start node.
for _, source in ipairs(redis.call('SMEMBERS', P .. ':i:' .. key)) do
    local out = P .. ':o:' .. source
    local doomed = {}
    for _, f in ipairs(redis.call('HKEYS', out)) do
        if string.match(f, '^(.*)|[%w_]*$') == key then
            doomed[#doomed + 1] = f
        end
    end
    redis.call('HDEL', out, unpack(doomed))
end

redis.call('DEL', P .. ':n:' .. key, P .. ':o:' .. key, P .. ':i:' .. key)
redis.call('HDEL', KEYS[1], id)
redis.call('HDEL', KEYS[2], key)
return 1
