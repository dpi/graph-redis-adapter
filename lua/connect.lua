-- connect(): creates the edge, or merges properties into the existing edge, when both nodes exist.
-- KEYS  <prefix>:keys
-- ARGV  prefix, from, to (qualified ids), the message for an unknown node, then property name, JSON value pairs
local P = ARGV[1]
local keys = redis.call('HMGET', KEYS[1], ARGV[2], ARGV[3])
if not keys[1] or not keys[2] then
    return redis.error_reply('GRAPH ' .. ARGV[4])
end
local from, to = keys[1], keys[2]

local fields = { to .. '|', '' }
for i = 5, #ARGV, 2 do
    fields[#fields + 1] = to .. '|' .. ARGV[i]
    fields[#fields + 1] = ARGV[i + 1]
end
redis.call('HSET', P .. ':o:' .. from, unpack(fields))
redis.call('SADD', P .. ':i:' .. to, from)
return 1
