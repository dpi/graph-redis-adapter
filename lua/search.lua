-- CompactGraph's path searches (fewestHops, cheapestPaths, reachable), run inside the server in one round trip,
-- with the same rules as CompactGraph. Only ids and weights come back, and PHP loads the data.
--
-- Ids are qualified ids (StorageIds). The search walks node keys, and reads each key's id from <prefix>:ids on the way.
-- Every key shares KEYS[1]'s hash tag, so every key is in the same slot, as a cluster requires.
--
-- The budget caps the work (edges examined, partial paths made). Past the budget the script returns 'budget', and
-- the adapter searches in PHP instead.
--
-- KEYS[1]  <prefix>:keys
-- ARGV     prefix, mode (fewest|cheapest|reachable), from, to, maxHops, weightProp, costProp, maxCost, limit,
--          filter as JSON {e: [[prop, op, value]...], n: [...], x: exemptStart}, budget
-- Returns  {status ('ok'|'budget'), nodes expanded, work, result}: result is a list of node ids (fewest), of
--          {weight, cost, id...} (cheapest, numbers as %.17g strings, cost '' without a cost property), or a flat
--          id, hops, via, id, hops, via... (reachable, unsorted; via is the lowest id one hop nearer)

local P = ARGV[1]
local mode = ARGV[2]
local fromId, toId = ARGV[3], ARGV[4]
local maxHops = tonumber(ARGV[5])
local weightProp = ARGV[6] ~= '' and ARGV[6] or nil
local costProp = ARGV[7] ~= '' and ARGV[7] or nil
local maxCost = ARGV[8] ~= '' and tonumber(ARGV[8]) or nil
local limit = tonumber(ARGV[9])
local filter = cjson.decode(ARGV[10])
local budget = tonumber(ARGV[11])

local expanded, work = 0, 0
local BUDGET = {}

-- Compares strings by bytes, as PHP's strcmp() and SQL's binary collations do. Lua's < follows the locale.
local function byteless(a, b)
    local n = math.min(#a, #b)
    for i = 1, n do
        local x, y = string.byte(a, i), string.byte(b, i)
        if x ~= y then
            return x < y
        end
    end
    return #a < #b
end

-- The same as Condition::matches(), operator for operator.
local function same(a, b)
    local ta, tb = type(a), type(b)
    if ta ~= tb or ta == 'table' then
        return false
    end
    return a == b
end

local function compare(a, b)
    local ta, tb = type(a), type(b)
    if ta == 'number' and tb == 'number' then
        return a < b and -1 or (a > b and 1 or 0)
    end
    if ta == 'string' and tb == 'string' then
        if a == b then
            return 0
        end
        return byteless(a, b) and -1 or 1
    end
    return nil
end

local function matches(op, value, actual)
    if actual == nil then
        return op == '!='
    end
    if op == '=' then
        return same(actual, value)
    elseif op == '!=' then
        return not same(actual, value)
    elseif op == 'in' then
        for _, v in ipairs(value) do
            if same(actual, v) then
                return true
            end
        end
        return false
    end
    local c = compare(actual, value)
    if op == '<' then
        return (c or 1) < 0
    elseif op == '<=' then
        return (c or 1) <= 0
    elseif op == '>' then
        return (c or -1) > 0
    end
    return (c or -1) >= 0 -- '>='
end

local function allMatch(conditions, props)
    for _, c in ipairs(conditions) do
        if not matches(c[2], c[3], props[c[1]]) then
            return false
        end
    end
    return true
end

local function nonNegative(v)
    if type(v) == 'number' and v >= 0 then
        return v
    end
    return nil
end

-- The node properties that the node conditions read. A node's id counts as a property of the node (see nodeAccepts()).
local nodeFields, wanted = {}, {}
for _, c in ipairs(filter.n) do
    if not wanted[c[1]] then
        wanted[c[1]] = true
        nodeFields[#nodeFields + 1] = c[1]
    end
end

-- Each key's qualified id, read as the search reaches the key.
local ids = {}
local function learn(keys)
    local unknown = {}
    for _, k in ipairs(keys) do
        if ids[k] == nil then
            unknown[#unknown + 1] = k
        end
    end
    if #unknown > 0 then
        local found = redis.call('HMGET', P .. ':ids', unpack(unknown))
        for i, k in ipairs(unknown) do
            ids[k] = found[i]
        end
    end
end

-- The edge properties that the weight, cost or filter read.
local edgeFields = {}
if weightProp then edgeFields[weightProp] = true end
if costProp then edgeFields[costProp] = true end
for _, c in ipairs(filter.e) do
    edgeFields[c[1]] = true
end

local accepted = {}
local function nodeAccepts(key)
    local a = accepted[key]
    if a ~= nil then
        return a
    end
    a = true
    if #filter.n > 0 then
        local props = {}
        local values = redis.call('HMGET', P .. ':n:' .. key, unpack(nodeFields))
        for i, f in ipairs(nodeFields) do
            if values[i] then
                props[f] = cjson.decode(values[i])
            end
        end
        learn({ key })
        local property, value = string.match(ids[key], '^([^:]*):(.*)$')
        props[property] = value
        a = allMatch(filter.n, props)
    end
    accepted[key] = a
    return a
end

-- The keys of the start and end nodes, or false for a node that does not exist.
local from = redis.call('HGET', KEYS[1], fromId)
local to = toId ~= '' and redis.call('HGET', KEYS[1], toId) or false
if from then ids[from] = fromId end
if to then ids[to] = toId end

local startOnly = false

-- The usable edges out of a node, sorted by the target's id: {target key, weight, cost}. A field of <prefix>:o:<key>
-- is <target>| (the edge exists) or <target>|<prop> (one property, as JSON), split at the
-- first |, because a node key (a number) never contains | and a property name may.
local adjacency = {}
local function out(key)
    local list = adjacency[key]
    if list then
        return list
    end
    expanded = expanded + 1

    local flat = redis.call('HGETALL', P .. ':o:' .. key)
    local targets, props = {}, {}
    for i = 1, #flat, 2 do
        local t, prop = string.match(flat[i], '^([^|]*)|(.*)$')
        if prop == '' then
            targets[#targets + 1] = t
        elseif edgeFields[prop] then
            local m = props[t]
            if not m then
                m = {}
                props[t] = m
            end
            m[prop] = cjson.decode(flat[i + 1])
        end
    end
    learn(targets)
    table.sort(targets, function(a, b) return byteless(ids[a], ids[b]) end)

    list = {}
    for _, t in ipairs(targets) do
        work = work + 1
        if work > budget then
            error(BUDGET)
        end
        local e = props[t] or {}
        if not (startOnly and t == from) and allMatch(filter.e, e) and nodeAccepts(t) then
            local w = weightProp and nonNegative(e[weightProp])
            local c = costProp and nonNegative(e[costProp])
            if (not weightProp or w) and (not costProp or c) then
                list[#list + 1] = { t, w, c }
            end
        end
    end
    adjacency[key] = list
    return list
end

-- The qualified ids of the keys, in order.
local function idsOf(keys)
    local list = {}
    for i, k in ipairs(keys) do
        list[i] = ids[k]
    end
    return list
end

-- Whether a search may start at `from`: `from` exists and passes the node conditions, or the filter exempts the start.
local function start()
    if not from then
        return false
    end
    startOnly = not nodeAccepts(from)
    return not startOnly or filter.x == true
end

local function fewest()
    if not start() then
        return {}
    end
    if from == to then
        return startOnly and {} or { fromId }
    end
    if not to or not nodeAccepts(to) then
        return {}
    end

    local depth, parent = { [from] = 0 }, {}
    local queue, head = { from }, 1
    while head <= #queue do
        local current = queue[head]
        head = head + 1
        if depth[current] < maxHops then
            for _, e in ipairs(out(current)) do
                local nextId = e[1]
                if depth[nextId] == nil then
                    depth[nextId] = depth[current] + 1
                    parent[nextId] = current
                    if nextId == to then
                        local route = {}
                        local at = to
                        while at do
                            table.insert(route, 1, at)
                            at = parent[at]
                        end
                        return idsOf(route)
                    end
                    queue[#queue + 1] = nextId
                end
            end
        end
    end
    return {}
end

local function reachable()
    if not start() then
        return {}
    end

    local depth, via = { [from] = 0 }, {}
    local queue, head = { from }, 1
    while head <= #queue do
        local current = queue[head]
        head = head + 1
        if depth[current] < maxHops then
            for _, e in ipairs(out(current)) do
                local nextId = e[1]
                if depth[nextId] == nil then
                    depth[nextId] = depth[current] + 1
                    via[nextId] = current
                    queue[#queue + 1] = nextId
                elseif depth[nextId] == depth[current] + 1 and byteless(ids[current], ids[via[nextId]]) then
                    via[nextId] = current
                end
            end
        end
    end

    local rows = {}
    for i = 2, #queue do
        local key = queue[i]
        rows[#rows + 1] = ids[key]
        rows[#rows + 1] = depth[key]
        rows[#rows + 1] = ids[via[key]]
    end
    return rows
end

-- A binary min-heap of partial paths, by weight, then by the order the paths were made.
local function less(a, b)
    return a.w < b.w or (a.w == b.w and a.seq < b.seq)
end

local function push(heap, item)
    heap[#heap + 1] = item
    local i = #heap
    while i > 1 do
        local p = math.floor(i / 2)
        if not less(heap[i], heap[p]) then
            break
        end
        heap[i], heap[p] = heap[p], heap[i]
        i = p
    end
end

local function pop(heap)
    local top = heap[1]
    local last = heap[#heap]
    heap[#heap] = nil
    local n = #heap
    if n > 0 then
        heap[1] = last
        local i = 1
        while true do
            local l, r, m = 2 * i, 2 * i + 1, i
            if l <= n and less(heap[l], heap[m]) then m = l end
            if r <= n and less(heap[r], heap[m]) then m = r end
            if m == i then
                break
            end
            heap[i], heap[m] = heap[m], heap[i]
            i = m
        end
    end
    return top
end

-- A partial path is a chain back to the start, {w, seq, c, at, prev, len}, so making a new partial path copies
-- nothing. A path has at most maxHops + 1 nodes, so walking the chain to rule out a cycle is cheaper than keeping a
-- visited set per path.
local function visits(partial, id)
    while partial do
        if partial.at == id then
            return true
        end
        partial = partial.prev
    end
    return false
end

local function cheapest()
    if from == to or not start() then
        return {}
    end
    if not to or not nodeAccepts(to) then
        return {}
    end

    local heap, seq = {}, 0
    push(heap, { w = 0, seq = seq, c = 0, at = from, prev = nil, len = 1 })

    local found = {}
    while #heap > 0 and #found < limit do
        local partial = pop(heap)
        if partial.at == to then
            local row = { string.format('%.17g', partial.w), costProp and string.format('%.17g', partial.c) or '' }
            local step = partial
            for i = partial.len + 2, 3, -1 do
                row[i] = ids[step.at]
                step = step.prev
            end
            found[#found + 1] = row
        elseif partial.len <= maxHops then -- n nodes = n - 1 hops
            for _, e in ipairs(out(partial.at)) do
                local nextId = e[1]
                if not visits(partial, nextId) then
                    local cost = partial.c
                    local within = true
                    if costProp then
                        cost = cost + e[3]
                        within = maxCost == nil or cost <= maxCost
                    end
                    if within then
                        work = work + 1
                        if work > budget then
                            error(BUDGET)
                        end
                        seq = seq + 1
                        push(heap, { w = partial.w + e[2], seq = seq, c = cost, at = nextId, prev = partial, len = partial.len + 1 })
                    end
                end
            end
        end
    end
    return found
end

local searches = { fewest = fewest, cheapest = cheapest, reachable = reachable }
local ok, result = pcall(searches[mode])
if not ok then
    if result == BUDGET then
        return { 'budget', expanded, work, {} }
    end
    error(result, 0)
end
return { 'ok', expanded, work, result }
