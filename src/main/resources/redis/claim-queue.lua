-- 若 API 在收到 Broker 回执前退出，发送预约会在租约到期后释放。
local sending, accepted, reservation = KEYS[1], KEYS[2], KEYS[3]
local campaignSending, campaignAccepted = KEYS[4], KEYS[5]
local op, id, token = ARGV[1], ARGV[2], ARGV[6]
if op == 'lookup' then
    if redis.call('ZSCORE', accepted, id) or redis.call('EXISTS', KEYS[10]) == 1 then return 'confirmed' end
    return 'unknown'
end
if op == 'confirmed' or op == 'confirmed-ranked' then
    if redis.call('GET', reservation) ~= token then return '-1' end
    local started = redis.call('ZSCORE', sending, id)
    if started then
        redis.call('DEL', reservation)
        redis.call('ZREM', sending, id)
        redis.call('ZREM', campaignSending, id)
        local added = redis.call('ZADD', accepted, 'NX', started, id)
        if added == 0 then
            started = redis.call('ZSCORE', accepted, id)
        end
        redis.call('ZADD', campaignAccepted, started, id)
        if op == 'confirmed-ranked' and added == 1 then
            return tostring(redis.call('ZRANK', accepted, id))
        end
    end
    return '-1'
end
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
local lease = tonumber(ARGV[5])
if op == 'reserve-submit' and redis.call('EXISTS', KEYS[10]) == 1 then return 'confirmed' end
redis.call('ZREMRANGEBYSCORE', sending, '-inf', now - lease)
redis.call('ZREMRANGEBYSCORE', campaignSending, '-inf', now - lease)
local confirmedAt = redis.call('ZSCORE', accepted, id)
if confirmedAt then
    -- 旧版及旧快照只有全局记录；重试时按原始时间补齐活动索引。
    redis.call('ZADD', campaignAccepted, confirmedAt, id)
    return 'confirmed'
end
local started = redis.call('ZSCORE', sending, id)
if started then
    local current = redis.call('GET', reservation)
    if current then
        redis.call('ZADD', campaignSending, 'NX', started, id)
        redis.call('PEXPIRE', campaignSending, lease)
        return current
    end
else
    local capacity = tonumber(ARGV[3])
    local used = redis.call('ZCARD', sending) + redis.call('ZCARD', accepted)
    if used >= capacity then return 'global-full' end
    -- 旧消费者只清全局索引。仅在活动受限时检查一页，以全局确认时间为准。
    local function repairPage(offset)
        local page = redis.call('ZRANGE', campaignAccepted, offset, offset + 7, 'WITHSCORES')
        local remaining = 0
        for i = 1, #page, 2 do
            local score = redis.call('ZSCORE', accepted, page[i])
            if not score then
                redis.call('ZREM', campaignAccepted, page[i])
            else
                if score ~= page[i + 1] then redis.call('ZADD', campaignAccepted, score, page[i]) end
                remaining = remaining + 1
            end
        end
        return offset + remaining
    end
    local cutoff = now - tonumber(ARGV[4])
    local oldest = redis.call('ZRANGE', campaignAccepted, 0, 0, 'WITHSCORES')
    if oldest[2] and tonumber(oldest[2]) <= cutoff then
        if redis.call('ZSCORE', accepted, oldest[1]) == oldest[2] then return 'campaign-age' end
        repairPage(0)
        oldest = redis.call('ZRANGE', campaignAccepted, 0, 0, 'WITHSCORES')
        if oldest[2] and tonumber(oldest[2]) <= cutoff then return 'campaign-age' end
    end
    -- 半数基本份额；低于 75% 水位时允许活动借用，给后来活动保留余量。
    if used >= math.max(1, math.floor(capacity * 3 / 4)) then
        local inFlight = redis.call('ZCARD', campaignSending)
        local share = math.max(1, math.floor(capacity / 2))
        if inFlight >= share then return 'campaign-share' end
        if inFlight + redis.call('ZCARD', campaignAccepted) >= share then
            local offset = tonumber(redis.call('GET', KEYS[6])) or 0
            local nextOffset = repairPage(offset)
            local count = redis.call('ZCARD', campaignAccepted)
            if nextOffset > 0 and nextOffset < count then
                redis.call('SET', KEYS[6], nextOffset, 'PX', ARGV[4])
            else
                redis.call('DEL', KEYS[6])
            end
            if inFlight + count >= share then return 'campaign-share' end
        end
    end
    -- Pilot campaigns share the same Redis-second budget across API instances.
    -- Existing sending reservations and confirmed claims have already returned.
    if ARGV[7] == '1' then
        local rate = math.min(tonumber(ARGV[8]), tonumber(redis.call('GET', KEYS[7])) or tonumber(ARGV[8]))
        local function current(key)
            local state = redis.call('HMGET', key, 'sec', 'count')
            if state[1] == clock[1] then return tonumber(state[2]) end
            return 0
        end
        local all = current(KEYS[8])
        local own = current(KEYS[9])
        if all >= rate then return 'feedback-global' end
        if own >= math.floor(rate * 3 / 4) then return 'feedback-share' end
        redis.call('HSET', KEYS[8], 'sec', clock[1], 'count', all + 1)
        redis.call('HSET', KEYS[9], 'sec', clock[1], 'count', own + 1)
        redis.call('EXPIRE', KEYS[8], 2)
        redis.call('EXPIRE', KEYS[9], 2)
    end
end
redis.call('SET', reservation, token, 'PX', ARGV[5])
redis.call('ZADD', sending, now, id)
redis.call('ZADD', campaignSending, now, id)
redis.call('PEXPIRE', campaignSending, lease)
return token
