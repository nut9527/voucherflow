-- 各进程上报 SQL 决定数、门店错误、借连接和入口超时。只使用已结束的 Redis 秒。
local samples, rateKey, history = KEYS[1], KEYS[2], KEYS[3]
local now = redis.call('TIME')
local sec = tonumber(now[1])
local policy = ARGV[9]
local fields = {'commits','errors','waiting','borrows','micros'}
local slot = tostring(sec % 4) .. ':'
if tonumber(redis.call('HGET', samples, slot .. 'sec')) ~= sec then
    redis.call('HSET', samples, slot .. 'sec', sec)
    for _, name in ipairs(fields) do redis.call('HSET', samples, slot .. name, 0) end
end
for i, name in ipairs(fields) do redis.call('HINCRBY', samples, slot .. name, ARGV[i]) end
-- 旧版本也可能先重置同一槽的五个原字段，入口计数单独按秒标记。
if tonumber(redis.call('HGET', samples, slot .. 'ingressSec')) ~= sec then
    redis.call('HSET', samples, slot .. 'ingressSec', sec, slot .. 'ingress', 0)
end
redis.call('HINCRBY', samples, slot .. 'ingress', ARGV[10] or '0')
-- 记录等待者所在进程的借用情况，避免被其他进程的大量快速借用稀释。
if tonumber(ARGV[3]) > 0 then
    local count = tonumber(ARGV[4])
    if count == 0 or tonumber(ARGV[5]) >= count * 10000 then
        redis.call('HSET', samples, slot .. 'slowWaitSec', sec)
    end
end
local priorSlot = tostring((sec - 1) % 4) .. ':'
local ingress = redis.call('HMGET', samples, priorSlot .. 'ingressSec', priorSlot .. 'ingress')
local ingressLast = tonumber(ingress[1]) == sec - 1 and tonumber(ingress[2]) or 0

local last = tonumber(redis.call('HGET', samples, 'last'))
local commits, errors, waiters, borrows, micros = 0, 0, 0, 0, 0
local fullSeconds, activeSeconds, newErrors, waitersLast, meanLast, commitsLast = 0, 0, 0, 0, 0, 0
for lag = 1, 3 do
    local key = tostring((sec - lag) % 4) .. ':'
    local row = redis.call('HMGET', samples, key .. 'sec', key .. 'commits', key .. 'errors',
        key .. 'waiting', key .. 'borrows', key .. 'micros')
    if tonumber(row[1]) == sec - lag then
        fullSeconds = fullSeconds + 1
        if tonumber(row[2]) > 0 then activeSeconds = activeSeconds + 1 end
        -- 上次决策只看到了 last-1。采样若跨过一个秒边界，仍处理尚未见过的错误。
        if not last or sec - lag >= last then newErrors = newErrors + tonumber(row[3]) end
        if lag == 1 then
            commitsLast = tonumber(row[2])
            waitersLast = tonumber(row[4])
            if tonumber(row[5]) > 0 then meanLast = math.floor(tonumber(row[6]) / tonumber(row[5])) end
        end
        commits = commits + tonumber(row[2])
        errors = errors + tonumber(row[3])
        waiters = math.max(waiters, tonumber(row[4]))
        borrows = borrows + tonumber(row[5])
        micros = micros + tonumber(row[6])
    end
end
local mean = borrows > 0 and math.floor(micros / borrows) or 0
local pending, age, ceiling = tonumber(ARGV[6]), tonumber(ARGV[7]), tonumber(ARGV[8])
local fallback = math.max(1, math.floor(ceiling / 4))
local published = tonumber(redis.call('GET', rateKey))
local rate = math.min(published or fallback, ceiling)
local stale = not published and last ~= nil
local streak = 0
-- 单个等待者只是瞬时采样。提交仍在推进且借用快、队龄低时，不累积为连续拥塞。
local isolatedWait = policy == 'balanced' and waitersLast == 1 and meanLast < 2500
    and commitsLast > 0 and age >= 0 and age < 250 and ingressLast == 0 and errors == 0
    and tonumber(redis.call('HGET', samples, priorSlot .. 'slowWaitSec')) ~= sec - 1
if (waitersLast > 0 and not isolatedWait) or meanLast >= 10000 then
    streak = 1
    if last == sec - 1 then streak = streak + (tonumber(redis.call('HGET', samples, 'waitStreak')) or 0) end
end

-- 只在全局决策时写一行，时间戳和反馈窗口均来自 Redis。失联期间仅记录一次回退。
local function record(before, reason)
    local event = cjson.encode({
        atMs = sec * 1000 + math.floor(tonumber(now[2]) / 1000), policy = policy,
        reason = reason, before = before, rate = rate, ceiling = ceiling, stale = stale,
        pending = pending, oldestMs = age, commits3s = commits, fullSeconds = fullSeconds,
        activeSeconds = activeSeconds, errors3s = errors, newErrors = newErrors,
        waiters3s = waiters, meanBorrowUs3s = mean, waitersLast = waitersLast,
        meanBorrowUsLast = meanLast, waitStreak = streak, isolatedWait = isolatedWait,
        ingressSaturatedLast = ingressLast
    })
    redis.call('RPUSH', history, event)
    redis.call('LTRIM', history, -300, -1)
    redis.call('EXPIRE', history, 600)
end

-- 只有拿到主库待办快照的实例能续期，每秒至多调一次。没有订单时低完成量是空闲。
if pending >= 0 and last ~= sec then
    local before, reason = rate, nil
    local backlog = age >= 250 and pending > commits / 4
    local legacy = policy == 'legacy'
    if newErrors > 0 or (legacy and errors > 0) then
        reason = 'store_error'
    elseif age >= 1000 then
        reason = 'severe_age'
    elseif backlog and (legacy or activeSeconds == 3) then
        reason = 'backlog'
    elseif legacy and waiters > 0 then
        reason = 'waiting'
    elseif legacy and mean >= 10000 then
        reason = 'slow_borrow'
    end
    if reason then
        -- 门店错误和严重队龄不等待窗口填满。保留原有的紧急降额幅度。
        local target = math.min(math.floor(rate * 0.8), math.floor(commits / 3 * 0.9))
        rate = math.max(1, math.floor(ceiling / 24), math.floor(rate / 2), target)
    elseif not legacy and ingressLast > ceiling / 2 and rate > math.ceil(ceiling / 2) then
        -- 大量请求已在鉴权前等满 200 ms。直接限制到半额，持续超时不会重复折半。
        reason = 'ingress_overload'
        rate = math.ceil(ceiling / 2)
    elseif not legacy and streak > 0 and streak % 2 == 0 then
        -- 连接压力按不重叠的两秒确认。单次瞬态不能遮住同秒的入口拥塞。
        reason = 'sustained_wait'
        rate = math.max(1, math.floor(ceiling / 24), math.floor(rate * 0.8))
    elseif not legacy and ingressLast > ceiling / 10 and rate > math.ceil(ceiling * 0.6) then
        reason = 'ingress_saturated'
        rate = math.max(math.ceil(ceiling * 0.6), math.floor(rate * 0.8))
    elseif not legacy and streak > 0 then
        reason = 'wait_hold'
    elseif not legacy and errors > 0 then
        reason = 'store_hold'
    elseif not legacy and backlog then
        reason = 'warming'
    elseif not legacy and ingressLast > 0 then
        reason = 'ingress_hold'
    elseif not last and pending == 0 then
        reason = 'initial_idle'
        rate = ceiling
    else
        reason = rate == ceiling and 'ceiling' or (pending == 0 and 'recover_idle' or 'recover')
        local step = pending == 0 and 0.10 or 0.05
        rate = math.min(ceiling, rate + math.max(1, math.floor(ceiling * step)))
    end
    redis.call('HSET', samples, 'last', sec, 'pending', pending, 'age', age,
        'waitStreak', streak, 'published', rate)
    redis.call('HDEL', samples, 'fallbackAt')
    redis.call('SET', rateKey, rate, 'EX', 4)
    record(before, reason)
elseif not last or sec - last >= 4 then
    pending, age = -1, -1
    if stale and redis.call('HSETNX', samples, 'fallbackAt', sec) == 1 then
        record(tonumber(redis.call('HGET', samples, 'published')) or fallback, 'stale_feedback')
    end
else
    pending, age = tonumber(redis.call('HGET', samples, 'pending')), tonumber(redis.call('HGET', samples, 'age'))
end
redis.call('EXPIRE', samples, 30)
return {rate, commits, pending, age, waiters, errors, mean}
