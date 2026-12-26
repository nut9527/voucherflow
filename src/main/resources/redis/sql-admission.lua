-- 全局、活跃活动及活动份额使用同一 hash slot。反馈过期后所有 API 共享保守上限。
local ceiling, burst, id = tonumber(ARGV[1]), tonumber(ARGV[2]), ARGV[3]
local fallback = math.max(1, math.floor(ceiling / 4))
local rate = math.min(ceiling, tonumber(redis.call('GET', KEYS[1])) or fallback)
local capacity = math.max(1, math.floor(burst * rate / ceiling))
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)

-- 最近一秒内请求过的活动平分新增额度，拒绝的活动也保留份额。
redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', now - 1000)
redis.call('ZADD', KEYS[3], now, id)
redis.call('PEXPIRE', KEYS[3], 2000)
local count = redis.call('ZCARD', KEYS[3])
local function refill(key, limit, perSecond)
    local bucket = redis.call('HMGET', key, 'time', 'tokens', 'pressureUntil', 'severeUntil')
    local last = tonumber(bucket[1]) or now
    local balance = tonumber(bucket[2]) or limit
    return math.min(limit, balance + math.max(0, now - last) * perSecond / 1000), math.max(last, now),
        tonumber(bucket[3]) or 0, tonumber(bucket[4]) or 0
end

local balance, last, pressureUntil, severeUntil = refill(KEYS[2], capacity, rate)
if balance < 1 then return 'global' end
-- 两个入口共享一个短暂的拥塞窗口。多活动竞争时停止借用，并保留四分之一份额给在途请求。
-- 只修改活动分配，不重复降低反馈控制器已收缩的全局速率。无新信号时一个入口等待周期后恢复。
if count > 1 then
    if ARGV[4] == '2' and severeUntil < now + 100 then
        severeUntil = now + 200
        redis.call('HSET', KEYS[2], 'severeUntil', severeUntil)
    elseif ARGV[4] == '1' and pressureUntil < now + 100 then
        pressureUntil = now + 200
        redis.call('HSET', KEYS[2], 'pressureUntil', pressureUntil)
    end
end
-- 入口占用超过四分之三且已明显排队时沿用四分之一额度。普通压力不能提前解除重压。
local severe = count > 1 and now < severeUntil
local pressured = severe or (count > 1 and now < pressureUntil)
local share = pressured and math.min(rate, severe and fallback or ceiling * 0.75) or rate
local available, updated = refill(KEYS[4], math.max(1, capacity / count), share / count)
-- 只在余额充足时借用。保留四分之一突发余量，避免热活动抢完普通活动的令牌。
local borrowed = available < 1
if borrowed and (pressured or balance - 1 < math.max(1, capacity / 4)) then return 'campaign' end
redis.call('HSET', KEYS[2], 'time', last, 'tokens', balance - 1)
redis.call('PEXPIRE', KEYS[2], 1000 + math.ceil(capacity * 1000 / rate))
redis.call('HSET', KEYS[4], 'time', updated, 'tokens', borrowed and available or available - 1)
redis.call('PEXPIRE', KEYS[4], 2000)
return borrowed and 'borrow' or 'share'
