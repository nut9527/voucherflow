-- 先检查用户固定窗口额度，通过后再扣减活动令牌。
local count = redis.call('INCR', KEYS[1])
local ttl = count == 1 and -1 or redis.call('PTTL', KEYS[1])
if ttl < 0 then
    ttl = tonumber(ARGV[1])
    redis.call('PEXPIRE', KEYS[1], ttl)
end
if count > tonumber(ARGV[2]) then return {1, ttl} end

-- 令牌余额放大一百万倍后按整数保存，补充量不足一个令牌时也能累计。
local token = 1000000
local rate = tonumber(ARGV[3])
local capacity = tonumber(ARGV[4]) * token
local clock = redis.call('TIME')
local now = clock[1] * token + tonumber(clock[2])
local bucket = KEYS[2]
local state = redis.call('HMGET', bucket, 'balance', 'updated')
local updated = tonumber(state[2]) or now
local elapsed = math.max(0, now - updated)
local balance = math.min(capacity, (tonumber(state[1]) or capacity) + elapsed * rate)
local clockLag = math.max(0, updated - now)
if balance < token then
    return {2, math.ceil((clockLag + (token - balance) / rate) / 1000)}
end

balance = balance - token
redis.call('HSET', bucket, 'balance', string.format('%.0f', balance),
    'updated', string.format('%.0f', math.max(updated, now)))
-- 桶补满后即可让键过期，下次请求会按满桶初始化。
local untilFull = clockLag + (capacity - balance) / rate
-- Redis 的过期精度为毫秒。将补满时刻向上取整到毫秒，避免键提前过期。
redis.call('PEXPIRE', bucket, math.ceil((now % 1000 + untilFull) / 1000))
if KEYS[3] then
    -- 缓存异常由详情服务回源，已扣减的准入额度不重试。
    local detail = redis.pcall('GET', KEYS[3])
    if type(detail) == 'string' then return {0, 0, detail} end
end
return {0, 0}
