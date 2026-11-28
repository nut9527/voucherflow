-- Sending reservations expire if the API exits before it observes a broker receipt.
local sending, accepted, reservation = KEYS[1], KEYS[2], KEYS[3]
local op, id, token = ARGV[1], ARGV[2], ARGV[6]
if op == 'completed' then
    redis.call('DEL', reservation)
    redis.call('ZREM', sending, id)
    redis.call('ZREM', accepted, id)
    return 'completed'
end
if op == 'confirmed' then
    if redis.call('GET', reservation) ~= token then return 'stale' end
    local started = redis.call('ZSCORE', sending, id)
    if started then
        redis.call('DEL', reservation)
        redis.call('ZREM', sending, id)
        redis.call('ZADD', accepted, 'NX', started, id)
    end
    return 'confirmed'
end
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
redis.call('ZREMRANGEBYSCORE', sending, '-inf', now - tonumber(ARGV[5]))
if redis.call('ZSCORE', accepted, id) then return 'confirmed' end
if redis.call('ZSCORE', sending, id) then
    local current = redis.call('GET', reservation)
    if current then return current end
else
    local oldest = redis.call('ZRANGE', accepted, 0, 0, 'WITHSCORES')
    if redis.call('ZCARD', sending) + redis.call('ZCARD', accepted) >= tonumber(ARGV[3])
        or (oldest[2] and now - tonumber(oldest[2]) >= tonumber(ARGV[4])) then return 'throttled' end
end
redis.call('SET', reservation, token, 'PX', ARGV[5])
redis.call('ZADD', sending, now, id)
return token
