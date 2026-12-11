-- Four constant-size slots: one being written and three complete seconds.
local samples, rateKey, accepted = KEYS[1], KEYS[2], KEYS[3]
local clock = redis.call('TIME')
local sec = tonumber(clock[1])
local now = sec * 1000 + math.floor(clock[2] / 1000)
local prefix = tostring(sec % 4) .. ':'
if tonumber(redis.call('HGET', samples, prefix .. 'sec')) ~= sec then
    redis.call('HSET', samples, prefix .. 'sec', sec, prefix .. 'commits', 0,
        prefix .. 'redeems', 0, prefix .. 'slow', 0)
end
redis.call('HINCRBY', samples, prefix .. 'commits', ARGV[1])
redis.call('HINCRBY', samples, prefix .. 'redeems', ARGV[2])
redis.call('HINCRBY', samples, prefix .. 'slow', ARGV[3])
local ceiling = tonumber(ARGV[4])
local rate = math.min(ceiling, tonumber(redis.call('GET', rateKey)) or ceiling)
local commits, redeems, slow = 0, 0, 0
for lag = 1, 3 do
    local p = tostring((sec - lag) % 4) .. ':'
    local slot = redis.call('HMGET', samples, p .. 'sec', p .. 'commits', p .. 'redeems', p .. 'slow')
    if tonumber(slot[1]) == sec - lag then
        commits = commits + tonumber(slot[2])
        redeems = redeems + tonumber(slot[3])
        slow = slow + tonumber(slot[4])
    end
end
local oldest = redis.call('ZRANGE', accepted, 0, 0, 'WITHSCORES')[2]
local age = oldest and math.max(0, now - tonumber(oldest)) or 0
local slowRatio = redeems > 0 and math.min(1000, math.floor(slow * 1000 / redeems)) or 0
-- Only one process adjusts the shared limit in each Redis second.
local last = tonumber(redis.call('HGET', samples, 'last')) or 0
if last ~= sec then
    local slowStore = redeems >= 5 and slowRatio > 50
    local queueTarget = math.min(5000, tonumber(ARGV[6]))
    local lowCapacity = age >= queueTarget * 0.6 and commits < tonumber(ARGV[5]) * 3 * 0.8
    local pressure = slowStore or age >= queueTarget or lowCapacity
    local streak = 0
    if pressure then
        streak = 1
        if last == sec - 1 then streak = streak + (tonumber(redis.call('HGET', samples, 'streak')) or 0) end
        if streak >= 2 then
            local sustainable = math.floor(commits / 3 * 0.9)
            rate = math.max(4, math.ceil(rate / 2), math.min(math.floor(rate * 0.8), sustainable))
        end
    else
        rate = math.min(ceiling, rate + math.max(1, math.ceil(ceiling / 10)))
    end
    redis.call('HSET', samples, 'last', sec, 'streak', streak)
    redis.call('SET', rateKey, rate, 'EX', 5)
end
redis.call('EXPIRE', samples, 8)
return {rate, commits, age, slowRatio}
