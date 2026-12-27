-- 来源和来源内账号共用一次原子准入。两者都通过后才计数，避免单账号重试挤占全店额度。
local window = tonumber(ARGV[1])
local scope, retry = 0, 0
for i, key in ipairs(KEYS) do
    local count = redis.call('GET', key)
    if count then
        local ttl = redis.call('PTTL', key)
        if ttl < 0 then
            redis.call('PEXPIRE', key, window)
            ttl = window
        end
        if tonumber(count) >= tonumber(ARGV[i + 1]) then
            if scope == 0 then scope = i end
            retry = math.max(retry, ttl)
        end
    end
end
-- 取两个受限窗口中较晚的恢复时间。拒绝请求既不续期，也不为新账号分配键。
if scope ~= 0 then return {scope, retry} end
for _, key in ipairs(KEYS) do
    if redis.call('INCR', key) == 1 then redis.call('PEXPIRE', key, window) end
end
return {0, 0}
