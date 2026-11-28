-- Apply limits in order. Rejection at the user limit leaves the campaign budget untouched.
local window = tonumber(ARGV[1])
for i, key in ipairs(KEYS) do
    local count = redis.call('INCR', key)
    local ttl = redis.call('PTTL', key)
    if count == 1 or ttl < 0 then
        redis.call('PEXPIRE', key, window)
        ttl = window
    end
    if count > tonumber(ARGV[i + 1]) then return {i, ttl} end
end
return {0, 0}
