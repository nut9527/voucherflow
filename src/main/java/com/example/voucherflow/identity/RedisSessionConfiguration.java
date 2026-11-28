package com.example.voucherflow.identity;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.session.data.redis.config.annotation.web.http.EnableRedisHttpSession;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "voucherflow.session-store", havingValue = "redis")
@EnableRedisHttpSession(redisNamespace = "vf:session")
class RedisSessionConfiguration {}
