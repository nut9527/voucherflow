package com.example.voucherflow.common;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import org.junit.jupiter.api.Test;
import org.mybatis.spring.MyBatisSystemException;
import org.springframework.boot.test.context.TestComponent;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

class DatabaseOverloadTest {
    @TestComponent
    @RestController
    static class Lookup {
        @GetMapping("/lookup")
        String lookup() {
            throw new MyBatisSystemException(
                    "Lookup failed", new CannotGetJdbcConnectionException("Pool exhausted"));
        }
    }

    @Test
    void mapperConnectionTimeoutReturnsRetryableOverload() throws Exception {
        MockMvcBuilders.standaloneSetup(new Lookup())
                .setControllerAdvice(new GlobalExceptionHandler())
                .build()
                .perform(get("/lookup"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(header().string("Retry-After", "1"))
                .andExpect(jsonPath("$.code").value("SYSTEM_BUSY"));
    }
}
