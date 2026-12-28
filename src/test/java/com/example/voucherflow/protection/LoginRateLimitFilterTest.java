package com.example.voucherflow.protection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import tools.jackson.databind.json.JsonMapper;

class LoginRateLimitFilterTest {
    private final RedisRateLimiter limiter = mock(RedisRateLimiter.class);
    private final JsonMapper json = JsonMapper.builder().build();
    private final RateLimitProperties limits = config(true, 10);
    private final LoginRateLimitFilter filter = new LoginRateLimitFilter(limits, limiter, json);

    private static RateLimitProperties config(boolean enabled, int accountLimit) {
        return new RateLimitProperties(
                enabled,
                2,
                5,
                30,
                Duration.ofSeconds(1),
                Duration.ofMinutes(1),
                5,
                5,
                accountLimit);
    }

    private static MockHttpServletRequest login() {
        var request = new MockHttpServletRequest("POST", "/api/auth/login");
        request.setServletPath("/api/auth/login");
        request.setRemoteAddr("192.0.2.3");
        request.addHeader("X-Forwarded-For", "192.0.2.4");
        request.addParameter("username", "  Clerk.A  ");
        return request;
    }

    @Test
    void sharesTheAuthenticationNameAndUsesOnlyTheResolvedClientAddress() throws Exception {
        var request = login();
        var chain = new MockFilterChain();
        filter.doFilter(request, new MockHttpServletResponse(), chain);
        verify(limiter).acquireLogin("192.0.2.3", "clerk.a", limits);
        assertThat(chain.getRequest()).isSameAs(request);
    }

    @Test
    void missingAccountStillConsumesBudgetAndRedisFailureStopsAuthentication() throws Exception {
        var request = login();
        request.removeParameter("username");
        var chain = new MockFilterChain();
        var response = new MockHttpServletResponse();
        doThrow(AdmissionException.unavailable())
                .when(limiter)
                .acquireLogin("192.0.2.3", "", limits);
        filter.doFilter(request, response, chain);
        assertThat(chain.getRequest()).isNull();
        assertThat(response.getStatus()).isEqualTo(503);
        assertThat(response.getHeader("Retry-After")).isEqualTo("1");
        assertThat(response.getContentAsString()).contains("RATE_LIMIT_UNAVAILABLE");
    }

    @Test
    void disabledFilterAndNonLoginRoutesBypassBothChecks() throws Exception {
        var disabled = new LoginRateLimitFilter(config(false, 10), limiter, json);
        disabled.doFilter(login(), new MockHttpServletResponse(), new MockFilterChain());
        var logout = login();
        logout.setServletPath("/api/auth/logout");
        filter.doFilter(logout, new MockHttpServletResponse(), new MockFilterChain());
        verifyNoInteractions(limiter);
        assertThatThrownBy(() -> config(true, 0)).isInstanceOf(IllegalArgumentException.class);
    }
}
