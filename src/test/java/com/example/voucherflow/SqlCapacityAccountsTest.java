package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.example.voucherflow.identity.LoginPrincipal;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.security.core.context.SecurityContext;
import org.springframework.security.web.context.HttpSessionSecurityContextRepository;
import org.springframework.security.web.csrf.HttpSessionCsrfTokenRepository;
import org.springframework.security.web.csrf.XorCsrfTokenRequestAttributeHandler;
import org.springframework.session.MapSessionRepository;

class SqlCapacityAccountsTest {
    @Test
    void preparedSessionsHaveIndependentOwnersAndResolvableMaskedCsrfTokens() throws Exception {
        var db = mock(JdbcTemplate.class);
        when(db.queryForList(anyString(), eq(Long.class), any(Object[].class)))
                .thenReturn(List.of(71L, 72L));
        var sessions = new MapSessionRepository(new ConcurrentHashMap<>());
        var users = SqlCapacityAccounts.prepare(db, sessions, 2);
        assertThat(users.getFirst().csrf()).isNotEqualTo(users.getLast().csrf());
        for (var account : users) {
            var id =
                    new String(
                            Base64.getDecoder()
                                    .decode(account.cookie().substring("SESSION=".length())),
                            StandardCharsets.UTF_8);
            var session = sessions.findById(id);
            SecurityContext context =
                    session.getAttribute(
                            HttpSessionSecurityContextRepository.SPRING_SECURITY_CONTEXT_KEY);
            assertThat(((LoginPrincipal) context.getAuthentication().getPrincipal()).id())
                    .isEqualTo(account.id());
            var request = new MockHttpServletRequest("POST", "/api/campaigns/1/claim");
            for (String name : session.getAttributeNames())
                request.getSession().setAttribute(name, session.getAttribute(name));
            request.addHeader("X-CSRF-TOKEN", account.csrf());
            var stored = new HttpSessionCsrfTokenRepository().loadToken(request);
            var resolved =
                    new XorCsrfTokenRequestAttributeHandler()
                            .resolveCsrfTokenValue(request, stored);
            assertThat(resolved).isEqualTo(stored.getToken()).isNotEqualTo(account.csrf());
        }
    }
}
