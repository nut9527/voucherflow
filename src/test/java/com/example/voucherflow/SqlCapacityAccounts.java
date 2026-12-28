package com.example.voucherflow;

import com.example.voucherflow.QueuedClaimLoadCheck.Account;
import com.example.voucherflow.identity.LoginPrincipal;
import com.example.voucherflow.identity.model.Role;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.web.context.HttpSessionSecurityContextRepository;
import org.springframework.security.web.csrf.CsrfToken;
import org.springframework.security.web.csrf.HttpSessionCsrfTokenRepository;
import org.springframework.security.web.csrf.XorCsrfTokenRequestAttributeHandler;
import org.springframework.session.Session;
import org.springframework.session.SessionRepository;

/** Only for disposable load fixtures. No login traffic or HTTP calls during session preparation. */
final class SqlCapacityAccounts {
    private static final HttpSessionCsrfTokenRepository csrf = new HttpSessionCsrfTokenRepository();
    private static final XorCsrfTokenRequestAttributeHandler mask =
            new XorCsrfTokenRequestAttributeHandler();

    static List<Account> prepare(JdbcTemplate db, SessionRepository<?> sessions, int count)
            throws Exception {
        String prefix = "sql-cap-" + UUID.randomUUID().toString().substring(0, 8) + "-";
        var users = new ArrayList<Account>(count);
        try (var writers = Executors.newFixedThreadPool(12)) {
            for (int base = 0; base < count; base += 500) {
                int size = Math.min(500, count - base);
                var names = new Object[size];
                for (int i = 0; i < size; i++) names[i] = prefix + (base + i);
                db.update(
                        "INSERT INTO users(username,password_hash,role) VALUES "
                                + String.join(
                                        ",", Collections.nCopies(size, "(?,'fixture','USER')")),
                        names);
                var ids =
                        db.queryForList(
                                "SELECT id FROM users WHERE username IN ("
                                        + String.join(",", Collections.nCopies(size, "?"))
                                        + ") ORDER BY id",
                                Long.class,
                                names);
                if (ids.size() != size)
                    throw new IllegalStateException("Missing SQL capacity fixtures");
                var tasks = new ArrayList<Callable<Account>>(size);
                for (long id : ids) tasks.add(() -> account(id, sessions));
                for (var result : writers.invokeAll(tasks)) users.add(result.get());
                if (users.size() % 5000 == 0 || users.size() == count)
                    System.out.printf("VF_SQL_CAPACITY sessions=%d/%d%n", users.size(), count);
            }
        }
        return users;
    }

    private static <S extends Session> Account account(long id, SessionRepository<S> repository) {
        var context = SecurityContextHolder.createEmptyContext();
        var principal = new LoginPrincipal(id, "sql-cap-" + id, Role.USER, null);
        context.setAuthentication(
                UsernamePasswordAuthenticationToken.authenticated(
                        principal, null, principal.getAuthorities()));
        S session = repository.createSession();
        session.setAttribute(
                HttpSessionSecurityContextRepository.SPRING_SECURITY_CONTEXT_KEY, context);
        // Run Spring's own CSRF generation and masking, just as GET /api/auth/csrf would.
        var request = new MockHttpServletRequest();
        var response = new MockHttpServletResponse();
        mask.handle(request, response, csrf.loadDeferredToken(request, response));
        String token = ((CsrfToken) request.getAttribute(CsrfToken.class.getName())).getToken();
        var attributes = request.getSession().getAttributeNames();
        while (attributes.hasMoreElements()) {
            var name = attributes.nextElement();
            session.setAttribute(name, request.getSession().getAttribute(name));
        }
        repository.save(session);
        return new Account(
                id,
                "SESSION="
                        + Base64.getEncoder()
                                .encodeToString(session.getId().getBytes(StandardCharsets.UTF_8)),
                token);
    }
}
