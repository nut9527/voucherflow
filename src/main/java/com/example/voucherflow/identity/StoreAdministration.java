package com.example.voucherflow.identity;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.common.PageQuery;
import com.example.voucherflow.common.PageResult;
import com.example.voucherflow.identity.mapper.UserMapper;
import com.example.voucherflow.identity.model.Role;
import com.example.voucherflow.identity.model.UserRow;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.simple.SimpleJdbcInsert;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** 管理店员的门店归属，权限变更与审计记录在同一事务提交。 */
@Service
public class StoreAdministration {
    public record Change(
            String id,
            String clerkId,
            String operatorId,
            String action,
            String fromStoreId,
            String toStoreId,
            String reason,
            Instant createdAt) {}

    private static final String AUDIT =
            """
            SELECT id,clerk_id,operator_id,action,from_store_id,to_store_id,reason,created_at
            FROM clerk_assignment_audit
            """;
    private final JdbcTemplate jdbc;
    private final SimpleJdbcInsert insertStore;
    private final SimpleJdbcInsert insertChange;
    private final CurrentUser currentUser;
    private final UserMapper users;
    private final PasswordEncoder encoder;

    public StoreAdministration(
            JdbcTemplate jdbc, CurrentUser currentUser, UserMapper users, PasswordEncoder encoder) {
        this.jdbc = jdbc;
        this.insertStore =
                new SimpleJdbcInsert(jdbc)
                        .withTableName("stores")
                        .usingColumns("name")
                        .usingGeneratedKeyColumns("id");
        this.insertChange =
                new SimpleJdbcInsert(jdbc)
                        .withTableName("clerk_assignment_audit")
                        .usingColumns(
                                "clerk_id",
                                "operator_id",
                                "action",
                                "from_store_id",
                                "to_store_id",
                                "reason")
                        .usingGeneratedKeyColumns("id");
        this.currentUser = currentUser;
        this.users = users;
        this.encoder = encoder;
    }

    public String createStore(String name) {
        currentUser.requireAdminId();
        return insertStore.executeAndReturnKey(Map.of("name", name.strip())).toString();
    }

    @Transactional
    public String createClerk(long storeId, String username, String password) {
        currentUser.requireAdminId();
        requireStore(storeId);
        // BCrypt 最多接受 72 字节，含多字节字符的密码即使通过字符数校验也可能超长。
        if (password.getBytes(StandardCharsets.UTF_8).length > 72) {
            throw new BusinessException(ErrorCode.VALIDATION_ERROR, "密码过长");
        }
        var row = new UserRow();
        row.setUsername(username.toLowerCase(Locale.ROOT));
        row.setPasswordHash(encoder.encode(password));
        row.setRole(Role.CLERK);
        row.setStoreId(storeId);
        try {
            users.insert(row);
        } catch (DuplicateKeyException ex) {
            throw new BusinessException(ErrorCode.USERNAME_TAKEN);
        }
        return row.getId().toString();
    }

    @Transactional
    public Change transfer(long storeId, long clerkId, long targetStoreId, String reason) {
        long operator = currentUser.requireAdminId();
        if (targetStoreId == storeId) {
            throw new BusinessException(ErrorCode.VALIDATION_ERROR, "调入门店须与原门店不同");
        }
        requireStore(targetStoreId);
        lockActiveClerk(storeId, clerkId);
        jdbc.update("UPDATE users SET store_id=? WHERE id=?", targetStoreId, clerkId);
        return recordChange(clerkId, operator, "TRANSFER", storeId, targetStoreId, reason);
    }

    @Transactional
    public Change disable(long storeId, long clerkId, String reason) {
        long operator = currentUser.requireAdminId();
        lockActiveClerk(storeId, clerkId);
        jdbc.update("UPDATE users SET clerk_disabled_at=UTC_TIMESTAMP(3) WHERE id=?", clerkId);
        return recordChange(clerkId, operator, "DISABLE", storeId, null, reason);
    }

    public PageResult<Change> audit(long clerkId, PageQuery page) {
        currentUser.requireAdminId();
        return PageResult.of(
                jdbc.query(
                        AUDIT + " WHERE clerk_id=? AND id>? ORDER BY id LIMIT ?",
                        StoreAdministration::change,
                        clerkId,
                        page.afterId(),
                        page.size() + 1),
                page.size(),
                Change::id);
    }

    private void requireStore(long storeId) {
        if (!Boolean.TRUE.equals(
                jdbc.queryForObject(
                        "SELECT EXISTS(SELECT 1 FROM stores WHERE id=?)",
                        Boolean.class,
                        storeId))) {
            throw new BusinessException(ErrorCode.NOT_FOUND);
        }
    }

    // 核销和交班以共享锁读取同一行。等待锁后重新核对原门店，防止并发管理请求覆盖已提交的调店。
    private void lockActiveClerk(long storeId, long clerkId) {
        var active =
                jdbc.query(
                        """
                SELECT store_id,clerk_disabled_at FROM users WHERE id=? AND role='CLERK' FOR UPDATE
                """,
                        (r, n) ->
                                r.getLong("store_id") == storeId
                                        && r.getObject("clerk_disabled_at") == null,
                        clerkId);
        if (active.isEmpty()) throw new BusinessException(ErrorCode.NOT_FOUND);
        if (!active.getFirst()) throw new BusinessException(ErrorCode.REVISION_CONFLICT);
    }

    private Change recordChange(
            long clerk, long operator, String action, long from, Long to, String reason) {
        var values =
                new MapSqlParameterSource()
                        .addValue("clerk_id", clerk)
                        .addValue("operator_id", operator)
                        .addValue("action", action)
                        .addValue("from_store_id", from)
                        .addValue("to_store_id", to)
                        .addValue("reason", reason.strip());
        long id = insertChange.executeAndReturnKey(values).longValue();
        return Objects.requireNonNull(
                jdbc.queryForObject(AUDIT + " WHERE id=?", StoreAdministration::change, id));
    }

    private static Change change(ResultSet r, int row) throws SQLException {
        return new Change(
                r.getString("id"),
                r.getString("clerk_id"),
                r.getString("operator_id"),
                r.getString("action"),
                r.getString("from_store_id"),
                r.getString("to_store_id"),
                r.getString("reason"),
                r.getObject("created_at", LocalDateTime.class).toInstant(ZoneOffset.UTC));
    }
}
