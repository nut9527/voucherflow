package com.example.voucherflow.identity;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.identity.mapper.UserMapper;
import com.example.voucherflow.identity.model.Role;
import com.example.voucherflow.identity.model.UserRow;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Map;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.SimpleJdbcInsert;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** 管理员创建店员账号时绑定门店，以此限定店员的核销权限。 */
@Service
public class StoreAdministration {
    private final JdbcTemplate jdbc;
    private final SimpleJdbcInsert insertStore;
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
        if (!Boolean.TRUE.equals(
                jdbc.queryForObject(
                        "SELECT EXISTS(SELECT 1 FROM stores WHERE id=?)",
                        Boolean.class,
                        storeId))) {
            throw new BusinessException(ErrorCode.NOT_FOUND);
        }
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
}
