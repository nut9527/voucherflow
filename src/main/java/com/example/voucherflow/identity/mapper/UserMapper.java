package com.example.voucherflow.identity.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.example.voucherflow.identity.model.UserRow;
import java.util.Optional;
import org.apache.ibatis.annotations.Mapper;

/** 按规范化账号查询用户，新增用户时回填数据库生成的主键。 */
@Mapper
public interface UserMapper extends BaseMapper<UserRow> {
    default Optional<UserRow> findByUsername(String username) {
        var query = Wrappers.<UserRow>lambdaQuery().eq(UserRow::getUsername, username);
        return Optional.ofNullable(selectOne(query));
    }
}
