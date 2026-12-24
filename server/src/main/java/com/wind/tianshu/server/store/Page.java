package com.wind.tianshu.server.store;

import org.jspecify.annotations.NullMarked;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.RowMapper;

import java.util.ArrayList;
import java.util.List;

/**
 * 管理查询的有界结果，空页仍返回总数。查询期间并发写入可能改变下一页内容。
 *
 * @param <T> 单行投影
 * @param items 当前页结果列表
 * @param total 满足条件的总记录数
 * @param page 从 1 开始的页号
 * @param size 每页最多 200 条
 */
@NullMarked
public record Page<T>(List<T> items, long total, int page, int size) {

    public Page {
        items = List.copyOf(items);
    }

    static <T> Page<T> select(JdbcOperations jdbc, String columns, String from, String order, RowMapper<T> mapper,
                              int page, int size, Object... args) {
        if (page < 1 || size < 1 || size > 200) {
            throw new IllegalArgumentException("页号必须为正，每页数量应在 1 到 200 之间");
        }
        long count = jdbc.queryForObject("SELECT COUNT(*) " + from, Long.class, args);
        List<Object> params = new ArrayList<>(List.of(args));
        params.add(size);
        params.add((page - 1L) * size);
        String sql = "SELECT " + columns + " " + from + " ORDER BY " + order + " LIMIT ? OFFSET ?";
        return new Page<>(jdbc.query(sql, mapper, params.toArray()), count, page, size);
    }
}
