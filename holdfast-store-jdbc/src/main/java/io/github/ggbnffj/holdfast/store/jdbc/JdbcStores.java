package io.github.ggbnffj.holdfast.store.jdbc;

import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.store.jdbc.internal.JdbcExecutionStore;

import javax.sql.DataSource;
import java.util.Objects;

/**
 * JDBC 执行存储的装配入口：宿主提供数据源与 JSON 编解码器，换来一个执行存储。
 *
 * 职责说明：
 * 构造时识别数据库方言并校验模式版本；表前缀与自动升级开关来自配置。返回的执行存储自己管理连接与事务，
 * 不加入宿主事务管理器在调用线程上开启的事务。
 *
 * 约束说明：
 * 没有默认的数据源；宿主必须显式提供。JSON 端口在 spring-boot-starter 里由 Jackson 2 适配实现。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class JdbcStores {

    /**
     * 工具类，不允许实例化。
     */
    private JdbcStores() {
    }

    /**
     * 创建一个 JDBC 执行存储。
     *
     * @param dataSource 宿主提供的数据源
     * @param codec      JSON 编解码器
     * @param config     表前缀与自动升级开关
     * @return 执行存储
     * @throws IllegalStateException 连不上数据库，或模式版本不可用
     */
    public static ExecutionStore create(DataSource dataSource, JsonCodec codec, JdbcStoreConfig config) {
        Objects.requireNonNull(dataSource, "数据源不能为空");
        Objects.requireNonNull(codec, "JSON 编解码器不能为空");
        Objects.requireNonNull(config, "存储配置不能为空");
        return new JdbcExecutionStore(dataSource, codec, config);
    }
}
