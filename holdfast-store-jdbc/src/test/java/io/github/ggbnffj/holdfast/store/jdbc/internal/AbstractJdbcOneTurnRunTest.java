package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.internal.port.Clock;
import io.github.ggbnffj.holdfast.internal.runtime.AbstractOneTurnRunContract;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import org.junit.jupiter.api.BeforeEach;

/**
 * 一问一答端到端契约的 JDBC 版本：用例与内存存储完全同一套，只换掉存储适配器。
 *
 * 测试接缝说明：
 * 子类给出连接属性与表前缀；地址未配置时整类用例跳过。每个用例前清空数据，模式由自动升级创建。
 *
 * @author liushuo
 * @date 2026/12/05
 */
abstract class AbstractJdbcOneTurnRunTest extends AbstractOneTurnRunContract {

    /** 数据库测试环境，第一次使用时打开。 */
    private JdbcTestDatabase database;

    /**
     * 数据库地址所在的系统属性前缀。
     *
     * @return 属性前缀
     */
    protected abstract String propertyPrefix();

    /**
     * 这个数据库上使用的表前缀。
     *
     * @return 表前缀
     */
    protected abstract String tablePrefix();

    /**
     * 默认用户名。
     *
     * @return 用户名
     */
    protected abstract String defaultUser();

    /**
     * 懒打开数据库测试环境，未配置地址时跳过用例。
     *
     * @return 测试环境
     */
    protected final JdbcTestDatabase database() {
        if (database == null) {
            database = JdbcTestDatabase.open(propertyPrefix(), tablePrefix(), defaultUser());
        }
        return database;
    }

    /**
     * 用 JDBC 存储替换内存适配器。接口说明见一问一答契约。
     *
     * @param clock 内核的时钟
     * @return JDBC 执行存储
     */
    @Override
    protected ExecutionStore newStore(Clock clock) {
        return database().store();
    }

    /**
     * 每个用例前清空数据，保留模式。
     */
    @BeforeEach
    void prepareDatabase() {
        database().reset();
    }
}
