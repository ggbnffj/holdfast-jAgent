package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.port.AbstractExecutionStoreContract;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.SessionId;
import org.junit.jupiter.api.BeforeEach;

import java.time.Duration;

/**
 * JDBC 存储的契约测试基类：子类给出连接属性与表前缀，用例全部继承自存储契约。
 *
 * 测试接缝说明：
 * 地址由系统属性提供，未配置时整类用例跳过。每个用例前清空条目、运行与会话，保留模式。
 * 拨动时间用把租约边界往前移来实现；条件更新仍然由数据库执行。
 *
 * @author liushuo
 * @date 2026/12/05
 */
abstract class AbstractJdbcExecutionStoreContractTest extends AbstractExecutionStoreContract {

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
     * 提供一个空的 JDBC 存储。接口说明见存储契约。
     *
     * @return 存储适配器
     */
    @Override
    protected ExecutionStore store() {
        return database().store();
    }

    /**
     * 把未过期的租约往前拨。接口说明见存储契约。
     *
     * @param duration 要走过的长度
     */
    @Override
    protected void elapse(Duration duration) {
        database().elapse(duration);
    }

    /**
     * 只读探针。接口说明见存储契约。
     *
     * @param sessionId 会话标识
     * @return 有未过期的租约时为 true
     */
    @Override
    protected boolean executionRightHeld(SessionId sessionId) {
        return database().leaseHeld(sessionId);
    }

    /**
     * 每个用例前清空数据，保留模式。
     */
    @BeforeEach
    void prepareDatabase() {
        database().reset();
    }
}
