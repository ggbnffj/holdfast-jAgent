package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.StorageException;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcStoreConfig;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import javax.sql.DataSource;
import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLTransientConnectionException;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * JDBC 适配器的瞬时错误测试：连接池耗尽或取连接超时时按背压做有限重试，仍失败才升级为存储失败。
 *
 * 测试接缝说明：
 * 用真实的 MySQL 建表，在数据源外面包一层可注入故障的装饰器。只使用 MySQL 地址；未配置时整类跳过。
 * 构造存储时先不注入故障，构造完成后再开始计数，这样方言识别与模式校验的连接不干扰断言。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Timeout(60)
class JdbcTransientErrorTest {

    private static final String PROPERTY_PREFIX = "holdfast.test.mysql";
    private static final String TABLE_PREFIX = "hfr";
    private static final String DEFAULT_USER = "root";
    private static final String AGENT = "assistant";
    private static final String CALLER = "alice";
    private static final int RETRY_ATTEMPTS = 3;

    private JdbcTestDatabase database;
    private FaultyDataSource faulty;
    private JdbcExecutionStore store;

    @BeforeEach
    void open() {
        database = JdbcTestDatabase.open(PROPERTY_PREFIX, TABLE_PREFIX, DEFAULT_USER);
        database.drop(TABLE_PREFIX);
        database.store(TABLE_PREFIX, true);
        faulty = new FaultyDataSource(database.dataSource());
        store = new JdbcExecutionStore(faulty, new SimpleJsonCodec(), new JdbcStoreConfig(TABLE_PREFIX, true));
        faulty.reset();
    }

    @AfterEach
    void cleanUp() {
        if (database != null) {
            database.drop(TABLE_PREFIX);
        }
    }

    @Test
    void shouldRetryConnectionAcquisitionAndSucceed() {
        faulty.failNext(2, new SQLTransientConnectionException("连接池耗尽", "08001"));

        SessionRecord session = store.createSession(AGENT, CALLER, Instant.EPOCH);

        assertThat(session.agentKey()).isEqualTo(AGENT);
        assertThat(faulty.attempts()).as("两次重试加一次成功").isEqualTo(RETRY_ATTEMPTS);
        assertThat(faulty.remainingFailures()).isZero();
    }

    @Test
    void shouldGiveUpAfterBoundedRetriesWhenThePoolStaysExhausted() {
        faulty.failNext(Integer.MAX_VALUE, new SQLTransientConnectionException("连接池耗尽", "08001"));

        assertThatThrownBy(() -> store.createSession(AGENT, CALLER, Instant.EPOCH))
                .isInstanceOf(StorageException.class);
        assertThat(faulty.attempts()).as("重试次数有上限").isEqualTo(RETRY_ATTEMPTS);
    }

    @Test
    void shouldNotRetryANonTransientError() {
        faulty.failNext(1, new SQLException("语法错误", "42000"));

        assertThatThrownBy(() -> store.createSession(AGENT, CALLER, Instant.EPOCH))
                .isInstanceOf(StorageException.class);
        assertThat(faulty.attempts()).isEqualTo(1);
    }

    @Test
    void shouldServeOtherOperationsAfterThePoolRecovers() {
        faulty.failNext(Integer.MAX_VALUE, new SQLTransientConnectionException("连接池耗尽", "08001"));
        assertThatThrownBy(() -> store.createSession(AGENT, CALLER, Instant.EPOCH))
                .isInstanceOf(StorageException.class);

        faulty.heal();

        assertThat(store.createSession(AGENT, CALLER, Instant.EPOCH)).isNotNull();
    }

    /**
     * 可注入故障的数据源：按剩余次数在取连接时抛出预先准备好的异常，其余调用原样委托。
     */
    private static final class FaultyDataSource implements DataSource {

        /** 被包住的数据源。 */
        private final DataSource delegate;

        /** 取连接的尝试次数。 */
        private final AtomicInteger attempts = new AtomicInteger();

        /** 还要注入几次故障。 */
        private final AtomicInteger remaining = new AtomicInteger();

        /** 注入的异常。 */
        private volatile SQLException failure = new SQLException("没有设置故障");

        /**
         * 包住一个数据源。
         *
         * @param delegate 被包住的数据源
         */
        FaultyDataSource(DataSource delegate) {
            this.delegate = delegate;
        }

        /**
         * 设置接下来注入几次故障。
         *
         * @param count     次数
         * @param exception 抛出的异常
         */
        void failNext(int count, SQLException exception) {
            failure = exception;
            remaining.set(count);
        }

        /**
         * 清除故障。
         */
        void heal() {
            remaining.set(0);
        }

        /**
         * 清零计数与剩余故障。
         */
        void reset() {
            attempts.set(0);
            remaining.set(0);
        }

        /**
         * 取连接的尝试次数。
         *
         * @return 次数
         */
        int attempts() {
            return attempts.get();
        }

        /**
         * 还剩几次故障没注入。
         *
         * @return 剩余次数
         */
        int remainingFailures() {
            return remaining.get();
        }

        /**
         * 取连接，按剩余次数注入故障。接口说明见数据源。
         */
        @Override
        public Connection getConnection() throws SQLException {
            attempts.incrementAndGet();
            if (remaining.getAndUpdate(value -> value > 0 ? value - 1 : 0) > 0) {
                throw failure;
            }
            return delegate.getConnection();
        }

        /**
         * 带用户名取连接。接口说明见数据源。
         */
        @Override
        public Connection getConnection(String username, String password) throws SQLException {
            return getConnection();
        }

        /**
         * 日志写出器。接口说明见数据源。
         */
        @Override
        public PrintWriter getLogWriter() throws SQLException {
            return delegate.getLogWriter();
        }

        /**
         * 设置日志写出器。接口说明见数据源。
         */
        @Override
        public void setLogWriter(PrintWriter out) throws SQLException {
            delegate.setLogWriter(out);
        }

        /**
         * 设置登录超时。接口说明见数据源。
         */
        @Override
        public void setLoginTimeout(int seconds) throws SQLException {
            delegate.setLoginTimeout(seconds);
        }

        /**
         * 登录超时。接口说明见数据源。
         */
        @Override
        public int getLoginTimeout() throws SQLException {
            return delegate.getLoginTimeout();
        }

        /**
         * 父日志记录器。接口说明见数据源。
         */
        @Override
        public Logger getParentLogger() throws SQLFeatureNotSupportedException {
            return delegate.getParentLogger();
        }

        /**
         * 解包。接口说明见数据源。
         */
        @Override
        public <T> T unwrap(Class<T> iface) throws SQLException {
            return delegate.unwrap(iface);
        }

        /**
         * 是否是某个包装类型。接口说明见数据源。
         */
        @Override
        public boolean isWrapperFor(Class<?> iface) throws SQLException {
            return delegate.isWrapperFor(iface);
        }
    }
}
