package io.github.ggbnffj.holdfast.store.jdbc.internal;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 记录型数据源：记录依次准备了哪些 SQL、事务的开启与提交，用来守住过闸与写入在同一事务里。
 *
 * 测试接缝说明：
 * 用动态代理包住真实数据源，只记录，不改变行为。连接、语句与数据源的其余方法都原样转给真实对象。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class RecordingDataSource {

    /** 真实数据源。 */
    private final DataSource delegate;

    /** 依次准备的 SQL。 */
    private final List<String> statements = new CopyOnWriteArrayList<>();

    /** 自动提交开关的取值序列。 */
    private final List<Boolean> autoCommits = new CopyOnWriteArrayList<>();

    /** 提交次数。 */
    private final AtomicInteger commits = new AtomicInteger();

    /** 回滚次数。 */
    private final AtomicInteger rollbacks = new AtomicInteger();

    /**
     * 用一个真实数据源构造。
     *
     * @param delegate 真实数据源
     */
    RecordingDataSource(DataSource delegate) {
        this.delegate = delegate;
    }

    /**
     * 包装后的数据源。
     *
     * @return 记录型数据源
     */
    DataSource dataSource() {
        return (DataSource) Proxy.newProxyInstance(RecordingDataSource.class.getClassLoader(),
                new Class<?>[] {DataSource.class}, (proxy, method, arguments) -> {
                    if ("getConnection".equals(method.getName())) {
                        Connection connection = (Connection) invoke(method, delegate, arguments);
                        return connection(connection);
                    }
                    return invoke(method, delegate, arguments);
                });
    }

    /**
     * 依次准备的 SQL。
     *
     * @return SQL 列表
     */
    List<String> statements() {
        return List.copyOf(statements);
    }

    /**
     * 自动提交开关的取值序列。
     *
     * @return 开关序列
     */
    List<Boolean> autoCommits() {
        return List.copyOf(autoCommits);
    }

    /**
     * 提交次数。
     *
     * @return 次数
     */
    int commits() {
        return commits.get();
    }

    /**
     * 回滚次数。
     *
     * @return 次数
     */
    int rollbacks() {
        return rollbacks.get();
    }

    /**
     * 清空记录。
     */
    void clear() {
        statements.clear();
        autoCommits.clear();
        commits.set(0);
        rollbacks.set(0);
    }

    /**
     * 包装一条连接，记录语句与事务事件。
     *
     * @param delegate 真实连接
     * @return 记录型连接
     */
    private Connection connection(Connection delegate) {
        return (Connection) Proxy.newProxyInstance(RecordingDataSource.class.getClassLoader(),
                new Class<?>[] {Connection.class}, (proxy, method, arguments) -> {
                    if ("prepareStatement".equals(method.getName())) {
                        if (arguments != null && arguments[0] instanceof String sql) {
                            statements.add(sql);
                        }
                        PreparedStatement statement = (PreparedStatement) invoke(method, delegate, arguments);
                        return statement(statement);
                    }
                    if ("setAutoCommit".equals(method.getName()) && arguments != null) {
                        autoCommits.add((Boolean) arguments[0]);
                    }
                    if ("commit".equals(method.getName())) {
                        commits.incrementAndGet();
                    }
                    if ("rollback".equals(method.getName())) {
                        rollbacks.incrementAndGet();
                    }
                    return invoke(method, delegate, arguments);
                });
    }

    /**
     * 包装一条预编译语句，行为原样转给真实语句。
     *
     * @param delegate 真实语句
     * @return 记录型语句
     */
    private PreparedStatement statement(PreparedStatement delegate) {
        return (PreparedStatement) Proxy.newProxyInstance(RecordingDataSource.class.getClassLoader(),
                new Class<?>[] {PreparedStatement.class},
                (proxy, method, arguments) -> invoke(method, delegate, arguments));
    }

    /**
     * 调用真实对象的方法，并还原被包装的异常。
     *
     * @param method    方法
     * @param target    真实对象
     * @param arguments 参数
     * @return 方法返回值
     * @throws Throwable 原样抛出的异常
     */
    private static Object invoke(Method method, Object target, Object[] arguments) throws Throwable {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException exception) {
            throw exception.getCause();
        }
    }
}
