package io.github.ggbnffj.holdfast.store.jdbc.internal;

import javax.sql.DataSource;
import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.logging.Logger;

/**
 * 直接走 DriverManager 的数据源：每次取一条新连接，不做池化，供数据库契约测试使用。
 *
 * 测试接缝说明：
 * 不依赖任何连接池实现，测试能确定地看到每次操作独立建连、独立提交，正好用来验证适配器不加入宿主事务。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class DriverManagerDataSource implements DataSource {

    /** 数据库地址。 */
    private final String url;

    /** 用户名。 */
    private final String user;

    /** 密码。 */
    private final String password;

    /**
     * 用地址、用户名与密码构造。
     *
     * @param url      数据库地址
     * @param user     用户名
     * @param password 密码
     */
    public DriverManagerDataSource(String url, String user, String password) {
        this.url = url;
        this.user = user;
        this.password = password;
    }

    /**
     * 取一条新连接。接口说明见数据源。
     *
     * @return 连接
     * @throws SQLException 建连失败
     */
    @Override
    public Connection getConnection() throws SQLException {
        return DriverManager.getConnection(url, user, password);
    }

    /**
     * 用指定用户名与密码取一条新连接。接口说明见数据源。
     *
     * @param username 用户名
     * @param secret   密码
     * @return 连接
     * @throws SQLException 建连失败
     */
    @Override
    public Connection getConnection(String username, String secret) throws SQLException {
        return DriverManager.getConnection(url, username, secret);
    }

    /**
     * 日志输出，测试数据源不使用。
     *
     * @return 空
     */
    @Override
    public PrintWriter getLogWriter() {
        return null;
    }

    /**
     * 日志输出，测试数据源不使用。
     *
     * @param out 输出
     */
    @Override
    public void setLogWriter(PrintWriter out) {
        throw new UnsupportedOperationException("测试数据源不写日志");
    }

    /**
     * 登录超时，测试数据源不使用。
     *
     * @param seconds 秒数
     */
    @Override
    public void setLoginTimeout(int seconds) {
        throw new UnsupportedOperationException("测试数据源不设置登录超时");
    }

    /**
     * 登录超时，测试数据源不使用。
     *
     * @return 0
     */
    @Override
    public int getLoginTimeout() {
        return 0;
    }

    /**
     * 父日志记录器，测试数据源不使用。
     *
     * @return 永不返回
     * @throws SQLFeatureNotSupportedException 总是抛出
     */
    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException {
        throw new SQLFeatureNotSupportedException("测试数据源没有父日志记录器");
    }

    /**
     * 解包，测试数据源不支持。
     *
     * @param iface 接口
     * @param <T>   类型
     * @return 永不返回
     * @throws SQLException 总是抛出
     */
    @Override
    public <T> T unwrap(Class<T> iface) throws SQLException {
        throw new SQLException("测试数据源不支持解包");
    }

    /**
     * 包装判断，测试数据源不支持。
     *
     * @param iface 接口
     * @return 永不返回
     * @throws SQLException 总是抛出
     */
    @Override
    public boolean isWrapperFor(Class<?> iface) throws SQLException {
        throw new SQLException("测试数据源不支持包装判断");
    }
}
