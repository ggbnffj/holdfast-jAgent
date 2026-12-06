package io.github.ggbnffj.holdfast.store.jdbc.internal;

import java.sql.SQLException;
import java.util.Locale;

/**
 * SQL 方言：MySQL 与 PostgreSQL 在建表脚本与时间表达式上的差异。
 *
 * 职责说明：
 * 按数据库产品名识别方言，给出脚本目录、数据库当前时间的写法、以及租约时长的加减表达式。
 * 租约的边界全部由数据库计算，内核不把本机时间写进比较条件。
 *
 * 约束说明：
 * 只支持这两种产品；识别不了时直接拒绝，不猜。
 *
 * @author liushuo
 * @date 2026/12/05
 */
enum SqlDialect {

    /** MySQL 8 及以上。 */
    MYSQL("mysql"),

    /** PostgreSQL，实验性支持。 */
    POSTGRESQL("postgresql");

    /** MySQL 的唯一键冲突错误码。 */
    private static final int MYSQL_DUPLICATE_KEY = 1062;

    /** PostgreSQL 的唯一约束冲突 SQLState。 */
    private static final String POSTGRESQL_UNIQUE_VIOLATION = "23505";

    /** 脚本所在的类路径目录名。 */
    private final String folder;

    /**
     * 用脚本目录名构造。
     *
     * @param folder 脚本目录名
     */
    SqlDialect(String folder) {
        this.folder = folder;
    }

    /**
     * 按数据库产品名识别方言。
     *
     * @param productName 数据库产品名
     * @return 方言
     * @throws IllegalStateException 产品名无法识别
     */
    static SqlDialect detect(String productName) {
        String lower = productName.toLowerCase(Locale.ROOT);
        if (lower.contains("mysql") || lower.contains("mariadb")) {
            return MYSQL;
        }
        if (lower.contains("postgresql")) {
            return POSTGRESQL;
        }
        throw new IllegalStateException("不支持的数据库产品：" + productName + "；只支持 MySQL 8 与 PostgreSQL");
    }

    /**
     * 脚本所在的类路径目录名。
     *
     * @return 目录名
     */
    String folder() {
        return folder;
    }

    /**
     * 数据库当前时间的写法。列的类型是不带时区的日期时间，所以取本地墙钟。
     *
     * @return 当前时间表达式
     */
    String now() {
        return this == MYSQL ? "CURRENT_TIMESTAMP(6)" : "LOCALTIMESTAMP";
    }

    /**
     * 从现在起加上一段时长的表达式，时长以微秒为单位传参。
     *
     * @return 租约到期时间的表达式，含一个占位符
     */
    String addMicros() {
        return this == MYSQL
                ? "DATE_ADD(CURRENT_TIMESTAMP(6), INTERVAL ? MICROSECOND)"
                : "LOCALTIMESTAMP + (? * INTERVAL '1 microsecond')";
    }

    /**
     * 把一个时间列减去一段时长的表达式，时长以微秒为单位传参。
     *
     * @param column 时间列
     * @return 表达式，含一个占位符
     */
    String subtractMicros(String column) {
        return this == MYSQL
                ? "DATE_SUB(" + column + ", INTERVAL ? MICROSECOND)"
                : column + " - (? * INTERVAL '1 microsecond')";
    }

    /**
     * 判断一次 SQL 错误是不是主键或唯一键冲突。两种方言报告的方式不同：MySQL 用错误码 1062，
     * PostgreSQL 用 SQLState 23505。
     *
     * @param exception SQL 错误
     * @return 冲突时为 true
     */
    boolean duplicateKey(SQLException exception) {
        if (this == MYSQL) {
            return exception.getErrorCode() == MYSQL_DUPLICATE_KEY;
        }
        return POSTGRESQL_UNIQUE_VIOLATION.equals(exception.getSQLState());
    }
}
