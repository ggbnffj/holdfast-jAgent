package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.store.jdbc.JdbcStoreConfig;

import javax.sql.DataSource;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

/**
 * 模式管理：建表脚本、逐版本升级与启动校验。
 *
 * 职责说明：
 * 库里的模式版本比内核旧时拒绝启动并指出该执行哪个脚本；比内核新时同样拒绝，提示升级内核或回退数据库。
 * 自动升级打开时按版本顺序执行缺失的脚本。脚本是类路径资源，按方言分目录，表前缀在建脚本时替换。
 *
 * 约束说明：
 * 校验时只读模式版本表；自动升级时按顺序执行缺失版本的脚本，脚本自己写入版本记录，
 * 并使用方言各自的幂等写法，所以重复执行同一版本不会报错。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class JdbcSchema {

    /** 内核支持的模式版本。 */
    static final int CURRENT_VERSION = 12;

    /** 脚本所在的类路径根目录。 */
    private static final String RESOURCE_ROOT = "holdfast/store/";

    /** 脚本里的表前缀占位符。 */
    private static final String PREFIX_PLACEHOLDER = "${prefix}";

    /** 语句分隔符。 */
    private static final String STATEMENT_SEPARATOR = ";";

    /** 注释放行的前缀。 */
    private static final String COMMENT_PREFIX = "--";

    /** 逐版本的模式脚本。 */
    private static final List<Migration> MIGRATIONS = List.of(new Migration(1, "V1__init.sql"),
            new Migration(2, "V2__progress.sql"), new Migration(3, "V3__phase2_schema.sql"),
            new Migration(4, "V4__run_signal.sql"), new Migration(5, "V5__approval_policy.sql"),
            new Migration(6, "V6__reconciliation.sql"), new Migration(7, "V7__run_attempt_output.sql"),
            new Migration(8, "V8__quota_lease_and_telemetry.sql"), new Migration(9, "V9__replay_report.sql"),
            new Migration(10, "V10__quota_binding.sql"),
            new Migration(11, "V11__quota_binding_recovery.sql"),
            new Migration(12, "V12__quota_settlement_recovery.sql"));

    /** 数据源。 */
    private final DataSource dataSource;

    /** 存储配置。 */
    private final JdbcStoreConfig config;

    /** SQL 方言。 */
    private final SqlDialect dialect;

    /**
     * 用数据源、配置与方言构造。
     *
     * @param dataSource 数据源
     * @param config     存储配置
     * @param dialect    SQL 方言
     */
    JdbcSchema(DataSource dataSource, JdbcStoreConfig config, SqlDialect dialect) {
        this.dataSource = dataSource;
        this.config = config;
        this.dialect = dialect;
    }

    /**
     * 校验库里的模式版本；自动升级打开时先补齐缺失的版本。
     *
     * @throws IllegalStateException 版本缺失、过旧或过新，或脚本执行失败
     */
    void verify() {
        Integer version = currentVersion();
        if (version == null) {
            if (config.autoUpgrade()) {
                applyMissing(0);
                return;
            }
            throw new IllegalStateException("库里的模式还没初始化，内核需要模式版本 " + CURRENT_VERSION
                    + "；请从脚本 " + script(1) + " 开始按顺序执行到 " + script(CURRENT_VERSION)
                    + "，或打开 holdfast.store.auto-upgrade 由内核补齐");
        }
        if (version > CURRENT_VERSION) {
            throw new IllegalStateException("库里的模式版本是 " + version + "，比内核支持的 " + CURRENT_VERSION
                    + " 新；请升级内核到支持该模式版本的版本，或把数据库回退到受支持的版本 " + CURRENT_VERSION
                    + "；版本一致前不要让新旧实例同时写入");
        }
        if (version < CURRENT_VERSION) {
            if (config.autoUpgrade()) {
                applyMissing(version);
                return;
            }
            throw new IllegalStateException("库里的模式版本是 " + version + "，内核需要 " + CURRENT_VERSION
                    + "；请从脚本 " + script(version + 1) + " 开始按顺序执行到 " + script(CURRENT_VERSION)
                    + "，或打开 holdfast.store.auto-upgrade 由内核补齐");
        }
    }

    /**
     * 读库里的模式版本。
     *
     * @return 最高版本；版本表不存在时为 null，版本表为空时为 0
     */
    private Integer currentVersion() {
        try (Connection connection = dataSource.getConnection()) {
            String table = versionTable();
            if (!tableExists(connection, table)) {
                return null;
            }
            try (PreparedStatement statement = connection.prepareStatement("SELECT MAX(version) FROM " + table);
                    ResultSet result = statement.executeQuery()) {
                if (result.next()) {
                    int version = result.getInt(1);
                    return result.wasNull() ? 0 : version;
                }
                return 0;
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("读取模式版本失败", exception);
        }
    }

    /**
     * 按版本顺序执行缺失的脚本。
     *
     * @param version 当前版本
     */
    private void applyMissing(int version) {
        for (Migration migration : MIGRATIONS) {
            if (migration.version() > version) {
                apply(migration);
            }
        }
    }

    /**
     * 执行一个版本的脚本。
     *
     * @param migration 版本与脚本文件名
     */
    private void apply(Migration migration) {
        String content = read(migration.file()).replace(PREFIX_PLACEHOLDER, config.tablePrefix());
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            for (String sql : statements(content)) {
                statement.execute(sql);
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("执行模式脚本 " + script(migration.version()) + " 失败", exception);
        }
    }

    /**
     * 从类路径读取脚本。
     *
     * @param file 脚本文件名
     * @return 脚本内容
     */
    private String read(String file) {
        String resource = RESOURCE_ROOT + dialect.folder() + "/" + file;
        ClassLoader loader = JdbcSchema.class.getClassLoader();
        try (InputStream stream = loader.getResourceAsStream(resource)) {
            if (stream == null) {
                throw new IllegalStateException("类路径上找不到模式脚本 " + resource);
            }
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException exception) {
            throw new IllegalStateException("读取模式脚本失败 " + resource, exception);
        }
    }

    /**
     * 把脚本切成一条条可执行的语句，去掉整行注释与空行。
     *
     * @param content 脚本内容
     * @return 语句列表
     */
    private List<String> statements(String content) {
        StringBuilder code = new StringBuilder(content.length());
        for (String line : content.split("\n", -1)) {
            if (!line.stripLeading().startsWith(COMMENT_PREFIX)) {
                code.append(line).append('\n');
            }
        }
        List<String> statements = new ArrayList<>(16);
        for (String part : code.toString().split(STATEMENT_SEPARATOR)) {
            if (!part.isBlank()) {
                statements.add(part.strip());
            }
        }
        return statements;
    }

    /**
     * 判断表是否存在，大小写不敏感。
     *
     * @param connection 连接
     * @param table      表名
     * @return 存在时为 true
     * @throws SQLException 读取元数据失败
     */
    private boolean tableExists(Connection connection, String table) throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        try (ResultSet tables = metadata.getTables(connection.getCatalog(), connection.getSchema(), null,
                new String[] {"TABLE"})) {
            while (tables.next()) {
                if (table.equalsIgnoreCase(tables.getString("TABLE_NAME"))) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * 版本表的名字。
     *
     * @return 版本表名字
     */
    private String versionTable() {
        return config.tablePrefix() + "_schema_version";
    }

    /**
     * 某个版本的脚本在类路径上的位置。
     *
     * @param version 模式版本
     * @return 类路径位置
     */
    private String script(int version) {
        for (Migration migration : MIGRATIONS) {
            if (migration.version() == version) {
                return RESOURCE_ROOT + dialect.folder() + "/" + migration.file();
            }
        }
        return RESOURCE_ROOT + dialect.folder() + "/V" + version + "__upgrade.sql";
    }

    /**
     * 一个版本的迁移脚本。
     *
     * @param version 模式版本
     * @param file    脚本文件名
     */
    private record Migration(int version, String file) {
    }
}
