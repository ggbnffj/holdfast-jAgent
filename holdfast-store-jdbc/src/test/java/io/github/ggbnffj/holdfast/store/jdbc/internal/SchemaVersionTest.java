package io.github.ggbnffj.holdfast.store.jdbc.internal;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 模式版本与启动校验的规则测试：缺失、过旧、过新与自动升级。
 *
 * 测试接缝说明：
 * 用 MySQL 验证校验逻辑与脚本执行；每个用例用独立前缀，结束后删掉。
 * 地址未配置时整类用例跳过。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class SchemaVersionTest {

    private static final String PROPERTY_PREFIX = "holdfast.test.mysql";
    private static final String DEFAULT_USER = "root";
    private static final String MISSING_PREFIX = "hfs1";
    private static final String UPGRADE_PREFIX = "hfs2";
    private static final String NEWER_PREFIX = "hfs3";
    private static final String OLDER_PREFIX = "hfs4";

    private JdbcTestDatabase database;

    @BeforeEach
    void openDatabase() {
        database = JdbcTestDatabase.open(PROPERTY_PREFIX, MISSING_PREFIX, DEFAULT_USER);
    }

    @AfterEach
    void dropTables() {
        if (database != null) {
            database.drop(MISSING_PREFIX);
            database.drop(UPGRADE_PREFIX);
            database.drop(NEWER_PREFIX);
            database.drop(OLDER_PREFIX);
        }
    }

    @Test
    void shouldRefuseStartupWhenTheSchemaIsMissing() {
        database.drop(MISSING_PREFIX);

        assertThatThrownBy(() -> database.store(MISSING_PREFIX, false))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("V1__init.sql");
    }

    @Test
    void shouldCreateTheSchemaWhenAutoUpgradeIsOn() {
        database.drop(UPGRADE_PREFIX);

        database.store(UPGRADE_PREFIX, true);

        assertThat(database.schemaVersion(UPGRADE_PREFIX)).isEqualTo(2);
    }

    @Test
    void shouldRefuseStartupWhenTheDatabaseIsNewerThanTheKernel() {
        database.drop(NEWER_PREFIX);
        database.store(NEWER_PREFIX, true);
        database.execute("DELETE FROM " + NEWER_PREFIX + "_schema_version");
        database.execute("INSERT INTO " + NEWER_PREFIX + "_schema_version (version, applied_at)"
                + " VALUES (3, CURRENT_TIMESTAMP(6))");

        assertThatThrownBy(() -> database.store(NEWER_PREFIX, false))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("比内核支持的 2 新");
    }

    @Test
    void shouldPointToTheNextScriptWhenTheDatabaseIsOlder() {
        database.drop(OLDER_PREFIX);
        database.store(OLDER_PREFIX, true);
        database.execute("DELETE FROM " + OLDER_PREFIX + "_schema_version");

        assertThatThrownBy(() -> database.store(OLDER_PREFIX, false))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("V1__init.sql");

        database.store(OLDER_PREFIX, true);

        assertThat(database.schemaVersion(OLDER_PREFIX)).isEqualTo(2);
    }
}
