package io.github.ggbnffj.holdfast.store.jdbc.internal;

/**
 * MySQL 上 V10 配额绑定升级脚本的证据。
 *
 * 测试接缝说明：
 * 连接地址由 -Dholdfast.test.mysql.url 提供，未配置时跳过。
 *
 * @author liushuo
 * @date 2026/12/27
 */
class MySqlQuotaBindingSchemaTest extends AbstractQuotaBindingSchemaTest {

    /**
     * MySQL 的连接属性前缀。
     *
     * @return 属性前缀
     */
    @Override
    protected String propertyPrefix() {
        return "holdfast.test.mysql";
    }

    /**
     * MySQL 的默认用户。
     *
     * @return 默认用户
     */
    @Override
    protected String defaultUser() {
        return "root";
    }

    /**
     * MySQL 的脚本目录。
     *
     * @return 目录名
     */
    @Override
    protected String dialectFolder() {
        return "mysql";
    }
}
