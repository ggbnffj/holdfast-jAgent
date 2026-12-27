package io.github.ggbnffj.holdfast.store.jdbc.soak;

import io.github.ggbnffj.holdfast.store.jdbc.internal.DriverManagerDataSource;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Locale;

/**
 * 双实例长稳的配置：从系统属性读取时长、种子、速率、故障开关与数据库连接，并提供直连数据源。
 *
 * 职责说明：
 * 时长缺省为六十分钟，种子与速率可显式指定以便复跑；报告与脱敏现场写到日志目录，不进入仓库。
 * 数据库只连接系统属性给出的隔离库，表前缀由本配置独占。
 *
 * 约束说明：
 * 不读取或输出数据库密码；不在任何输出里拼出连接地址。
 *
 * @param mysqlUrl          隔离 MySQL 地址
 * @param mysqlUser         数据库用户
 * @param mysqlPassword     数据库密码
 * @param prefix            隔离表前缀
 * @param duration          持续时长
 * @param seed              随机种子
 * @param ratePerSecond     每秒提交数
 * @param reportPath        报告输出文件
 * @param logDir            日志与脱敏现场目录
 * @param leaseMillis       执行权租约毫秒数
 * @param heartbeatMillis   续租间隔毫秒数
 * @param scanMillis        巡检周期毫秒数
 * @param approvalTimeoutMillis 审批超时毫秒数
 * @param temporaryTtlMillis 配额临时预占有效期毫秒数
 * @param expiryScanMillis  配额过期扫描间隔毫秒数
 * @param maxConcurrentRuns 单实例并发运行数
 * @param slowMillis        慢模型延迟毫秒数
 * @param drainTimeout      停流后排空等待上限
 * @param faultsEnabled     是否注入进程退出与存储故障
 * @param keepTables        结束后是否保留隔离表
 * @author liushuo
 * @date 2026/12/27
 */
record SoakConfig(String mysqlUrl, String mysqlUser, String mysqlPassword, String prefix, Duration duration,
        long seed, double ratePerSecond, Path reportPath, Path logDir, long leaseMillis, long heartbeatMillis,
        long scanMillis, long approvalTimeoutMillis, long temporaryTtlMillis, long expiryScanMillis,
        int maxConcurrentRuns, long slowMillis, Duration drainTimeout, boolean faultsEnabled, boolean keepTables) {

    /** 默认持续时长分钟数。 */
    private static final long DEFAULT_DURATION_MINUTES = 60L;

    /** 默认表前缀。 */
    private static final String DEFAULT_PREFIX = "hfs11";

    /** 默认种子。 */
    private static final long DEFAULT_SEED = 20261227L;

    /** 默认提交速率。 */
    private static final double DEFAULT_RATE = 1.0D;

    /**
     * 从系统属性构造配置。
     *
     * @return 配置
     */
    static SoakConfig fromSystemProperties() {
        String url = System.getProperty("holdfast.test.mysql.url", "");
        String user = System.getProperty("holdfast.test.mysql.user", "root");
        String password = System.getProperty("holdfast.test.mysql.password", "");
        String prefix = System.getProperty("holdfast.soak.prefix", DEFAULT_PREFIX);
        Duration duration = parseDuration(System.getProperty("holdfast.soak.duration", "60m"));
        long seed = Long.parseLong(System.getProperty("holdfast.soak.seed", String.valueOf(DEFAULT_SEED)));
        double rate = Double.parseDouble(System.getProperty("holdfast.soak.rate", String.valueOf(DEFAULT_RATE)));
        Path logDir = Path.of(System.getProperty("holdfast.soak.log-dir", "target/holdfast-soak"))
                .toAbsolutePath().normalize();
        String report = System.getProperty("holdfast.soak.report", "");
        Path reportPath = report.isBlank() ? logDir.resolve("soak-report.json") : Path.of(report).toAbsolutePath();
        return new SoakConfig(url, user, password, prefix, duration, seed, rate, reportPath, logDir,
                longProperty("holdfast.soak.lease-ms", 6000L),
                longProperty("holdfast.soak.heartbeat-ms", 1500L),
                longProperty("holdfast.soak.scan-ms", 1000L),
                longProperty("holdfast.soak.approval-timeout-ms", 120_000L),
                longProperty("holdfast.soak.temporary-ttl-ms", 15_000L),
                longProperty("holdfast.soak.expiry-scan-ms", 2000L),
                (int) longProperty("holdfast.soak.max-concurrent-runs", 8L),
                longProperty("holdfast.soak.slow-ms", 1500L),
                parseDuration(System.getProperty("holdfast.soak.drain-timeout", "5m")),
                Boolean.parseBoolean(System.getProperty("holdfast.soak.faults", "true")),
                Boolean.parseBoolean(System.getProperty("holdfast.soak.keep", "false")));
    }

    /**
     * 直连数据源，供驱动做对账查询与清理，不经过故障代理。
     *
     * @return 数据源
     */
    DataSource directDataSource() {
        return new DriverManagerDataSource(mysqlUrl, mysqlUser, mysqlPassword);
    }

    /**
     * 取长整数属性。
     *
     * @param key      属性名
     * @param fallback 默认值
     * @return 属性值
     */
    private static long longProperty(String key, long fallback) {
        String value = System.getProperty(key);
        return value == null || value.isBlank() ? fallback : Long.parseLong(value);
    }

    /**
     * 解析时长文本，支持 m、s、h 后缀与 ISO-8601。
     *
     * @param text 时长文本
     * @return 时长
     */
    static Duration parseDuration(String text) {
        String value = text.strip().toLowerCase(Locale.ROOT);
        if (value.endsWith("m")) {
            return Duration.ofMinutes(Long.parseLong(value.substring(0, value.length() - 1)));
        }
        if (value.endsWith("h")) {
            return Duration.ofHours(Long.parseLong(value.substring(0, value.length() - 1)));
        }
        if (value.endsWith("s")) {
            return Duration.ofSeconds(Long.parseLong(value.substring(0, value.length() - 1)));
        }
        return Duration.parse(value);
    }
}
