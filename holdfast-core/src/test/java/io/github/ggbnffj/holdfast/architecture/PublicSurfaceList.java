package io.github.ggbnffj.holdfast.architecture;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * 公开面清单：对外承诺稳定的全部内容，以及它的读取方式。
 *
 * 职责说明：
 * 清单是一份类路径资源，每行一条，格式为「类别 值」，井号开头是注释。类别有四种：公开类型、配置属性、
 * REST 端点与条目类型。各制品的公开面测试用它判断公开包里的类型是否已经登记。
 *
 * 约束说明：
 * 清单之外的类型一律放进 internal 包。清单文件在内核的测试资源里，随内核的测试包提供给各适配器制品的测试。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class PublicSurfaceList {

    /** 清单文件在类路径上的位置。 */
    public static final String LOCATION = "holdfast/public-surface.txt";

    /**
     * 设计承诺稳定的配置属性键。清单与各制品的绑定测试共用这一份，避免两处各写一遍后漂移。
     */
    public static final Set<String> DESIGN_PROPERTY_KEYS = Set.of(
            "holdfast.models",
            "holdfast.models.*.reasoning-effort",
            "holdfast.models.*.temperature",
            "holdfast.models.*.max-output-tokens",
            "holdfast.models.*.api-keys",
            "holdfast.models.*.credential-failover",
            "holdfast.agents",
            "holdfast.executor.mode",
            "holdfast.executor.max-concurrent-runs",
            "holdfast.session.queue-limit",
            "holdfast.session.when-busy",
            "holdfast.lease.ttl",
            "holdfast.lease.heartbeat",
            "holdfast.recovery.enabled",
            "holdfast.recovery.scan-interval",
            "holdfast.recovery.restart-limit",
            "holdfast.cancel.grace",
            "holdfast.progress.persist-interval",
            "holdfast.model.first-token-timeout",
            "holdfast.model.idle-timeout",
            "holdfast.model.total-timeout",
            "holdfast.tools.timeout",
            "holdfast.tools.result-max-bytes",
            "holdfast.tools.parallel-read-only-limit",
            "holdfast.approval.timeout",
            "holdfast.approval.default-policy",
            "holdfast.replay.retention",
            "holdfast.dag.parallelism",
            "holdfast.dag.node-budget-enabled",
            "holdfast.store.connection-pool-size",
            "holdfast.store.auto-upgrade",
            "holdfast.events.poll-interval",
            "holdfast.web.enabled",
            "holdfast.web.base-path",
            "holdfast.tables-prefix",
            "holdfast.telemetry.enabled",
            "holdfast.quota.enabled",
            "holdfast.quota.period",
            "holdfast.quota.default-tokens",
            "holdfast.quota.default-runs",
            "holdfast.quota.default-concurrency",
            "holdfast.quota.estimate-tokens",
            "holdfast.quota.retention",
            "holdfast.quota.fail-open",
            "holdfast.quota.temporary-ttl",
            "holdfast.quota.scan-interval",
            "holdfast.redis.enabled",
            "holdfast.redis.address",
            "holdfast.redis.password",
            "holdfast.redis.ssl",
            "holdfast.redis.timeout",
            "holdfast.redis.reconnect-interval",
            "holdfast.redis.channel",
            "holdfast.tracing.enabled",
            "holdfast.blob.enabled",
            "holdfast.blob.threshold-bytes",
            "holdfast.sink.enabled",
            "holdfast.sink.retention",
            "holdfast.skills.sources",
            "holdfast.skills.required",
            "holdfast.skills.allowed",
            "holdfast.skills.explicit-only");

    private static final Map<String, Kind> KINDS_BY_KEYWORD = Map.of(
            Kind.CLASS.keyword(), Kind.CLASS,
            Kind.PROPERTY.keyword(), Kind.PROPERTY,
            Kind.PATH.keyword(), Kind.PATH,
            Kind.ENTRY.keyword(), Kind.ENTRY);

    private final List<Entry> entries;

    private PublicSurfaceList(List<Entry> entries) {
        this.entries = List.copyOf(entries);
    }

    /**
     * 从类路径读取清单。
     *
     * @return 读取并解析后的清单
     * @throws IllegalStateException    类路径上找不到清单文件
     * @throws UncheckedIOException     读取清单文件失败
     * @throws IllegalArgumentException 清单内容有格式错误
     */
    public static PublicSurfaceList load() {
        ClassLoader loader = PublicSurfaceList.class.getClassLoader();
        try (InputStream stream = loader.getResourceAsStream(LOCATION)) {
            if (stream == null) {
                throw new IllegalStateException("类路径上找不到公开面清单 " + LOCATION + "，请确认内核的测试包在测试范围内。");
            }
            return parse(new String(stream.readAllBytes(), StandardCharsets.UTF_8));
        } catch (IOException exception) {
            throw new UncheckedIOException("读取公开面清单失败：" + LOCATION, exception);
        }
    }

    /**
     * 解析清单文本。
     *
     * @param text 清单原文
     * @return 解析后的清单
     * @throws IllegalArgumentException 有无法识别的类别，或者某一行的格式不对
     */
    public static PublicSurfaceList parse(String text) {
        List<Entry> entries = new ArrayList<>(64);
        String[] lines = text.split("\n", -1);
        for (int index = 0; index < lines.length; index++) {
            int number = index + 1;
            String line = lines[index].strip();
            if (line.isEmpty() || line.charAt(0) == '#') {
                continue;
            }
            int space = line.indexOf(' ');
            if (space < 0) {
                throw new IllegalArgumentException("公开面清单第 " + number + " 行的格式不对，应为「类别 值」：" + line);
            }
            Kind kind = KINDS_BY_KEYWORD.get(line.substring(0, space));
            if (kind == null) {
                throw new IllegalArgumentException("公开面清单第 " + number + " 行的类别无法识别：" + line);
            }
            String value = line.substring(space + 1).strip();
            if (value.isEmpty()) {
                throw new IllegalArgumentException("公开面清单第 " + number + " 行没有值：" + line);
            }
            entries.add(new Entry(kind, value, number));
        }
        return new PublicSurfaceList(entries);
    }

    /**
     * 全部条目。
     *
     * @return 按出现顺序排列的条目
     */
    public List<Entry> entries() {
        return entries;
    }

    /**
     * 已登记的公开类型。
     *
     * @return 公开类型的完全限定名
     */
    public Set<String> classNames() {
        return entries.stream()
                .filter(entry -> entry.kind() == Kind.CLASS)
                .map(Entry::value)
                .collect(Collectors.toCollection(LinkedHashSet::new));
    }

    /**
     * 条目的类别。
     *
     * @author liushuo
     * @date 2026/12/05
     */
    public enum Kind {

        /** 公开类型的完全限定名。 */
        CLASS("class"),

        /** 配置属性键。 */
        PROPERTY("property"),

        /** REST 端点，值写作「方法 路径」。 */
        PATH("path"),

        /** 条目类型。 */
        ENTRY("entry");

        private final String keyword;

        Kind(String keyword) {
            this.keyword = keyword;
        }

        /**
         * 清单文件里使用的类别关键字。
         *
         * @return 类别关键字
         */
        public String keyword() {
            return keyword;
        }
    }

    /**
     * 清单里的一条。
     *
     * @param kind 类别
     * @param value 值
     * @param line 在清单文件里的行号
     */
    public record Entry(Kind kind, String value, int line) {

        /**
         * 供断言信息使用的可读形式。
         *
         * @return 行号、类别关键字与值
         */
        @Override
        public String toString() {
            return "第 " + line + " 行：" + kind.keyword() + " " + value;
        }
    }
}
