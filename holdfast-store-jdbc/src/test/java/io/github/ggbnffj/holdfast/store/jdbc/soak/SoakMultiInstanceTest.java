package io.github.ggbnffj.holdfast.store.jdbc.soak;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 双实例长稳与故障注入的慢测试入口：默认持续六十分钟，短跑只用于冒烟。
 *
 * 测试接缝说明：
 * 由驱动在独立进程里启动两个候选实例，共用隔离 MySQL 库里的独立表前缀，模型是进程内确定性替身，
 * 业务写落到隔离备注表。时长、种子、速率、表前缀、报告与日志目录由系统属性配置；未配置 MySQL 地址时跳过。
 * 停流排空后对账：重复写、无主运行、无解释账差、越权读取都必须为零，杀进程与存储故障必须有现场与恢复证据。
 *
 * @author liushuo
 * @date 2026/12/27
 */
@Tag("slow")
@Timeout(7_200L)
class SoakMultiInstanceTest {

    @Test
    void shouldSustainTwoInstancesWithFaultsAndReconcile() throws Exception {
        String url = System.getProperty("holdfast.test.mysql.url", "");
        Assumptions.assumeTrue(!url.isBlank(), "未配置 holdfast.test.mysql.url，跳过双实例长稳");
        SoakConfig config = SoakConfig.fromSystemProperties();
        Map<String, Object> report = SoakDriver.run(config);
        Object failures = report.get("failures");
        assertThat(failures).as("对账不变量必须全部为零").isInstanceOf(List.class);
        assertThat((List<?>) failures).as("对账失败项：%s", failures).isEmpty();
        Map<?, ?> timing = (Map<?, ?>) report.get("timing");
        long activeMillis = ((Number) timing.get("activeDurationMillis")).longValue();
        assertThat(activeMillis).as("实际持续时长不得短于请求时长")
                .isGreaterThanOrEqualTo(config.duration().toMillis());
        Map<?, ?> probes = (Map<?, ?>) report.get("probes");
        assertThat(((Number) probes.get("attempts")).longValue()).as("必须实际执行越权探测").isGreaterThan(0L);
        if (config.faultsEnabled()) {
            assertThat((List<?>) report.get("faults")).as("必须留下故障注入事件").isNotEmpty();
        }
    }
}
