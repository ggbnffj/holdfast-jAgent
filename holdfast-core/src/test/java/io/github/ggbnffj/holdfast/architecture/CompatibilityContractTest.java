package io.github.ggbnffj.holdfast.architecture;

import io.github.ggbnffj.holdfast.AdmissionRejectedException;
import io.github.ggbnffj.holdfast.BusyPolicy;
import io.github.ggbnffj.holdfast.OrchestrationMode;
import io.github.ggbnffj.holdfast.ToolExecutionMode;
import io.github.ggbnffj.holdfast.UnknownOutcome;
import io.github.ggbnffj.holdfast.approval.ApprovalPolicy;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.EntryType;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.FinishReason;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ReconciliationDecision;
import io.github.ggbnffj.holdfast.port.ResumeCause;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SignalDelivery;
import io.github.ggbnffj.holdfast.port.ToolLedgerStatus;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 二期兼容门禁：公开面清单、条目类型对照与错误与状态枚举必须与冻结基线兼容。
 *
 * 测试接缝说明：
 * 读取 compatibility/baseline 下的冻结文件，与当前源码里的公开面清单和枚举比较。
 * 冻结基线里的条目不能删除或改写；新增条目必须登记进 compatibility/baseline/increments。
 * 显式传入 -Dholdfast.compat.write=true 时写出当前契约作为基线。
 *
 * @author liushuo
 * @date 2026/12/26
 */
class CompatibilityContractTest {

    /** 公开面基线文件。 */
    private static final String PUBLIC_SURFACE = "public-surface.txt";

    /** 条目类型基线文件。 */
    private static final String ENTRY_TYPES = "entry-types.txt";

    /** 错误与状态枚举基线文件。 */
    private static final String ERRORS = "errors.txt";

    /** 核心侧错误与状态枚举的章节与类型。 */
    private static final Map<String, Class<?>> ERROR_ENUMS = errorEnums();

    @Test
    void publicSurfaceShouldKeepThePhaseTwoBaseline() {
        List<String> current = currentPublicSurface();
        Path baseline = ContractFiles.baselineDir().resolve(PUBLIC_SURFACE);
        if (ContractFiles.writeRequested()) {
            ContractFiles.write(baseline, current);
            return;
        }
        ContractFiles.Comparison comparison = ContractFiles.compare(ContractFiles.lines(baseline), current,
                ContractFiles.lines(ContractFiles.incrementFile(PUBLIC_SURFACE)));
        assertTrue(comparison.compatible(), () -> "公开面清单与冻结的二期基线不兼容：\n" + comparison.describe());
    }

    @Test
    void entryTypesShouldKeepThePhaseTwoMapping() {
        List<String> current = currentEntryTypes();
        Path baseline = ContractFiles.baselineDir().resolve(ENTRY_TYPES);
        if (ContractFiles.writeRequested()) {
            ContractFiles.write(baseline, current);
            return;
        }
        ContractFiles.Comparison comparison = ContractFiles.compare(ContractFiles.lines(baseline), current,
                ContractFiles.lines(ContractFiles.incrementFile(ENTRY_TYPES)));
        assertTrue(comparison.compatible(), () -> "条目类型对照与冻结的二期基线不兼容：\n" + comparison.describe());
    }

    @Test
    void errorAndStatusEnumsShouldKeepThePhaseTwoValues() {
        List<String> current = currentErrorEnums();
        Path baseline = ContractFiles.baselineDir().resolve(ERRORS);
        if (ContractFiles.writeRequested()) {
            ContractFiles.write(baseline, current);
            return;
        }
        ContractFiles.Comparison comparison = ContractFiles.compare(ContractFiles.lines(baseline), current,
                ContractFiles.lines(ContractFiles.incrementFile(ERRORS)));
        assertTrue(comparison.compatible(), () -> "错误与状态枚举与冻结的二期基线不兼容：\n" + comparison.describe());
    }

    /**
     * 当前公开面清单的有效行。
     *
     * @return 形如「类别 值」的行
     */
    static List<String> currentPublicSurface() {
        List<String> lines = new ArrayList<>();
        for (PublicSurfaceList.Entry entry : PublicSurfaceList.load().entries()) {
            lines.add(entry.kind().keyword() + " " + entry.value());
        }
        return lines;
    }

    /**
     * 当前条目类型对照。
     *
     * @return 形如「枚举名=代码」的行
     */
    static List<String> currentEntryTypes() {
        List<String> lines = new ArrayList<>();
        for (EntryType type : EntryType.values()) {
            lines.add(type.name() + "=" + type.code());
        }
        return lines;
    }

    /**
     * 当前核心侧错误与状态枚举。
     *
     * @return 形如「章节 枚举常量名」的行
     */
    static List<String> currentErrorEnums() {
        List<String> lines = new ArrayList<>();
        for (Map.Entry<String, Class<?>> entry : ERROR_ENUMS.entrySet()) {
            Object[] constants = entry.getValue().getEnumConstants();
            if (constants == null) {
                throw new IllegalStateException("不是枚举类型：" + entry.getValue().getName());
            }
            for (Object constant : constants) {
                lines.add(entry.getKey() + " " + ((Enum<?>) constant).name());
            }
        }
        return lines;
    }

    /**
     * 核心侧错误与状态枚举的章节顺序。
     *
     * @return 章节到枚举类型的映射
     */
    private static Map<String, Class<?>> errorEnums() {
        Map<String, Class<?>> enums = new LinkedHashMap<>();
        enums.put("admission-reason", AdmissionRejectedException.Reason.class);
        enums.put("finish-cause", FinishCause.class);
        enums.put("finish-reason", FinishReason.class);
        enums.put("model-error-category", ModelErrorCategory.class);
        enums.put("run-status", RunStatus.class);
        enums.put("tool-status", ToolStatus.class);
        enums.put("tool-ledger-status", ToolLedgerStatus.class);
        enums.put("approval-status", ApprovalStatus.class);
        enums.put("approval-timeout-action", ApprovalPolicy.TimeoutAction.class);
        enums.put("reconciliation-decision", ReconciliationDecision.class);
        enums.put("resume-cause", ResumeCause.class);
        enums.put("signal-delivery", SignalDelivery.class);
        enums.put("risk-level", RiskLevel.class);
        enums.put("orchestration-mode", OrchestrationMode.class);
        enums.put("busy-policy", BusyPolicy.class);
        enums.put("unknown-outcome", UnknownOutcome.class);
        enums.put("replay-mode", ReplayMode.class);
        enums.put("tool-execution-mode", ToolExecutionMode.class);
        return enums;
    }
}
