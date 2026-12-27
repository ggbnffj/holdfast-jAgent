package io.github.ggbnffj.holdfast.store.jdbc.soak;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.port.ModelMessage;
import io.github.ggbnffj.holdfast.port.ModelRequest;

import java.time.Duration;
import java.util.Locale;

/**
 * 双实例长稳场景的共用约定：智能体定义、输入格式、工具名、作用域与业务表后缀。
 *
 * 职责说明：
 * 两个实例进程、驱动进程与测试入口都从这里取同一份定义与解析规则，保证配置快照、工具结构与输入分类一致。
 * 输入只包含合成序号、类别与随机标签，不含任何真实业务内容。
 *
 * 约束说明：
 * 只在测试范围内使用。表前缀由调用方传入，业务表与 holdfast 表共用同一个隔离前缀。
 *
 * @author liushuo
 * @date 2026/12/27
 */
final class SoakScenario {

    /** 智能体键。 */
    static final String AGENT_KEY = "soak-assistant";

    /** 模型渠道名。 */
    static final String CHANNEL = "default";

    /** 渠道有效配置里的模型标识。 */
    static final String MODEL_NAME = "soak-model";

    /** 只读工具名。 */
    static final String TOOL_LOOKUP = "lookup";

    /** 写工具名。 */
    static final String TOOL_WRITE = "writeNote";

    /** 只读工具调用的固定调用标识。 */
    static final String CALL_ID_LOOKUP = "lookup-1";

    /** 写工具调用的固定调用标识。 */
    static final String CALL_ID_WRITE = "write-1";

    /** 输入文本前缀。 */
    static final String INPUT_PREFIX = "SOAK|";

    /** 合成租户作用域一。 */
    static final String SCOPE_A = "tenant-a";

    /** 合成租户作用域二。 */
    static final String SCOPE_B = "tenant-b";

    /** 用于验证越权读取被拒绝的调用者。 */
    static final String INTRUDER = "intruder";

    /** 没有任何数据的外来作用域。 */
    static final String FOREIGN_SCOPE = "tenant-foreign";

    /** 业务备注表后缀。 */
    static final String NOTE_SUFFIX = "_note";

    /** 写调用尝试表后缀。 */
    static final String WRITE_ATTEMPT_SUFFIX = "_write_attempt";

    /** 智能体系统提示词。 */
    static final String SYSTEM_PROMPT = "你是长稳验证助理，只按输入类别执行合成动作。";

    /** 输入类别标记。 */
    static final String KIND_MARKER = "kind=";

    /** 序号标记。 */
    static final String SEQ_MARKER = "seq=";

    /** 预算回合上限。 */
    private static final int MAX_TURNS = 12;

    /** 预算工具调用上限。 */
    private static final int MAX_TOOL_CALLS = 20;

    /** 预算 token 上限。 */
    private static final long MAX_TOKENS = 40_000L;

    /** 预算墙钟时限。 */
    private static final Duration MAX_WALL_CLOCK = Duration.ofMinutes(5L);

    /**
     * 工具类，不允许实例化。
     */
    private SoakScenario() {
    }

    /**
     * 两个实例与回放共用的智能体定义。
     *
     * @return 智能体定义
     */
    static AgentDefinition definition() {
        return AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt(SYSTEM_PROMPT)
                .modelChannel(CHANNEL)
                .tools(TOOL_LOOKUP, TOOL_WRITE)
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, MAX_TOKENS, MAX_WALL_CLOCK))
                .build();
    }

    /**
     * 输入类别。
     *
     * @author liushuo
     * @date 2026/12/27
     */
    enum Kind {

        /** 普通文本回复。 */
        PLAIN,

        /** 先调用只读工具再回复。 */
        READ,

        /** 调用写工具并等待批准。 */
        WRITE_APPROVE,

        /** 调用写工具并等待拒绝。 */
        WRITE_REJECT,

        /** 调用写工具后在等待审批期间取消。 */
        WRITE_CANCEL_WAIT,

        /** 慢回复，用于制造在途运行与取消窗口。 */
        SLOW,

        /** 慢回复并在途中取消。 */
        CANCEL_RUNNING,

        /** 模型直接失败。 */
        FAIL,

        /** 带幂等键的普通回复，用于验证重复受理。 */
        DUP_RETRY
    }

    /**
     * 生成一条合成输入。
     *
     * @param seq  提交序号
     * @param kind 输入类别
     * @param tag  随机标签
     * @return 输入文本
     */
    static String input(long seq, Kind kind, long tag) {
        return INPUT_PREFIX + "seq=" + seq + "|kind=" + kind.name() + "|tag=" + Long.toHexString(tag);
    }

    /**
     * 从模型输入里找出原始合成输入文本。
     *
     * @param request 模型输入
     * @return 合成输入文本，没有时为空
     */
    static String syntheticInput(ModelRequest request) {
        for (ModelMessage message : request.messages()) {
            if (message.role() != ModelMessage.Role.USER) {
                continue;
            }
            int at = message.content().indexOf(INPUT_PREFIX);
            if (at >= 0) {
                return message.content().substring(at);
            }
        }
        return null;
    }

    /**
     * 判断模型输入里是否已经带上工具结果。
     *
     * @param request 模型输入
     * @return 有工具结果消息时为 true
     */
    static boolean hasToolResult(ModelRequest request) {
        for (ModelMessage message : request.messages()) {
            if (message.role() == ModelMessage.Role.TOOL) {
                return true;
            }
        }
        return false;
    }

    /**
     * 解析输入类别，缺失或非法时按普通回复处理。
     *
     * @param input 合成输入
     * @return 输入类别
     */
    static Kind kindOf(String input) {
        String value = field(input, KIND_MARKER);
        if (value == null) {
            return Kind.PLAIN;
        }
        try {
            return Kind.valueOf(value.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException exception) {
            return Kind.PLAIN;
        }
    }

    /**
     * 解析提交序号，缺失或非法时返回零。
     *
     * @param input 合成输入
     * @return 序号
     */
    static long seqOf(String input) {
        String value = field(input, SEQ_MARKER);
        if (value == null) {
            return 0L;
        }
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException exception) {
            return 0L;
        }
    }

    /**
     * 从合成输入里取一个字段值。
     *
     * @param input  合成输入
     * @param marker 字段标记，例如 kind=
     * @return 字段值，没有时为空
     */
    private static String field(String input, String marker) {
        if (input == null) {
            return null;
        }
        for (String part : input.split("\\|")) {
            if (part.startsWith(marker)) {
                return part.substring(marker.length());
            }
        }
        return null;
    }

    /**
     * 是否属于慢响应类别。
     *
     * @param kind 输入类别
     * @return 慢响应时为 true
     */
    static boolean slow(Kind kind) {
        return kind == Kind.SLOW || kind == Kind.CANCEL_RUNNING;
    }

    /**
     * 是否属于写工具类别。
     *
     * @param kind 输入类别
     * @return 写工具类别时为 true
     */
    static boolean write(Kind kind) {
        return kind == Kind.WRITE_APPROVE || kind == Kind.WRITE_REJECT || kind == Kind.WRITE_CANCEL_WAIT;
    }

}
