package io.github.ggbnffj.holdfast.internal.skill;

import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.ToolExecutionMode;
import io.github.ggbnffj.holdfast.ToolParam;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.skill.SkillTools;

/**
 * 内置技能加载工具：模型按名称请求加载技能正文。
 *
 * 职责说明：
 * 工具本身体不做副作用，只回一个受理确认；真正的授权、正文加载、LRU 卸载与 skill.loaded/skill.unloaded
 * 条目由运行层在持有者线程上完成，保证单一写者与同一提交。工具显式要求顺序执行，避免与同批只读工具并行时
 * 改变技能状态。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。工具名与副作用由 SkillTools 与运行层约定。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public final class SkillLoadTool {

    /**
     * 创建一个加载工具。
     */
    public SkillLoadTool() {
    }

    /**
     * 接收一次加载请求。
     *
     * @param name 技能名
     * @return 受理确认，不含技能正文
     */
    @AgentTool(name = SkillTools.LOAD, description = "按名称加载一个技能的正文；已加载技能会进入系统指令分区。",
            riskLevel = RiskLevel.READ_ONLY, executionMode = ToolExecutionMode.SEQUENTIAL)
    public String load(@ToolParam(name = "name", value = "技能名") String name) {
        return "已受理技能加载：" + name;
    }
}
