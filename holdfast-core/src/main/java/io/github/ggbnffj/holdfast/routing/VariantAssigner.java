package io.github.ggbnffj.holdfast.routing;

import java.util.List;

/**
 * A/B 分配器：把同一个实验对象稳定地分到某个候选版本。
 *
 * 职责说明：
 * 宿主可以把作用域、调用者或其他稳定标识作为实验对象，交给分配器得到候选名。内核自带的默认实现是哈希分配；
 * 需要按流量比例、白名单或外部实验平台分桶时，宿主可以替换实现。
 *
 * 约束说明：
 * 实现必须是确定性的：同一个实验、对象与候选列表必须得到同一个结果。属于公开面。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public interface VariantAssigner {

    /**
     * 为一个实验对象选择候选。
     *
     * @param experiment 实验名，不能为空白
     * @param subject    稳定的实验对象，例如作用域或调用者，不能为空白
     * @param variants   候选名列表，不能为空
     * @return 选中的候选名
     */
    String assign(String experiment, String subject, List<String> variants);
}
