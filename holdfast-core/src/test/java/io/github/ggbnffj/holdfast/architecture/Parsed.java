package io.github.ggbnffj.holdfast.architecture;

import com.github.javaparser.ast.CompilationUnit;

/**
 * 一个源文件的解析结果，是各组规则的唯一输入。
 *
 * 职责说明：
 * 原文、两种掩码与语法树放在一起，并标明它属于生产代码还是测试代码。规则方法只消费它，不关心文件从哪里来，
 * 所以同一段规则既能扫真实仓库，也能扫测试里现写的样例。
 *
 * 约束说明：
 * 两种掩码与原文逐字符等长并保留换行，所以用同一下标在三份文本里能定位到同一个位置。
 * 语法树解析失败时为 null，此时只有基线规则会处理它。
 *
 * @param label        定位标签，仓库文件用相对路径，样例用任意名字
 * @param text         原文
 * @param code         遮蔽了字面量与全部注释的掩码，只剩代码
 * @param lineComments 遮蔽了字面量与块注释的掩码，保留行注释
 * @param unit         语法树；解析失败时为 null
 * @param main         是否属于生产代码
 * @author liushuo
 * @date 2026/12/05
 */
record Parsed(String label, String text, String code, String lineComments, CompilationUnit unit, boolean main) {

    /**
     * 语法树是否解析成功。
     *
     * @return 解析成功时为 true
     */
    boolean parsable() {
        return unit != null;
    }
}
