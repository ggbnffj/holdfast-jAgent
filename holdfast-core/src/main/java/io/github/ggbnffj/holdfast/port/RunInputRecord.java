package io.github.ggbnffj.holdfast.port;

import java.util.Objects;

/**
 * 收件箱里的一条输入：运行中补充进来的插话，还没有被持有者取走。
 *
 * 职责说明：
 * 受理时写入运行的收件箱，持有者在回合结束时一次取走全部，落成标记为插话的用户条目，
 * 并在同一次提交里把对应的行标记为已取走。每条输入各占一行，各写各的。
 *
 * @param id   存储分配的标识，取走时按它标记已消费
 * @param text 输入原文
 * @author liushuo
 * @date 2026/12/06
 */
public record RunInputRecord(long id, String text) {

    /** 标识不是正数时报告的原因。 */
    private static final String ID_INVALID = "收件箱行的标识必须是正数，实际是 ";

    /**
     * 校验标识为正数、文本存在。
     */
    public RunInputRecord {
        if (id < 1L) {
            throw new IllegalArgumentException(ID_INVALID + id);
        }
        Objects.requireNonNull(text, "输入文本不能为空");
    }
}
