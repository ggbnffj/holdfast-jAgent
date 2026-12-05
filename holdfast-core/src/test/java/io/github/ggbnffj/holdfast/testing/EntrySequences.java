package io.github.ggbnffj.holdfast.testing;

import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryType;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 条目序列断言：条目流就是可执行的行为规约，所以内核测试都断言最终的条目序列。
 *
 * 职责说明：
 * 提供两种断言。按顺序核对条目类型，用来证明一次运行写了哪些事实；核对顺序号从某个值起逐个加一，
 * 用来证明持有者分配的序号连续且没有空洞。失败信息里带实际的类型序列，一眼看得出多了还是少了。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class EntrySequences {

    private static final String SEPARATOR = " > ";
    private static final int LIST_CAPACITY = 16;

    private EntrySequences() {
    }

    /**
     * 断言条目序列的类型恰好是给定的顺序，不多不少。
     *
     * @param entries 实际的条目
     * @param types   期望的类型顺序
     */
    public static void assertSequence(List<Entry> entries, EntryType... types) {
        List<EntryType> expected = List.of(types);
        assertThat(typesOf(entries)).as("条目类型序列，实际是 %s", describe(entries))
                .containsExactlyElementsOf(expected);
    }

    /**
     * 断言条目的顺序号从 firstSeq 起逐个加一。
     *
     * @param entries  实际的条目
     * @param firstSeq 第一条的顺序号
     */
    public static void assertContiguous(List<Entry> entries, long firstSeq) {
        List<Long> sequences = new ArrayList<>(LIST_CAPACITY);
        for (Entry entry : entries) {
            sequences.add(entry.seq());
        }
        List<Long> expected = new ArrayList<>(LIST_CAPACITY);
        for (long seq = firstSeq; seq < firstSeq + entries.size(); seq++) {
            expected.add(seq);
        }
        assertThat(sequences).as("条目顺序号").containsExactlyElementsOf(expected);
    }

    /**
     * 取出条目的类型序列。
     *
     * @param entries 条目
     * @return 类型序列
     */
    public static List<EntryType> typesOf(List<Entry> entries) {
        return entries.stream().map(Entry::type).collect(Collectors.toUnmodifiableList());
    }

    /**
     * 类型序列的可读形式，例如：SESSION_CREATED > RUN_STARTED。
     *
     * @param entries 条目
     * @return 可读的形式
     */
    public static String describe(List<Entry> entries) {
        return typesOf(entries).stream().map(Enum::name).collect(Collectors.joining(SEPARATOR));
    }
}
