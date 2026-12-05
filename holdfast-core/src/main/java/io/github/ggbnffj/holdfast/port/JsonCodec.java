package io.github.ggbnffj.holdfast.port;

/**
 * JSON 编解码端口：把内核与适配器之间的对象写成 JSON 文本，再从文本还原。
 *
 * 职责说明：
 * 内核自己不引 JSON 库，条目内容、配置快照与协议载荷都经这个端口转成文本。宿主或适配器提供实现，
 * 生产环境用 Jackson 2，测试用轻量实现。实现必须是无状态的，可以被多个线程同时调用。
 *
 * 约束说明：
 * 编码结果必须是合法的 JSON 文本；无法编码或解码时抛出 IllegalArgumentException，并说明是哪个类型或哪段文本。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public interface JsonCodec {

    /**
     * 把一个对象编码成 JSON 文本。
     *
     * @param value 要编码的对象
     * @return JSON 文本
     * @throws IllegalArgumentException 这个实现不支持该类型
     */
    String encode(Object value);

    /**
     * 把 JSON 文本解码成指定类型的对象。
     *
     * @param json JSON 文本
     * @param type 目标类型
     * @param <T>  目标类型
     * @return 解码后的对象
     * @throws IllegalArgumentException JSON 不合法，或这个实现不支持该类型
     */
    <T> T decode(String json, Class<T> type);
}
