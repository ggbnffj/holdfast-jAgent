package io.github.ggbnffj.holdfast.model.openai;

/**
 * 模型诊断事件：适配器在流式解析里做了一次宽容，就报告一条计数。
 *
 * 职责说明：
 * 这是适配器与遥测之间的接缝：宽容计数、密钥指纹、调用开始与退出、取消之后的遗留都从这里发出。
 * 一期只在这里记事件，指标适配在遥测票里接到同一个接口上；实现必须立即返回，不得阻塞模型流。
 *
 * 约束说明：
 * 事件只带低基数维度：宽容种类、渠道名、在途调用数、密钥指纹的后几位与耗时，不带会话标识、运行标识、
 * 对话正文或密钥本身。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@FunctionalInterface
public interface ModelDiagnostics {

    /** 什么也不做的实现，用于没有接入遥测的场景。 */
    ModelDiagnostics NONE = leniency -> {
    };

    /**
     * 报告一次宽容。
     *
     * @param leniency 宽容种类
     */
    void lenient(ModelLeniency leniency);

    /**
     * 一个渠道的密钥解析完成。只报指纹的后几位，不报密钥本身。默认什么也不做。
     *
     * @param channel     渠道名
     * @param fingerprint 密钥指纹的后几位
     */
    default void credentialResolved(String channel, String fingerprint) {
    }

    /**
     * 一次模型调用开始。默认什么也不做。
     *
     * @param channel     渠道名
     * @param activeCalls 包含遗留调用在内的在途调用数
     */
    default void callStarted(String channel, int activeCalls) {
    }

    /**
     * 一次模型调用的底层调用已经退出。默认什么也不做。
     *
     * @param channel     渠道名
     * @param activeCalls 包含遗留调用在内的在途调用数
     */
    default void callFinished(String channel, int activeCalls) {
    }

    /**
     * 取消之后底层调用没有在时限内退出，记为遗留；它继续计入在途调用数。默认什么也不做。
     *
     * @param channel       渠道名
     * @param elapsedMillis 取消之后已经等待的毫秒数
     * @param activeCalls   包含这次遗留在内的在途调用数
     */
    default void callLeftBehind(String channel, long elapsedMillis, int activeCalls) {
    }
}
