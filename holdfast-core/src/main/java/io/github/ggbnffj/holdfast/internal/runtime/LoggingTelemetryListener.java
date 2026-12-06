package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.TelemetryEvent;
import io.github.ggbnffj.holdfast.TelemetryListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;

/**
 * 日志监听器：把每条遥测事件写成一行结构化日志。
 *
 * 职责说明：
 * 内核默认的遥测适配器。事件先经过有界队列，在后台线程上由本监听器写出；记录事件类型与事件自带的元数据，
 * 便于按运行标识、渠道与状态排查问题。事件本身不含条目正文或密钥，所以日志也不会泄露这些内容。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。只写少量字段，不做格式化以外的加工。
 *
 * @author liushuo
 * @date 2026/12/06
 */
final class LoggingTelemetryListener implements TelemetryListener {

    /** 遥测日志记录器。 */
    private static final Logger LOGGER = LoggerFactory.getLogger("holdfast.telemetry");

    /**
     * 创建日志监听器。
     */
    LoggingTelemetryListener() {
    }

    /**
     * 写一条事件。
     *
     * @param event 遥测事件
     */
    @Override
    public void onEvent(TelemetryEvent event) {
        if (event instanceof TelemetryEvent.StoreCommit || event instanceof TelemetryEvent.ModelCallStarted
                || event instanceof TelemetryEvent.ModelCallFinished
                || event instanceof TelemetryEvent.CredentialResolved) {
            LOGGER.debug("telemetry.event {}", describe(event));
        } else {
            LOGGER.info("telemetry.event {}", describe(event));
        }
    }

    /**
     * 把事件描述成一行文本。事件记录自带的字段都是元数据，直接使用即可。
     *
     * @param event 遥测事件
     * @return 事件类型与字段
     */
    static String describe(TelemetryEvent event) {
        Objects.requireNonNull(event, "遥测事件不能为空");
        return event.getClass().getSimpleName() + " " + event;
    }
}
