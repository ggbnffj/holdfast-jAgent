package io.github.ggbnffj.holdfast.web.internal;

import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.SessionId;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * SSE 有界队列的契约：文本增量可合并、可丢弃，持久事件不丢，挤满时断开。
 *
 * 测试接缝说明：直接驱动队列，不连网络也不启动容器；持久事件用运行开始事件代替。
 *
 * @author liushuo
 * @date 2026/12/06
 */
class SseOutboundQueueTest {

    private static final SessionId SESSION = new SessionId("s1");
    private static final RunId RUN = new RunId("r1");
    private static final int CAPACITY = 2;

    @Test
    void shouldMergeConsecutiveDeltas() throws Exception {
        SseOutboundQueue queue = new SseOutboundQueue(CAPACITY);

        queue.offerDelta(delta("你"));
        queue.offerDelta(delta("好"));
        queue.finish();

        AgentEvent event = queue.take();
        assertThat(event).isInstanceOf(AgentEvent.MessageDelta.class);
        assertThat(((AgentEvent.MessageDelta) event).text()).isEqualTo("你好");
        assertThat(queue.take()).isNull();
        assertThat(queue.droppedDeltas()).isZero();
    }

    @Test
    void shouldDropDeltasWhenTheQueueIsFull() throws Exception {
        SseOutboundQueue queue = new SseOutboundQueue(CAPACITY);
        queue.offerPersistent(started(1L));
        queue.offerPersistent(started(2L));

        queue.offerDelta(delta("丢"));
        queue.finish();

        assertThat(queue.droppedDeltas()).isEqualTo(1L);
        assertThat(queue.take()).isEqualTo(started(1L));
        assertThat(queue.take()).isEqualTo(started(2L));
        assertThat(queue.take()).isNull();
    }

    @Test
    void shouldEvictTheOldestDeltaForAPersistentEvent() throws Exception {
        SseOutboundQueue queue = new SseOutboundQueue(CAPACITY);
        queue.offerDelta(delta("增量"));
        queue.offerPersistent(started(1L));

        queue.offerPersistent(started(2L));
        queue.finish();

        assertThat(queue.broken()).isFalse();
        assertThat(queue.droppedDeltas()).isEqualTo(1L);
        assertThat(queue.take()).isEqualTo(started(1L));
        assertThat(queue.take()).isEqualTo(started(2L));
        assertThat(queue.take()).isNull();
    }

    @Test
    void shouldBreakWhenFullOfPersistentEvents() throws Exception {
        SseOutboundQueue queue = new SseOutboundQueue(CAPACITY);
        queue.offerPersistent(started(1L));
        queue.offerPersistent(started(2L));

        boolean accepted = queue.offerPersistent(started(3L));

        assertThat(accepted).isFalse();
        assertThat(queue.broken()).isTrue();
        assertThat(queue.droppedPersistent()).isEqualTo(1L);
        assertThat(queue.take()).isEqualTo(started(1L));
        assertThat(queue.take()).isEqualTo(started(2L));
        assertThat(queue.take()).isNull();
    }

    private static AgentEvent.MessageDelta delta(String text) {
        return new AgentEvent.MessageDelta(SESSION, RUN, text);
    }

    private static AgentEvent.RunStarted started(long seq) {
        return new AgentEvent.RunStarted(SESSION, seq, RUN);
    }
}
