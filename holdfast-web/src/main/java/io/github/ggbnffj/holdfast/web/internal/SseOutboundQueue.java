package io.github.ggbnffj.holdfast.web.internal;

import io.github.ggbnffj.holdfast.AgentEvent;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Iterator;

/**
 * 一个 SSE 连接的有界发送队列：文本增量可以合并与丢弃，持久事件不丢，挤满时断开连接。
 *
 * 职责说明：
 * 事件分发线程与轮询线程只往队列里放事件，连接的写出线程从这里取；放入方永远不等待，所以运行的线程
 * 不会被慢消费者拖住。文本增量在队列满时丢弃，也可以与队尾的增量合并；持久事件在队列满时先挤掉最旧的
 * 文本增量，如果队列里全是持久事件，就标记这条连接断开，让客户端带游标重连补发。
 *
 * 约束说明：
 * 所有状态在队列自己的锁内读写；取出方没有事件且队列未结束时等待，队列结束后返回空。
 *
 * @author liushuo
 * @date 2026/12/06
 */
final class SseOutboundQueue {

    /** 队列最多容纳的事件数。 */
    private final int capacity;

    /** 还没写出的事件。 */
    private final Deque<AgentEvent> events = new ArrayDeque<>();

    /** 是否不会再放入新事件。 */
    private boolean finished;

    /** 是否因为持久事件挤满而要求断开连接。 */
    private boolean broken;

    /** 被丢弃的文本增量数。 */
    private long droppedDeltas;

    /** 被丢弃的其他非持久事件数。 */
    private long droppedOther;

    /** 因为断开而没能投递的持久事件数。 */
    private long droppedPersistent;

    /**
     * 用容量构造。
     *
     * @param capacity 最多容纳的事件数，必须是正数
     */
    SseOutboundQueue(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("队列容量必须是正数，实际是 " + capacity);
        }
        this.capacity = capacity;
    }

    /**
     * 放入一个持久事件。队列满时先挤掉最旧的文本增量；如果挤不掉，标记断开并拒绝这个事件。
     *
     * @param event 持久事件
     * @return 放入了时为 true；因为断开而没放入时为 false
     */
    synchronized boolean offerPersistent(AgentEvent.Persistent event) {
        if (finished || broken) {
            return false;
        }
        if (events.size() >= capacity && !dropOldestDelta()) {
            broken = true;
            finished = true;
            droppedPersistent++;
            notifyAll();
            return false;
        }
        events.addLast(event);
        notifyAll();
        return true;
    }

    /**
     * 放入一段文本增量。队尾也是文本增量时合并；队列满时丢弃这一段。
     *
     * @param delta 文本增量
     */
    synchronized void offerDelta(AgentEvent.MessageDelta delta) {
        if (finished || broken) {
            return;
        }
        AgentEvent tail = events.peekLast();
        if (tail instanceof AgentEvent.MessageDelta previous) {
            events.removeLast();
            events.addLast(new AgentEvent.MessageDelta(delta.sessionId(), delta.runId(),
                    previous.text() + delta.text()));
            notifyAll();
            return;
        }
        if (events.size() >= capacity) {
            droppedDeltas++;
            return;
        }
        events.addLast(delta);
        notifyAll();
    }

    /**
     * 放入一个非持久事件，例如收尾中或取消。队列满时丢弃，不等待。
     *
     * @param event 非持久事件
     */
    synchronized void offerOther(AgentEvent event) {
        if (finished || broken) {
            return;
        }
        if (events.size() >= capacity) {
            droppedOther++;
            return;
        }
        events.addLast(event);
        notifyAll();
    }

    /**
     * 取下一个事件；队列为空且未结束时等待，结束后返回空。
     *
     * @return 下一个事件，连接结束时返回空
     * @throws InterruptedException 等待时被中断
     */
    synchronized AgentEvent take() throws InterruptedException {
        while (events.isEmpty() && !finished) {
            wait();
        }
        return events.pollFirst();
    }

    /**
     * 标记不会再有新事件；已经入队的事件仍会被取完。
     */
    synchronized void finish() {
        finished = true;
        notifyAll();
    }

    /**
     * 是否因为持久事件挤满而要求断开连接。
     *
     * @return 要求断开时为 true
     */
    synchronized boolean broken() {
        return broken;
    }

    /**
     * 被丢弃的文本增量数。
     *
     * @return 数量
     */
    synchronized long droppedDeltas() {
        return droppedDeltas;
    }

    /**
     * 被丢弃的其他非持久事件数。
     *
     * @return 数量
     */
    synchronized long droppedOther() {
        return droppedOther;
    }

    /**
     * 因为断开而没能投递的持久事件数。
     *
     * @return 数量
     */
    synchronized long droppedPersistent() {
        return droppedPersistent;
    }

    /**
     * 丢掉队列里最旧的一段文本增量。调用方必须持有队列的锁。
     *
     * @return 丢掉了一段时为 true；队列里没有文本增量时为 false
     */
    private boolean dropOldestDelta() {
        Iterator<AgentEvent> iterator = events.iterator();
        while (iterator.hasNext()) {
            if (iterator.next() instanceof AgentEvent.MessageDelta) {
                iterator.remove();
                droppedDeltas++;
                return true;
            }
        }
        return false;
    }
}
