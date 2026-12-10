/**
 * Redis 事件总线适配器：只广播会话标识与顺序号，数据库仍是唯一事实源。
 *
 * 职责说明：
 * 宿主按需引入本制品并打开 holdfast.redis.enabled，即可让跨实例的 SSE 连接在条目落库后立即补读。
 * 不依赖内核内部类型，也不把 Redis 引入 core。
 *
 * @author liushuo
 * @date 2026/12/09
 */
package io.github.ggbnffj.holdfast.store.redis;
