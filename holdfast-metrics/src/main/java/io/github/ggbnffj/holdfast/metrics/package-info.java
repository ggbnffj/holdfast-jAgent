/**
 * holdfast-metrics：把内核的遥测事件接到 Micrometer 指标。
 *
 * 职责说明：
 * 实现遥测监听扩展点，把运行数、分段耗时、续租失败数、接管次数等元数据事件折算成 Micrometer 指标。
 *
 * 约束说明：
 * 本制品只依赖内核与 Micrometer，不依赖其他适配器，除指标适配外不做其他事；
 * 指标只允许低基数属性，不记录条目正文等非元数据。
 * 公开包里只能出现登记进公开面清单的类型，其余一律放进 internal 包。
 */
package io.github.ggbnffj.holdfast.metrics;
