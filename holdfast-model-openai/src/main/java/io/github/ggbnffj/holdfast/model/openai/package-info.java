/**
 * holdfast-model-openai：模型端口的 OpenAI 兼容协议适配。
 *
 * 职责说明：
 * 用 JDK 自带的 HTTP 客户端做流式对话，把文本增量、工具调用增量的拼接、结束原因与用量归一，
 * 并把供应商的错误码与报文映射到九类错误类别。
 *
 * 约束说明：
 * 本制品只依赖内核与 JDK，不引入第三方 HTTP 或 JSON 库，JSON 经端口注入；也不依赖其他适配器。
 * 公开包里只能出现登记进公开面清单的类型，其余一律放进 internal 包。
 */
package io.github.ggbnffj.holdfast.model.openai;
