/**
 * holdfast-web：内置的 REST 与 SSE 端点。
 *
 * 职责说明：
 * 开启后宿主不写 Controller 就能创建会话、读取条目、受理消息与一次性运行、查看运行、取消运行，并订阅事件流。
 *
 * 约束说明：
 * 端点默认关闭；一期只做 Servlet 栈。本制品只依赖内核，不依赖其他适配器；
 * 只经门面进入内核，不含执行逻辑；鉴权由宿主自己的安全框架完成。
 * 公开包里只能出现登记进公开面清单的类型，其余一律放进 internal 包。
 */
package io.github.ggbnffj.holdfast.web;
