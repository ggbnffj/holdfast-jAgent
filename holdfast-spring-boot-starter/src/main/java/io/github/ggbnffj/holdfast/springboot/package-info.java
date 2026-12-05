/**
 * holdfast-spring-boot-starter：内核的 Spring Boot 装配。
 *
 * 职责说明：
 * 自动装配、配置属性绑定、工具 Bean 扫描、生命周期管理、执行器装配、JSON 端口的适配，
 * 把声明式配置翻译成运行请求，让宿主引入依赖、写配置、加工具注解、注入 AgentClient 就能使用内核。
 *
 * 约束说明：
 * 本制品只依赖内核，不依赖其他适配器；只做装配，不出现执行逻辑与治理规则。
 * 公开包里只能出现登记进公开面清单的类型，其余一律放进 internal 包。
 */
package io.github.ggbnffj.holdfast.springboot;
