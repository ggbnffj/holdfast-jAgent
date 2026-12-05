/**
 * 架构边界测试：守住 README 的结构与编码规则，不算行为接缝。
 *
 * 职责说明：
 * 公开面清单、制品之间的依赖方向、内核的包分层方向，以及阿里巴巴 Java 开发手册里可以机械判定的强制条款，都在这里检查。
 * 其中 RepoLayout、PublicSurfaceList 与 AbstractPublicSurfaceTest 随内核的测试包提供给各适配器制品的测试使用。
 *
 * 约束说明：
 * 每条规则都配有自检：用故意违规的样例证明规则真的会报错，避免规则因为包名写错或者空转而形同虚设。
 */
package io.github.ggbnffj.holdfast.architecture;
