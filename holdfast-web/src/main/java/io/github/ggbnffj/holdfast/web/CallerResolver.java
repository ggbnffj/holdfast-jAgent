package io.github.ggbnffj.holdfast.web;

import jakarta.servlet.http.HttpServletRequest;

/**
 * 调用者解析扩展点：从 Servlet 请求里取出这次请求的调用者身份。
 *
 * 职责说明：
 * 内置端点每次请求都先询问它。默认实现取请求主体 principal 的名称；宿主用自己的登录态（例如读请求头或会话）
 * 时提供一个本类型的 Bean 即可替换，内核不感知令牌。
 *
 * 约束说明：
 * 返回空或空白表示调用者匿名或无效，端点以 401 拒绝。实现必须线程安全，且不应执行耗时操作。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@FunctionalInterface
public interface CallerResolver {

    /**
     * 解析这次请求的调用者身份。
     *
     * @param request 当前的 Servlet 请求
     * @return 调用者标识；匿名或无效时返回空或空白
     */
    String resolve(HttpServletRequest request);
}
