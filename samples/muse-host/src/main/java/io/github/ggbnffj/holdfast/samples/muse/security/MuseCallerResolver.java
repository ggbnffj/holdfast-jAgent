package io.github.ggbnffj.holdfast.samples.muse.security;

import cn.dev33.satoken.stp.StpUtil;
import io.github.ggbnffj.holdfast.web.CallerResolver;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.stereotype.Component;

/**
 * 用 Sa-Token 登录态解析调用者：从 satoken 请求头取令牌，再换成登录标识。
 *
 * 测试接缝说明：内核只拿调用者字符串，不感知令牌格式与校验方式。
 *
 * @author liushuo
 * @date 2026/12/07
 */
@Component
public class MuseCallerResolver implements CallerResolver {

    /** Sa-Token 的令牌请求头。 */
    private static final String TOKEN_HEADER = "satoken";

    /**
     * 解析调用者；没有令牌或令牌无效时返回空，由内核按匿名拒绝。
     *
     * @param request 当前请求
     * @return 调用者标识，匿名时为空
     */
    @Override
    public String resolve(HttpServletRequest request) {
        String token = request.getHeader(TOKEN_HEADER);
        if (token == null || token.isBlank()) {
            return null;
        }
        Object loginId = StpUtil.getLoginIdByToken(token);
        return loginId == null ? null : loginId.toString();
    }
}
