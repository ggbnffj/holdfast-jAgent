package io.github.ggbnffj.holdfast.samples.muse.security;

import cn.dev33.satoken.stp.StpUtil;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * 宿主登录接口：用 Sa-Token 发一个令牌，后续请求带 satoken 头访问 holdfast 端点。
 *
 * @author liushuo
 * @date 2026/12/07
 */
@RestController
public class MuseLoginController {

    /**
     * 以给定调用者登录。
     *
     * @param caller 调用者标识
     * @return 令牌与调用者
     */
    @PostMapping("/login")
    public Map<String, String> login(@RequestParam("caller") String caller) {
        StpUtil.login(caller);
        return Map.of("token", StpUtil.getTokenValue(), "caller", caller);
    }
}
