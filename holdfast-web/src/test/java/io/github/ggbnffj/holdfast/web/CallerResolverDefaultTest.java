package io.github.ggbnffj.holdfast.web;

import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;

import java.security.Principal;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 默认调用者解析的契约：从 Servlet 请求主体取身份，匿名时返回空。
 *
 * 测试接缝说明：直接构造 Servlet 请求替身，不启动容器。
 *
 * @author liushuo
 * @date 2026/12/06
 */
class CallerResolverDefaultTest {

    private final CallerResolver resolver = new HoldfastWebAutoConfiguration().holdfastCallerResolver();

    @Test
    void shouldReadThePrincipalName() {
        MockHttpServletRequest request = new MockHttpServletRequest();
        Principal principal = () -> "alice";
        request.setUserPrincipal(principal);

        assertThat(resolver.resolve(request)).isEqualTo("alice");
    }

    @Test
    void shouldReportAnonymousWhenThereIsNoPrincipal() {
        assertThat(resolver.resolve(new MockHttpServletRequest())).isNull();
    }
}
