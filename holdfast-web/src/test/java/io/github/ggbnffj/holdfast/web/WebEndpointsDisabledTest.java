package io.github.ggbnffj.holdfast.web;

import io.github.ggbnffj.holdfast.webapp.WebTestApplication;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 内置端点默认关闭的契约：不配置开关时，任何端点都不注册。
 *
 * 测试接缝说明：跑在内嵌的 Servlet 容器上，直接请求默认基础路径，断言得到 404。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@SpringBootTest(classes = WebTestApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class WebEndpointsDisabledTest {

    @Autowired
    private TestRestTemplate rest;

    @Test
    void shouldNotRegisterAnyEndpointWhenDisabled() {
        ResponseEntity<String> sessions = rest.getForEntity("/agent/sessions/s1", String.class);
        ResponseEntity<String> events = rest.getForEntity("/agent/runs/r1/events", String.class);

        assertThat(sessions.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(events.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }
}
