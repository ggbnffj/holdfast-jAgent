package io.github.ggbnffj.holdfast.web;

import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.webapp.WebTestApplication;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 基础路径可配置的契约：改掉 holdfast.web.base-path 后，端点只出现在新路径下。
 *
 * 测试接缝说明：与默认路径的用例使用不同的配置，让 Spring 为它建一个独立的上下文。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@SpringBootTest(classes = WebTestApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"holdfast.web.enabled=true", "holdfast.web.base-path=/custom"})
@Import(WebBasePathTest.HeaderCallerConfiguration.class)
class WebBasePathTest {

    private static final String CALLER_HEADER = "X-Caller";
    private static final String CALLER = "alice";
    private static final String AGENT = "assistant";
    private static final SessionId SESSION_ID = new SessionId("s1");

    @Autowired
    private TestRestTemplate rest;

    @MockBean
    private AgentClient client;

    private final AgentSession session = mock(AgentSession.class);

    @BeforeEach
    void setUp() {
        when(client.open(any(SessionSpec.class))).thenReturn(session);
        when(session.sessionId()).thenReturn(SESSION_ID);
        when(client.session(SESSION_ID)).thenReturn(new SessionRecord(SESSION_ID, AGENT, CALLER,
                Instant.parse("2026-12-06T00:00:00Z")));
    }

    @Test
    void shouldServeTheConfiguredBasePathOnly() {
        ResponseEntity<String> configured = exchange("/custom/sessions/s1");
        ResponseEntity<String> defaultPath = exchange("/agent/sessions/s1");

        assertThat(configured.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(defaultPath.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    private ResponseEntity<String> exchange(String path) {
        HttpHeaders headers = new HttpHeaders();
        headers.set(CALLER_HEADER, CALLER);
        return rest.exchange(path, HttpMethod.GET, new HttpEntity<>(headers), String.class);
    }

    /**
     * 用请求头模拟已经由宿主安全框架解析出的调用者。
     */
    @TestConfiguration
    static class HeaderCallerConfiguration {

        /**
         * 读请求头的调用者解析扩展点。
         *
         * @return 调用者解析
         */
        @Bean
        CallerResolver callerResolver() {
            return request -> request.getHeader(CALLER_HEADER);
        }
    }
}
