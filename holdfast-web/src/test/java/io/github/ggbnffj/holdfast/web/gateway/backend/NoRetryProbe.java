package io.github.ggbnffj.holdfast.web.gateway.backend;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * 不重试探针：第一次返回 503，第二次返回 200，并记录后端实际被调用的次数。
 *
 * 测试接缝说明：经网关发出两次客户端请求。如果网关擅自重试，第一次客户端请求就会看到 200，
 * 后端计数也会多于客户端请求数；据此验证入口网关不对上游做自动重试。
 *
 * @author liushuo
 * @date 2026/12/07
 */
@RestController
public class NoRetryProbe {

    /** 后端被调用的次数。 */
    private final AtomicInteger calls = new AtomicInteger();

    /**
     * 第一次失败，之后成功。
     *
     * @return 第一次 503，之后 200
     */
    @GetMapping("/holdfast/no-retry-probe")
    public ResponseEntity<String> probe() {
        int call = calls.incrementAndGet();
        if (call == 1) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body("first");
        }
        return ResponseEntity.ok("call:" + call);
    }

    /**
     * 后端实际被调用的次数。
     *
     * @return 调用次数
     */
    public int calls() {
        return calls.get();
    }
}
