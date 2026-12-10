package io.github.ggbnffj.holdfast.springboot.internal;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ResumeCause;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Jackson 编解码器的条目兼容性：一期没有 cause 字段的续跑条目必须能读成接管。
 *
 * 测试接缝说明：直接用默认对象映射器构造编解码器，不启动 Spring。
 *
 * @author liushuo
 * @date 2026/12/08
 */
class JacksonJsonCodecTest {

    private final JacksonJsonCodec codec = new JacksonJsonCodec(new ObjectMapper());

    @Test
    void shouldMigrateALegacyRunResumedPayloadToTakeover() {
        EntryPayload.RunResumed legacy = codec.decode("{}", EntryPayload.RunResumed.class);

        assertThat(legacy.cause()).isEqualTo(ResumeCause.TAKEOVER);
    }

    @Test
    void shouldReadTheResumeCauseWhenItIsPresent() {
        EntryPayload.RunResumed signaled = codec.decode("{\"cause\":\"SIGNAL\"}",
                EntryPayload.RunResumed.class);

        assertThat(signaled.cause()).isEqualTo(ResumeCause.SIGNAL);
    }
}
