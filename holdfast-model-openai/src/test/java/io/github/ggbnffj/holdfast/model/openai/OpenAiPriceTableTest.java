package io.github.ggbnffj.holdfast.model.openai;

import io.github.ggbnffj.holdfast.port.ModelPriceTable;
import io.github.ggbnffj.holdfast.port.Usage;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * OpenAI 兼容渠道单价表的规则测试：按百万 token 单价折算、未知渠道为零、非法价格被拒绝。
 *
 * @author liushuo
 * @date 2026/12/06
 */
class OpenAiPriceTableTest {

    private static final String CHANNEL = "default";

    @Test
    void shouldComputeCostFromPerMillionPrices() {
        OpenAiPriceTable table = OpenAiPriceTable.builder().price(CHANNEL, 2.5, 10.0).build();

        long cost = table.costMicros(CHANNEL, new Usage(1000, 500));

        assertThat(cost).isEqualTo(7500L);
    }

    @Test
    void shouldReturnZeroForAnUnknownChannel() {
        OpenAiPriceTable table = OpenAiPriceTable.builder().price(CHANNEL, 1.0, 2.0).build();

        assertThat(table.costMicros("other", new Usage(1000, 1000))).isZero();
    }

    @Test
    void shouldRoundToNearestMicroUnit() {
        OpenAiPriceTable table = OpenAiPriceTable.builder().price(CHANNEL, 0.001, 0.0).build();

        assertThat(table.costMicros(CHANNEL, new Usage(1500, 0))).isEqualTo(2L);
    }

    @Test
    void shouldBeUsableAsThePort() {
        ModelPriceTable table = OpenAiPriceTable.builder().price(CHANNEL, 1.0, 1.0).build();

        assertThat(table.costMicros(CHANNEL, new Usage(1, 1))).isEqualTo(2L);
    }

    @Test
    void shouldRejectInvalidPrices() {
        assertThatThrownBy(() -> OpenAiPriceTable.builder().price("", 1.0, 1.0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OpenAiPriceTable.builder().price(CHANNEL, -1.0, 0.0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OpenAiPriceTable.builder().price(CHANNEL, Double.NaN, 0.0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OpenAiPriceTable.builder().price(CHANNEL, 0.0, Double.POSITIVE_INFINITY))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
