package io.github.ggbnffj.holdfast.model.openai;

import io.github.ggbnffj.holdfast.port.ModelPriceTable;
import io.github.ggbnffj.holdfast.port.Usage;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * OpenAI 兼容渠道的单价表：按渠道配置每百万输入与输出 token 的价格，折算成成本。
 *
 * 职责说明：
 * 随模型适配器提供一个可配置的默认实现，宿主按合同价覆盖。价格是货币单位每百万 token，
 * 结果折算成货币的百万分之一：一千个输入 token 乘以每百万二点五的价格，就是二千五百个微单位。
 * 没有配置价格的渠道返回零。
 *
 * 约束说明：
 * 表在构建后不可变，可以被多个线程同时查询；价格不能为负数或非有限值。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class OpenAiPriceTable implements ModelPriceTable {

    /** 渠道名到价格的映射。 */
    private final Map<String, Price> prices;

    /**
     * 用渠道价格映射构造并冻结。
     *
     * @param prices 渠道名到价格的映射
     */
    private OpenAiPriceTable(Map<String, Price> prices) {
        this.prices = Map.copyOf(prices);
    }

    /**
     * 创建一个构建器。
     *
     * @return 构建器
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * 折算一次用量的成本。接口说明见单价表。
     *
     * @param channel 模型渠道名
     * @param usage   这次调用的用量
     * @return 成本，货币的百万分之一
     */
    @Override
    public long costMicros(String channel, Usage usage) {
        Objects.requireNonNull(channel, "渠道名不能为空");
        Objects.requireNonNull(usage, "用量不能为空");
        Price price = prices.get(channel);
        if (price == null) {
            return 0L;
        }
        double micros = usage.inputTokens() * price.inputPerMillionTokens()
                + usage.outputTokens() * price.outputPerMillionTokens();
        return Math.round(micros);
    }

    /**
     * 单价表的构建器。
     */
    public static final class Builder {

        /** 渠道名到价格的映射。 */
        private final Map<String, Price> prices = new HashMap<>();

        /**
         * 不允许外部实例化，构建器只能经单价表的静态工厂取得。
         */
        private Builder() {
        }

        /**
         * 给一个渠道配置价格。
         *
         * @param channel                 渠道名
         * @param inputPerMillionTokens   每百万输入 token 的价格
         * @param outputPerMillionTokens  每百万输出 token 的价格
         * @return 自身，便于链式调用
         * @throws IllegalArgumentException 渠道名为空白，或价格不是非负的有限值
         */
        public Builder price(String channel, double inputPerMillionTokens, double outputPerMillionTokens) {
            Objects.requireNonNull(channel, "渠道名不能为空");
            if (channel.isBlank()) {
                throw new IllegalArgumentException("渠道名不能为空白");
            }
            requirePrice(inputPerMillionTokens);
            requirePrice(outputPerMillionTokens);
            prices.put(channel, new Price(inputPerMillionTokens, outputPerMillionTokens));
            return this;
        }

        /**
         * 构建不可变的单价表。
         *
         * @return 单价表
         */
        public OpenAiPriceTable build() {
            return new OpenAiPriceTable(prices);
        }

        /**
         * 校验价格是非负的有限值。
         *
         * @param price 价格
         */
        private static void requirePrice(double price) {
            if (!Double.isFinite(price) || price < 0.0) {
                throw new IllegalArgumentException("价格必须是非负的有限值");
            }
        }
    }

    /**
     * 一个渠道的输入与输出单价。
     *
     * @param inputPerMillionTokens  每百万输入 token 的价格
     * @param outputPerMillionTokens 每百万输出 token 的价格
     */
    private record Price(double inputPerMillionTokens, double outputPerMillionTokens) {
    }
}
