package io.github.ggbnffj.holdfast.port;

import java.util.Objects;

/**
 * 模型调用失败的异常：带一个错误类别，是模型端口报告失败的唯一方式。
 *
 * 职责说明：
 * 适配器把供应商的错误映射成某个类别后，用这个异常终止流。内核只按类别处置，不解读供应商的报文。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public class ModelException extends RuntimeException {

    /** 序列化版本号。 */
    private static final long serialVersionUID = 1L;

    /** 这一次失败归属的错误类别。 */
    private final ModelErrorCategory category;

    /**
     * 用错误类别与说明构造。
     *
     * @param category 错误类别
     * @param message  说明
     */
    public ModelException(ModelErrorCategory category, String message) {
        super(message);
        this.category = Objects.requireNonNull(category, "错误类别不能为空");
    }

    /**
     * 用错误类别、说明与底层原因构造。
     *
     * @param category 错误类别
     * @param message  说明
     * @param cause    底层原因
     */
    public ModelException(ModelErrorCategory category, String message, Throwable cause) {
        super(message, cause);
        this.category = Objects.requireNonNull(category, "错误类别不能为空");
    }

    /**
     * 这一次失败归属的错误类别。
     *
     * @return 错误类别
     */
    public ModelErrorCategory category() {
        return category;
    }
}
