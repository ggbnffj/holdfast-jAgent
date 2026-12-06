package io.github.ggbnffj.holdfast.port;

/**
 * 存储错误：执行存储适配器无法完成一次读写，或一次提交的结果未知。
 *
 * 职责说明：
 * 适配器把底层数据库错误统一换成这个异常，调用方只需处理一种运行时异常。提交途中断连这类结果未知的情况
 * 同样用它报告。内核把它当作致命错误：命中的运行立即停手、不再继续写，尽量释放执行权并以 STORAGE_FAILED 收尾；
 * 收尾也失败时留给租约过期后的接管路径。
 *
 * 约束说明：
 * 连接获取超时与锁等待超时由适配器先做有限重试，重试仍失败才升级成这个异常；内核自身不重试。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public class StorageException extends RuntimeException {

    /** 序列化版本号。 */
    private static final long serialVersionUID = 1L;

    /**
     * 用说明构造。
     *
     * @param message 说明
     */
    public StorageException(String message) {
        super(message);
    }

    /**
     * 用说明与底层原因构造。
     *
     * @param message 说明
     * @param cause   底层原因
     */
    public StorageException(String message, Throwable cause) {
        super(message, cause);
    }
}
