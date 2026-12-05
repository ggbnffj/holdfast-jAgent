package io.github.ggbnffj.holdfast;

import io.github.ggbnffj.holdfast.architecture.AbstractPublicSurfaceTest;

/**
 * 内核的公开面边界测试。
 *
 * 测试接缝说明：
 * 继承架构边界测试的基类，扫描 holdfast-core 的编译产物。公开包指 io.github.ggbnffj.holdfast，
 * 以及它下面不含 internal 片段的子包。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class PublicSurfaceTest extends AbstractPublicSurfaceTest {

    /**
     * 内核制品的标识。
     *
     * @return holdfast-core
     */
    @Override
    protected String moduleArtifactId() {
        return "holdfast-core";
    }

    /**
     * 内核的根包。
     *
     * @return io.github.ggbnffj.holdfast
     */
    @Override
    protected String rootPackage() {
        return "io.github.ggbnffj.holdfast";
    }
}
