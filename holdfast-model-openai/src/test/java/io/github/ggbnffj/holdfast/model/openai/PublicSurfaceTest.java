package io.github.ggbnffj.holdfast.model.openai;

import io.github.ggbnffj.holdfast.architecture.AbstractPublicSurfaceTest;

/**
 * holdfast-model-openai 的公开面边界测试。
 *
 * 测试接缝说明：
 * 继承架构边界测试的基类，扫描本制品的编译产物。公开包指 io.github.ggbnffj.holdfast.model.openai，
 * 以及它下面不含 internal 片段的子包。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class PublicSurfaceTest extends AbstractPublicSurfaceTest {

    /**
     * 本制品的标识。
     *
     * @return holdfast-model-openai
     */
    @Override
    protected String moduleArtifactId() {
        return "holdfast-model-openai";
    }

    /**
     * 本制品的根包。
     *
     * @return io.github.ggbnffj.holdfast.model.openai
     */
    @Override
    protected String rootPackage() {
        return "io.github.ggbnffj.holdfast.model.openai";
    }
}
