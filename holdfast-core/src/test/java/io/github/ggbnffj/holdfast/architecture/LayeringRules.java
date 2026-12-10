package io.github.ggbnffj.holdfast.architecture;

import com.tngtech.archunit.lang.ArchRule;

import java.util.List;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.library.Architectures.layeredArchitecture;

/**
 * 内核的包分层规则：把 README「内核内部」的分层图翻译成可执行的依赖方向。
 *
 * 职责说明：
 * 四条规则。依赖只自上而下：runtime 在最上，依次是 orchestration、context 与 governance、state、port，
 * 上层可以访问下层，下层不得访问上层，context 与 governance 互不访问。
 * internal 下的每个类都必须落在某一层里。公开的契约不依赖任何 internal 包。端口契约是最底层的叶子。
 *
 * 约束说明：
 * 规则以 internal 包的根为入参：对真实内核，它是 io.github.ggbnffj.holdfast.internal；
 * 对自检样例，它是样例自己的 internal 包。这样同一段规则代码既能守住真实内核，也能被样例验证。
 * 门面契约、端口契约等公开类型是各层共用的一套词汇，不在分层约束之内，它们受到的约束是不依赖 internal 包。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class LayeringRules {

    static final String LAYER_RUNTIME = "runtime";
    static final String LAYER_ORCHESTRATION = "orchestration";
    static final String LAYER_CONTEXT = "context";
    static final String LAYER_GOVERNANCE = "governance";
    static final String LAYER_SKILL = "skill";
    static final String LAYER_STATE = "state";
    static final String LAYER_PORT = "port";

    /** 七个内部层，自上而下。 */
    static final List<String> LAYERS = List.of(
            LAYER_RUNTIME,
            LAYER_ORCHESTRATION,
            LAYER_CONTEXT,
            LAYER_GOVERNANCE,
            LAYER_SKILL,
            LAYER_STATE,
            LAYER_PORT);

    /** 可以访问 context 与 governance 的层。两者互不列在对方的可访问名单里，所以互不访问。 */
    private static final String[] ABOVE_CROSS_CUTTING_LAYERS = {LAYER_RUNTIME, LAYER_ORCHESTRATION};

    /** 可以访问技能的层：运行、编排与上下文。 */
    private static final String[] ABOVE_SKILL_LAYERS = {LAYER_RUNTIME, LAYER_ORCHESTRATION, LAYER_CONTEXT};

    /** 可以访问 state 的层。 */
    private static final String[] ABOVE_STATE_LAYERS = {
            LAYER_RUNTIME,
            LAYER_ORCHESTRATION,
            LAYER_CONTEXT,
            LAYER_GOVERNANCE};

    /** 可以访问 port 的层，即它上面的全部五层。 */
    private static final String[] ABOVE_PORT_LAYERS = {
            LAYER_RUNTIME,
            LAYER_ORCHESTRATION,
            LAYER_CONTEXT,
            LAYER_GOVERNANCE,
            LAYER_STATE};

    private static final String SUB_PACKAGES = "..";
    private static final String JDK_PACKAGES = "java..";

    private LayeringRules() {
    }

    /**
     * 依赖只自上而下。
     *
     * @param internalRoot internal 包的根
     * @return 分层规则
     */
    static ArchRule dependencyDirection(String internalRoot) {
        return layeredArchitecture().consideringAllDependencies()
                .layer(LAYER_RUNTIME).definedBy(layerPackage(internalRoot, LAYER_RUNTIME))
                .layer(LAYER_ORCHESTRATION).definedBy(layerPackage(internalRoot, LAYER_ORCHESTRATION))
                .layer(LAYER_CONTEXT).definedBy(layerPackage(internalRoot, LAYER_CONTEXT))
                .layer(LAYER_GOVERNANCE).definedBy(layerPackage(internalRoot, LAYER_GOVERNANCE))
                .layer(LAYER_SKILL).definedBy(layerPackage(internalRoot, LAYER_SKILL))
                .layer(LAYER_STATE).definedBy(layerPackage(internalRoot, LAYER_STATE))
                .layer(LAYER_PORT).definedBy(layerPackage(internalRoot, LAYER_PORT))
                .whereLayer(LAYER_RUNTIME).mayNotBeAccessedByAnyLayer()
                .whereLayer(LAYER_ORCHESTRATION).mayOnlyBeAccessedByLayers(LAYER_RUNTIME)
                .whereLayer(LAYER_CONTEXT).mayOnlyBeAccessedByLayers(ABOVE_CROSS_CUTTING_LAYERS)
                .whereLayer(LAYER_GOVERNANCE).mayOnlyBeAccessedByLayers(ABOVE_CROSS_CUTTING_LAYERS)
                .whereLayer(LAYER_SKILL).mayOnlyBeAccessedByLayers(ABOVE_SKILL_LAYERS)
                .whereLayer(LAYER_STATE).mayOnlyBeAccessedByLayers(ABOVE_STATE_LAYERS)
                .whereLayer(LAYER_PORT).mayOnlyBeAccessedByLayers(ABOVE_PORT_LAYERS)
                .allowEmptyShould(true);
    }

    /**
     * internal 下的每个类都落在六个内部层之一，不允许出现分层图之外的包。
     *
     * @param internalRoot internal 包的根
     * @return 包归属规则
     */
    static ArchRule internalClassesBelongToALayer(String internalRoot) {
        String[] layerPackages = LAYERS.stream()
                .map(layer -> layerPackage(internalRoot, layer))
                .toArray(String[]::new);
        return classes().that().resideInAPackage(internalRoot + SUB_PACKAGES)
                .should().resideInAnyPackage(layerPackages)
                .allowEmptyShould(true);
    }

    /**
     * 公开的契约不依赖任何 internal 包，宿主只依赖公开面就能使用内核。
     *
     * @param internalRoot internal 包的根
     * @return 依赖规则
     */
    static ArchRule contractsDoNotDependOnInternals(String internalRoot) {
        return noClasses().that().resideOutsideOfPackage(internalRoot + SUB_PACKAGES)
                .should().dependOnClassesThat().resideInAPackage(internalRoot + SUB_PACKAGES)
                .allowEmptyShould(true);
    }

    /**
     * 端口契约是叶子：只依赖 JDK 与它自己，不知道内核里谁在用它。
     *
     * @param portPackage 端口契约所在的包
     * @return 依赖规则
     */
    static ArchRule portContractsAreALeaf(String portPackage) {
        return classes().that().resideInAPackage(portPackage + SUB_PACKAGES)
                .should().onlyDependOnClassesThat().resideInAnyPackage(JDK_PACKAGES, portPackage + SUB_PACKAGES)
                .allowEmptyShould(true);
    }

    private static String layerPackage(String internalRoot, String layer) {
        return internalRoot + "." + layer + SUB_PACKAGES;
    }
}
