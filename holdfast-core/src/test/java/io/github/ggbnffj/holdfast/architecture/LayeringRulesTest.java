package io.github.ggbnffj.holdfast.architecture;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.lang.ArchRule;
import com.tngtech.archunit.lang.EvaluationResult;
import io.github.ggbnffj.holdfast.architecture.fixtures.contract.SampleContract;
import io.github.ggbnffj.holdfast.architecture.fixtures.internal.context.SampleContext;
import io.github.ggbnffj.holdfast.architecture.fixtures.internal.orchestration.SampleOrchestration;
import io.github.ggbnffj.holdfast.architecture.fixtures.internal.port.SamplePort;
import io.github.ggbnffj.holdfast.architecture.fixtures.internal.runtime.SampleRuntime;
import io.github.ggbnffj.holdfast.architecture.fixtures.internal.state.SampleState;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 内核包分层方向的边界测试。
 *
 * 测试接缝说明：
 * 对真实内核的 main 编译产物执行 LayeringRules 的四条规则。规则本身另用 fixtures 包里的样例自检：
 * 故意违规的样例必须被对应的规则报出来，合规的样例必须放行。这样即使内核暂时只有 package-info，
 * 规则也不会因为包名写错或者空转而形同虚设。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class LayeringRulesTest {

    private static final String KERNEL_PACKAGE = "io.github.ggbnffj.holdfast";
    private static final String INTERNAL_ROOT = KERNEL_PACKAGE + ".internal";
    private static final String PORT_PACKAGE = KERNEL_PACKAGE + ".port";
    private static final String FIXTURE_PACKAGE = KERNEL_PACKAGE + ".architecture.fixtures";
    private static final String FIXTURE_INTERNAL_ROOT = FIXTURE_PACKAGE + ".internal";
    private static final String FIXTURE_PORT_PACKAGE = FIXTURE_PACKAGE + ".contract.port";

    private static final JavaClasses KERNEL_CLASSES = new ClassFileImporter()
            .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
            .importPackages(KERNEL_PACKAGE);

    private static final JavaClasses FIXTURE_CLASSES = new ClassFileImporter().importPackages(FIXTURE_PACKAGE);

    /** 只向下访问的样例，任何一条规则都不应把它们报出来。 */
    private static final JavaClasses COMPLIANT_FIXTURE_CLASSES = new ClassFileImporter().importClasses(
            SampleRuntime.class,
            SampleOrchestration.class,
            SampleContext.class,
            SampleState.class,
            SamplePort.class,
            SampleContract.class);

    @Test
    void internalLayersShouldOnlyDependDownward() {
        LayeringRules.dependencyDirection(INTERNAL_ROOT).check(KERNEL_CLASSES);
    }

    @Test
    void internalClassesShouldBelongToALayer() {
        LayeringRules.internalClassesBelongToALayer(INTERNAL_ROOT).check(KERNEL_CLASSES);
    }

    @Test
    void contractsShouldNotDependOnInternals() {
        LayeringRules.contractsDoNotDependOnInternals(INTERNAL_ROOT).check(KERNEL_CLASSES);
    }

    @Test
    void portContractsShouldBeALeaf() {
        LayeringRules.portContractsAreALeaf(PORT_PACKAGE).check(KERNEL_CLASSES);
    }

    @Test
    void dependencyDirectionShouldFlagUpwardAndLateralAccess() {
        EvaluationResult result = evaluate(LayeringRules.dependencyDirection(FIXTURE_INTERNAL_ROOT));
        assertThat(result.hasViolation()).isTrue();
        String report = result.getFailureReport().toString();
        assertThat(report).contains("UpwardReference").contains("SampleOrchestration");
        assertThat(report).contains("LateralReference").contains("SampleContext");
    }

    @Test
    void dependencyDirectionShouldAcceptDownwardAccess() {
        assertThat(failureReportOf(LayeringRules.dependencyDirection(FIXTURE_INTERNAL_ROOT), COMPLIANT_FIXTURE_CLASSES))
                .isEmpty();
    }

    @Test
    void layerMembershipShouldFlagAPackageOutsideTheLayerDiagram() {
        EvaluationResult result = evaluate(LayeringRules.internalClassesBelongToALayer(FIXTURE_INTERNAL_ROOT));
        assertThat(result.hasViolation()).isTrue();
        assertThat(result.getFailureReport().toString()).contains("RogueLayer");
        assertThat(failureReportOf(LayeringRules.internalClassesBelongToALayer(FIXTURE_INTERNAL_ROOT),
                COMPLIANT_FIXTURE_CLASSES)).isEmpty();
    }

    @Test
    void contractRuleShouldFlagAPublicTypeDependingOnInternals() {
        EvaluationResult result = evaluate(LayeringRules.contractsDoNotDependOnInternals(FIXTURE_INTERNAL_ROOT));
        assertThat(result.hasViolation()).isTrue();
        assertThat(result.getFailureReport().toString()).contains("PublicLeak").contains("SampleState");
        assertThat(failureReportOf(LayeringRules.contractsDoNotDependOnInternals(FIXTURE_INTERNAL_ROOT),
                COMPLIANT_FIXTURE_CLASSES)).isEmpty();
    }

    @Test
    void portRuleShouldFlagAPortDependingOnAnotherPackage() {
        EvaluationResult result = evaluate(LayeringRules.portContractsAreALeaf(FIXTURE_PORT_PACKAGE));
        assertThat(result.hasViolation()).isTrue();
        assertThat(result.getFailureReport().toString()).contains("LeakyPort").contains("PublicLeak");
    }

    private EvaluationResult evaluate(ArchRule rule) {
        return rule.evaluate(FIXTURE_CLASSES);
    }

    private String failureReportOf(ArchRule rule, JavaClasses classes) {
        return String.join("\n", rule.evaluate(classes).getFailureReport().getDetails());
    }
}
