package com.github.gluhov.iotplatform.orchestrator;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

@AnalyzeClasses(packages = "com.github.gluhov.iotplatform.orchestrator",
        importOptions = ImportOption.DoNotIncludeTests.class)
class ArchitectureTest {
    private static final String ROOT = "com.github.gluhov.iotplatform.orchestrator";

    @ArchTest
    static final ArchRule domainDoesNotDependOnFrameworksOrEdges = noClasses()
            .that().resideInAPackage(ROOT + ".domain..")
            .should().dependOnClassesThat().resideInAnyPackage(
                    "org.springframework..", "org.axonframework..", "com.github.gluhov.iotplatform.eventservice..",
                    "com.github.gluhov.iotplatform.deviceservice..", "com.github.gluhov.iotplatform.router..",
                    "io.axoniq.axonserver..", ROOT + ".adapter..", ROOT + ".api..", ROOT + ".config..")
            .because("домен не зависит от инфраструктуры и транспортных контрактов");
}
