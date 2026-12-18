package com.voice.websocket;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.core.importer.Location;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

/**
 * 本仓库不能依赖客户端或后台的类型。
 */
@AnalyzeClasses(packages = "com.voice.websocket", importOptions = WebSocketArchitectureTest.MainClassesOnly.class)
class WebSocketArchitectureTest {

    /** WebSocket 只调 Core，不引用 App 或 Admin。 */
    @ArchTest
    static final ArchRule websocketDoesNotDependOnAppOrAdmin = noClasses()
            .should()
            .dependOnClassesThat()
            .resideInAnyPackage("com.voice.app..", "com.voice.admin..");

    /**
     * 只分析当前模块编译出的主类。
     */
    public static final class MainClassesOnly implements ImportOption {
        @Override
        public boolean includes(Location location) {
            return location.asURI().toString().contains("/target/classes/");
        }
    }
}
