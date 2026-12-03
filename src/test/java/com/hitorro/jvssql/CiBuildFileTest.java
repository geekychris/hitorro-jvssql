/*
 * Copyright (c) 2006-2025 Chris Collins
 */
package com.hitorro.jvssql;

import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The Jenkins pr-check build file must not write under $HOME (Jenkins shares
 * HOME across repositories) and must pass a checked-in settings file and a
 * repository-local cache to Maven.
 */
class CiBuildFileTest {

    private static final Path BUILD_FILE = Path.of("cloudstack.build.yaml");

    @Test
    void buildFileDoesNotTouchHome() throws Exception {
        assertThat(Files.readString(BUILD_FILE)).doesNotContain("HOME");
    }

    @Test
    void mavenUsesCommittedSettingsAndLocalRepo() throws Exception {
        String build = Files.readString(BUILD_FILE);
        assertThat(Path.of(".mvn/ci-settings.xml")).exists();
        assertThat(build).contains("-s .mvn/ci-settings.xml");
        assertThat(build).contains("-Dmaven.repo.local=\"$PWD/.mvn-repo\"");
    }
}
