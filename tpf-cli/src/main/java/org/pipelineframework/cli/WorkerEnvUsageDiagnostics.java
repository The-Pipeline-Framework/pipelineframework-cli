package org.pipelineframework.cli;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Non-blocking developer-experience check that flags {@code System.getenv(...)} calls in worker
 * Java sources so authors do not accidentally read RunTPF / hosted App Config &amp; Secrets from OS
 * environment variables instead of MicroProfile Config ({@code @ConfigProperty} /
 * {@code ConfigProvider.getConfig()}).
 */
final class WorkerEnvUsageDiagnostics {
    private static final Pattern SYSTEM_GETENV_PATTERN = Pattern.compile("\\bSystem\\s*\\.\\s*getenv\\s*\\(");
    private static final int MAX_FILES_TO_SCAN = 2_000;
    private static final long MAX_FILE_BYTES = 1_048_576L;
    private static final int MAX_REPORTED_FINDINGS = 20;

    record Finding(Path relativePath, int lineNumber) {}

    private WorkerEnvUsageDiagnostics() {}

    static void warnIfSystemGetenvUsed(Path workerArtifactOrProjectPath, PrintWriter err) {
        if (workerArtifactOrProjectPath == null || err == null) {
            return;
        }
        List<Finding> findings = scanAdjacentProject(workerArtifactOrProjectPath);
        if (findings.isEmpty()) {
            return;
        }
        err.println("Warning: Found System.getenv(...) in worker Java source:");
        int limit = Math.min(findings.size(), MAX_REPORTED_FINDINGS);
        for (int i = 0; i < limit; i++) {
            Finding finding = findings.get(i);
            err.printf("  - %s:%d%n", finding.relativePath().toString().replace('\\', '/'), finding.lineNumber());
        }
        if (findings.size() > limit) {
            err.printf("  - ... and %d more occurrence(s)%n", findings.size() - limit);
        }
        err.println("  RunTPF App Config & Secrets are loaded into MicroProfile Config, not OS environment variables.");
        err.println("  Use @ConfigProperty(name = \"KEY\") or ConfigProvider.getConfig().getValue(\"KEY\", String.class) instead of System.getenv(...).");
        err.flush();
    }

    static List<Finding> scanAdjacentProject(Path workerArtifactOrProjectPath) {
        Path projectRoot = locateProjectRoot(workerArtifactOrProjectPath);
        if (projectRoot == null) {
            return List.of();
        }
        return scanProjectRoot(projectRoot);
    }

    static List<Finding> scanProjectRoot(Path projectRoot) {
        if (projectRoot == null) {
            return List.of();
        }
        Path normalizedRoot = projectRoot.toAbsolutePath().normalize();
        Path sourceDir = normalizedRoot.resolve(Path.of("src", "main", "java"));
        if (!Files.isDirectory(sourceDir)) {
            return List.of();
        }
        List<Path> javaFiles = new ArrayList<>();
        try (var stream = Files.walk(sourceDir)) {
            stream.filter(Files::isRegularFile)
                .filter(path -> path.getFileName().toString().endsWith(".java"))
                .sorted(Comparator.naturalOrder())
                .limit(MAX_FILES_TO_SCAN)
                .forEach(javaFiles::add);
        } catch (IOException ignored) {
            return List.of();
        }
        List<Finding> findings = new ArrayList<>();
        for (Path javaFile : javaFiles) {
            try {
                if (Files.size(javaFile) > MAX_FILE_BYTES) {
                    continue;
                }
                String source = Files.readString(javaFile, StandardCharsets.UTF_8);
                Path relative = normalizedRoot.relativize(javaFile);
                for (int line : findSystemGetenvLines(source)) {
                    findings.add(new Finding(relative, line));
                }
            } catch (IOException ignored) {
                // Non-blocking diagnostic: skip unreadable files quietly.
            }
        }
        return List.copyOf(findings);
    }

    static Path locateProjectRoot(Path path) {
        if (path == null) {
            return null;
        }
        Path current = path.toAbsolutePath().normalize();
        if (Files.isRegularFile(current)) {
            current = current.getParent();
        }
        for (int depth = 0; depth < 4 && current != null; depth++) {
            if (Files.isRegularFile(current.resolve("pom.xml"))
                && Files.isDirectory(current.resolve(Path.of("src", "main", "java")))) {
                return current;
            }
            current = current.getParent();
        }
        return null;
    }

    static List<Integer> findSystemGetenvLines(String javaSource) {
        if (javaSource == null || javaSource.isEmpty() || !javaSource.contains("getenv")) {
            return List.of();
        }
        String stripped = stripCommentsAndStringLiterals(javaSource);
        List<Integer> lines = new ArrayList<>();
        String[] split = stripped.split("\n", -1);
        for (int i = 0; i < split.length; i++) {
            if (SYSTEM_GETENV_PATTERN.matcher(split[i]).find()) {
                lines.add(i + 1);
            }
        }
        return lines;
    }

    /** Replaces comments and string/char literal contents with spaces while preserving line numbers. */
    private static String stripCommentsAndStringLiterals(String source) {
        int len = source.length();
        StringBuilder out = new StringBuilder(len);
        int i = 0;
        while (i < len) {
            char c = source.charAt(i);
            char next = i + 1 < len ? source.charAt(i + 1) : '\0';
            if (c == '/' && next == '/') {
                out.append("  ");
                i += 2;
                while (i < len && source.charAt(i) != '\n') {
                    out.append(' ');
                    i++;
                }
            } else if (c == '/' && next == '*') {
                out.append("  ");
                i += 2;
                while (i < len) {
                    if (source.charAt(i) == '*' && i + 1 < len && source.charAt(i + 1) == '/') {
                        out.append("  ");
                        i += 2;
                        break;
                    }
                    out.append(source.charAt(i) == '\n' ? '\n' : ' ');
                    i++;
                }
            } else if (c == '"' && next == '"' && i + 2 < len && source.charAt(i + 2) == '"') {
                out.append("   ");
                i += 3;
                while (i < len) {
                    if (source.charAt(i) == '"' && i + 2 < len
                        && source.charAt(i + 1) == '"' && source.charAt(i + 2) == '"') {
                        out.append("   ");
                        i += 3;
                        break;
                    }
                    out.append(source.charAt(i) == '\n' ? '\n' : ' ');
                    i++;
                }
            } else if (c == '"') {
                out.append(' ');
                i++;
                while (i < len) {
                    char ch = source.charAt(i);
                    if (ch == '\\' && i + 1 < len) {
                        out.append(source.charAt(i + 1) == '\n' ? " \n" : "  ");
                        i += 2;
                        continue;
                    }
                    out.append(ch == '\n' ? '\n' : ' ');
                    i++;
                    if (ch == '"' || ch == '\n') {
                        break;
                    }
                }
            } else if (c == '\'') {
                out.append(' ');
                i++;
                while (i < len) {
                    char ch = source.charAt(i);
                    if (ch == '\\' && i + 1 < len) {
                        out.append("  ");
                        i += 2;
                        continue;
                    }
                    out.append(ch == '\n' ? '\n' : ' ');
                    i++;
                    if (ch == '\'' || ch == '\n') {
                        break;
                    }
                }
            } else {
                out.append(c);
                i++;
            }
        }
        return out.toString();
    }
}
