package org.pipelineframework.cli;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.regex.Matcher;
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
        List<Finding> findings;
        try {
            findings = scanAdjacentProject(workerArtifactOrProjectPath);
        } catch (UncheckedIOException | SecurityException ignored) {
            // Non-blocking diagnostic: never fail deploy or release prepare on I/O errors.
            return;
        }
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
        if (!Files.isDirectory(sourceDir, LinkOption.NOFOLLOW_LINKS)) {
            return List.of();
        }
        Path rootRealPath = resolveRealPathOrNull(normalizedRoot);
        if (rootRealPath != null) {
            Path sourceRealPath = resolveRealPathOrNull(sourceDir);
            if (sourceRealPath == null || !sourceRealPath.startsWith(rootRealPath)) {
                return List.of();
            }
        }
        List<Path> javaFiles = new ArrayList<>();
        try {
            Files.walkFileTree(sourceDir, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
                    if (javaFiles.size() >= MAX_FILES_TO_SCAN) {
                        return FileVisitResult.TERMINATE;
                    }
                    if (attrs.isSymbolicLink() || !isWithinProjectRoot(dir, normalizedRoot, rootRealPath)) {
                        return FileVisitResult.SKIP_SUBTREE;
                    }
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
                    if (javaFiles.size() >= MAX_FILES_TO_SCAN) {
                        return FileVisitResult.TERMINATE;
                    }
                    if (attrs.isSymbolicLink() || !attrs.isRegularFile()) {
                        return FileVisitResult.CONTINUE;
                    }
                    Path fileName = file.getFileName();
                    if (fileName == null || !fileName.toString().endsWith(".java")) {
                        return FileVisitResult.CONTINUE;
                    }
                    if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)
                        || !isWithinProjectRoot(file, normalizedRoot, rootRealPath)) {
                        return FileVisitResult.CONTINUE;
                    }
                    javaFiles.add(file);
                    return javaFiles.size() >= MAX_FILES_TO_SCAN
                        ? FileVisitResult.TERMINATE
                        : FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFileFailed(Path file, IOException exc) {
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult postVisitDirectory(Path dir, IOException exc) {
                    return javaFiles.size() >= MAX_FILES_TO_SCAN
                        ? FileVisitResult.TERMINATE
                        : FileVisitResult.CONTINUE;
                }
            });
        } catch (IOException | UncheckedIOException | SecurityException ignored) {
            // Non-blocking diagnostic: proceed with any files collected before the error.
        }
        javaFiles.sort(Comparator.naturalOrder());
        List<Finding> findings = new ArrayList<>();
        for (Path javaFile : javaFiles) {
            try {
                if (!Files.isRegularFile(javaFile, LinkOption.NOFOLLOW_LINKS)
                    || !isWithinProjectRoot(javaFile, normalizedRoot, rootRealPath)
                    || Files.size(javaFile) > MAX_FILE_BYTES) {
                    continue;
                }
                String source = Files.readString(javaFile, StandardCharsets.UTF_8);
                Path relative = normalizedRoot.relativize(javaFile);
                for (int line : findSystemGetenvLines(source)) {
                    findings.add(new Finding(relative, line));
                }
            } catch (IOException | UncheckedIOException | SecurityException ignored) {
                // Non-blocking diagnostic: skip unreadable files quietly.
            }
        }
        return List.copyOf(findings);
    }

    private static Path resolveRealPathOrNull(Path path) {
        try {
            return path.toRealPath();
        } catch (IOException | UnsupportedOperationException | SecurityException ignored) {
            return null;
        }
    }

    private static boolean isWithinProjectRoot(Path candidate, Path normalizedRoot, Path rootRealPath) {
        if (rootRealPath != null) {
            Path candidateRealPath = resolveRealPathOrNull(candidate);
            return candidateRealPath != null && candidateRealPath.startsWith(rootRealPath);
        }
        return candidate.toAbsolutePath().normalize().startsWith(normalizedRoot);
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
                && Files.isDirectory(current.resolve(Path.of("src", "main", "java")), LinkOption.NOFOLLOW_LINKS)) {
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
        Matcher matcher = SYSTEM_GETENV_PATTERN.matcher(stripped);
        int line = 1;
        int cursor = 0;
        while (matcher.find()) {
            int matchStart = matcher.start();
            while (cursor < matchStart) {
                if (stripped.charAt(cursor) == '\n') {
                    line++;
                }
                cursor++;
            }
            if (lines.isEmpty() || lines.get(lines.size() - 1) != line) {
                lines.add(line);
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
                    char ch = source.charAt(i);
                    if (ch == '\\' && i + 1 < len) {
                        out.append(source.charAt(i + 1) == '\n' ? " \n" : "  ");
                        i += 2;
                        continue;
                    }
                    if (ch == '"' && i + 2 < len
                        && source.charAt(i + 1) == '"' && source.charAt(i + 2) == '"') {
                        out.append("   ");
                        i += 3;
                        break;
                    }
                    out.append(ch == '\n' ? '\n' : ' ');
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
                        out.append(source.charAt(i + 1) == '\n' ? " \n" : "  ");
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
