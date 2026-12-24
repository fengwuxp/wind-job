package com.wind.tianshu.server.domain;

import org.jspecify.annotations.NullMarked;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * 单次尝试的日志副本。超限保留完整行和末尾标记，此后不再追加。
 */
@NullMarked
public record AttemptLogs(List<String> lines) {

    private static final int MAX_LINES = 1000;
    private static final int MAX_BYTES = 65536;
    private static final String TRUNCATED = "[TRUNCATED]";

    public AttemptLogs {
        lines = List.copyOf(lines);
    }

    /**
     * 追加本次新到的日志，行数和 UTF-8 字节预算均包含截断标记。
     *
     * @param incoming 按产生顺序上传的增量
     * @return 受限副本，已截断则保留原副本
     */
    public AttemptLogs append(List<String> incoming) {
        if (incoming.isEmpty() || (!lines.isEmpty() && TRUNCATED.equals(lines.getLast()))) {
            return this;
        }
        List<String> merged = new ArrayList<>(lines);
        int bytes = lines.stream().mapToInt(AttemptLogs::bytes).sum();
        for (String line : incoming) {
            int length = bytes(line);
            if (merged.size() == MAX_LINES || length > MAX_BYTES - bytes) {
                while (merged.size() == MAX_LINES || bytes > MAX_BYTES - TRUNCATED.length()) {
                    bytes -= bytes(merged.removeLast());
                }
                merged.add(TRUNCATED);
                break;
            }
            merged.add(line);
            bytes += length;
        }
        return new AttemptLogs(merged);
    }

    private static int bytes(String line) {
        return line.getBytes(StandardCharsets.UTF_8).length;
    }
}
