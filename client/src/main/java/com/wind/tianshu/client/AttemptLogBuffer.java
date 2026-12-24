package com.wind.tianshu.client;

import org.jspecify.annotations.NullMarked;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * 单次租约尝试在 Worker 侧的线程安全增量日志采集缓冲区。
 * 业务执行线程追加日志，心跳或终态回报线程通过 {@link #drain()} 取出增量，累计行数与字节预算跨批次保留。
 */
@NullMarked
final class AttemptLogBuffer {

    private static final int MAX_LINES = 1_000;
    private static final int MAX_BYTES = 65_536;
    private static final String TRUNCATED = "[TRUNCATED]";

    private final List<String> pending = new ArrayList<>();
    private int lineCount;
    private int byteCount;
    private boolean truncated;

    synchronized void append(String line) {
        if (truncated) {
            return;
        }
        // 给截断标记预留一行，超长消息不分配同等大小的编码数组。
        int remaining = MAX_BYTES - byteCount - TRUNCATED.length();
        int size = line.length() > remaining ? MAX_BYTES : line.getBytes(StandardCharsets.UTF_8).length;
        if (lineCount >= MAX_LINES - 1 || size > remaining) {
            pending.add(TRUNCATED);
            truncated = true;
            return;
        }
        pending.add(line);
        lineCount++;
        byteCount += size;
    }

    synchronized List<String> drain() {
        List<String> lines = List.copyOf(pending);
        pending.clear();
        return lines;
    }
}
