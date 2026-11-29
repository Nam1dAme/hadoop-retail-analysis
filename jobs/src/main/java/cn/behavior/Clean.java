package cn.behavior;

import java.io.*;
import java.util.*;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;

/**
 * J01 Map-only 清洗作业：校验原始 CSV 行并直接按日期分区写出事实与拒绝记录。
 *
 * <p>通过 MultipleOutputs 在 Map 端分目录写出，避免为了按日期分目录执行无意义的 shuffle。
 */
public final class Clean extends Mapper<LongWritable, Text, Text, Event> {
    private MultipleOutputs outputs;
    private String source;

    @Override
    protected void setup(Context c) {
        Event.init(c.getConfiguration());
        outputs = new MultipleOutputs(c);
        source = c.getConfiguration().get("behavior.source.sha256");
        if (source == null || !source.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("Missing source hash");
        }
    }

    @Override
    protected void map(LongWritable key, Text line, Context c) throws IOException, InterruptedException {
        c.getCounter("BEHAVIOR", "raw_rows").increment(1);
        try {
            Event e = Event.parse(line.getBytes(), line.getLength(), source, key.get());
            outputs.write("facts", new LongWritable(e.offset), e, "facts/date=" + e.partitionDate() + "/part");
            c.getCounter("BEHAVIOR", "accepted_rows").increment(1);
            c.getCounter("BEHAVIOR", e.scoped() ? "in_scope_rows" : "outside_rows").increment(1);
            if (e.scoped()) {
                c.getCounter("BEHAVIOR", "type_" + Event.TYPES[e.type]).increment(1);
                c.getCounter("DAILY", e.date()).increment(1);
            }
        } catch (Event.Invalid e) {
            // 原始字节可能包含非法 UTF-8，统一 Base64 编码后写入 rejected 目录以便审计
            String raw = Base64.getEncoder().encodeToString(Arrays.copyOf(line.getBytes(), line.getLength()));
            outputs.write("rejected", new Text(Long.toString(key.get())), new Text(e.reason + "\t" + raw), "rejected/part");
            c.getCounter("BEHAVIOR", "rejected_rows").increment(1);
            c.getCounter("REJECTIONS", e.reason).increment(1);
        }
    }

    @Override
    protected void cleanup(Context c) throws IOException, InterruptedException {
        outputs.close();
    }
}
