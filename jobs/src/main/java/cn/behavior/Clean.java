package cn.behavior;

import java.io.*;
import java.util.*;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;

/**
 * 原始 CSV 行为日志清洗任务（J01）。
 * <p>
 * Mapper 对每行输入执行严格解析与校验：合法记录按分区日期路由至 Reducer，
 * 非法记录将原始字节以 Base64 编码后旁路写入 {@code rejected} 输出并递增拒收计数器。
 */
public final class Clean extends Mapper<LongWritable, Text, Text, Event> {
    private MultipleOutputs outputs;
    private String source;

    @Override
    protected void setup(Context c) {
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
            c.write(new Text(e.partitionDate()), e);
            c.getCounter("BEHAVIOR", "accepted_rows").increment(1);
            c.getCounter("BEHAVIOR", e.scoped() ? "in_scope_rows" : "outside_rows").increment(1);
            if (e.scoped()) {
                c.getCounter("BEHAVIOR", "type_" + Event.TYPES[e.type]).increment(1);
                c.getCounter("DAILY", e.date()).increment(1);
            }
        } catch (Event.Invalid e) {
            // 使用 line.getLength() 截断底层复用缓冲区，避免编码历史残留字节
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

    /**
     * 清洗阶段 Reducer：按分区日期将合法 {@link Event} 写入 {@code facts/date=<date>/part} 序列文件。
     */
    public static final class Reduce extends Reducer<Text, Event, LongWritable, Event> {
        private MultipleOutputs outputs;

        @Override
        protected void setup(Context c) {
            outputs = new MultipleOutputs(c);
        }

        @Override
        protected void reduce(Text date, Iterable<Event> events, Context c)
                throws IOException, InterruptedException {
            String path = "facts/date=" + date.toString() + "/part";
            for (Event e : events) {
                outputs.write("facts", new LongWritable(e.offset), e, path);
            }
        }

        @Override
        protected void cleanup(Context c) throws IOException, InterruptedException {
            outputs.close();
        }
    }
}
