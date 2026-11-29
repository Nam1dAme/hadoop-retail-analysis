package cn.behavior;

import java.io.*;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;

/**
 * 行为分析核心 MapReduce 作业集合（J03 / J04users / J04summary）。
 *
 * <p>包含事件立方体与实体日汇总（CubeMap/Sum/CubeReduce）、按用户时间序聚合（UserMap/UserReduce）
 * 以及区间与活跃度局部结果二次合并（PartialMap/PartialReduce）。
 */
public final class Analytics {

    /**
     * J03 Mapper：将窗口内事件展开为小时立方体（cube）及商品/类目日汇总（entity）计数记录。
     */
    public static class CubeMap extends Mapper<LongWritable, Event, Text, LongWritable> {
        private final LongWritable one = new LongWritable(1);

        @Override
        protected void setup(Context c) {
            Event.init(c.getConfiguration());
        }

        @Override
        protected void map(LongWritable k, Event e, Context c) throws IOException, InterruptedException {
            if (!e.scoped()) {
                return;
            }
            String d = e.date();
            String t = Event.TYPES[e.type];
            c.write(new Text("cube\t" + d + "\t" + e.hour() + "\t" + t), one);
            c.write(new Text("entity\t" + d + "\tITEM\t" + e.item + "\t" + t), one);
            c.write(new Text("entity\t" + d + "\tCATEGORY\t" + e.category + "\t" + t), one);
            c.getCounter("ANALYTICS_INPUT", "rows").increment(1);
        }
    }

    /**
     * 通用计数 Combiner/Reducer：对相同键的 LongWritable 值进行防溢出求和。
     */
    public static class Sum extends Reducer<Text, LongWritable, Text, LongWritable> {
        @Override
        protected void reduce(Text k, Iterable<LongWritable> values, Context c)
                throws IOException, InterruptedException {
            long sum = 0;
            for (LongWritable v : values) {
                sum = Math.addExact(sum, v.get());
            }
            c.write(k, new LongWritable(sum));
        }
    }

    /**
     * J03 Reducer：汇总计数并按前缀分流写出至 event_cube 与 entity_daily 子目录。
     */
    public static class CubeReduce extends Reducer<Text, LongWritable, Text, LongWritable> {
        private MultipleOutputs<Text, LongWritable> out;

        @Override
        protected void setup(Context c) {
            out = new MultipleOutputs<>(c);
        }

        @Override
        protected void reduce(Text k, Iterable<LongWritable> values, Context c)
                throws IOException, InterruptedException {
            long sum = 0;
            for (LongWritable v : values) {
                sum = Math.addExact(sum, v.get());
            }
            String s = k.toString();
            int i = s.indexOf('\t');
            String kind = s.substring(0, i);
            // 剥离首段类型前缀，通过 MultipleOutputs 按类型写入对应子目录
            out.write(
                    "aggregates",
                    new Text(s.substring(i + 1)),
                    new LongWritable(sum),
                    (kind.equals("cube") ? "event_cube" : "entity_daily") + "/part");
            c.getCounter("ANALYTICS_TOTAL", kind).increment(sum);
        }

        @Override
        protected void cleanup(Context c) throws IOException, InterruptedException {
            out.close();
        }
    }

    /**
     * 用户级二次排序 Mapper（J04users / J05 共用）：按 (user, ts, source, offset) 发出窗口内事件。
     */
    public static class UserMap extends Mapper<LongWritable, Event, SortKey, Event> {
        @Override
        protected void setup(Context c) {
            Event.init(c.getConfiguration());
        }

        @Override
        protected void map(LongWritable k, Event e, Context c) throws IOException, InterruptedException {
            if (e.scoped()) {
                c.write(new SortKey(e.user, e.ts, e.source, e.offset), e);
            }
        }
    }

    /**
     * J04users Reducer：按用户统计每日行为、活跃位图，并在内存累计区间汇总与留存局部值，于 cleanup 输出。
     */
    public static class UserReduce extends Reducer<SortKey, Event, Text, Text> {
        private MultipleOutputs<Text, Text> out;
        // range 按 [a, b) 区间展平存储：[0] 活跃用户、[1] PV 用户、[2] PV 且购买用户、[3] 总事件数
        private long[][] range;
        // activity 按天存储：[0] 日活用户、[1] 窗口内首日活跃用户、[2] 次日留存用户
        private long[][] activity;

        @Override
        protected void setup(Context c) {
            out = new MultipleOutputs<>(c);
            Event.init(c.getConfiguration());
            int days = Event.DAYS;
            range = new long[days * (days + 1) / 2][4];
            activity = new long[days][3];
        }

        private void write(String dataset, String key, String value) throws IOException, InterruptedException {
            out.write("users", new Text(key), new Text(value), dataset + "/part");
        }

        @Override
        protected void reduce(SortKey key, Iterable<Event> values, Context c)
                throws IOException, InterruptedException {
            int days = Event.DAYS;
            String user = key.group.toString();
            long[][] counts = new long[days][4];
            long[] first = new long[days];
            long[] last = new long[days];
            long[] hours = new long[days];
            // 位图第 d 位表示用户在第 d 天是否活跃 / 有 pv / 有 buy
            int active = 0;
            int pv = 0;
            int buy = 0;

            for (Event e : values) {
                int d = e.day();
                counts[d][e.type] = Math.addExact(counts[d][e.type], 1);
                if (first[d] == 0) {
                    first[d] = e.ts;
                }
                last[d] = e.ts;
                hours[d] |= 1L << e.hour();
                active |= 1 << d;
                if (e.type == 0) {
                    pv |= 1 << d;
                }
                if (e.type == 1) {
                    buy |= 1 << d;
                }
            }

            c.getCounter("USER_ANALYTICS", "users").increment(1);
            for (int d = 0; d < days; d++) {
                if ((active & (1 << d)) != 0) {
                    String date = Event.dateOf(d);
                    write(
                            "user_daily",
                            user + "\t" + date,
                            counts[d][0] + "\t" + counts[d][1] + "\t" + counts[d][2] + "\t" + counts[d][3]
                                    + "\t" + first[d] + "\t" + last[d] + "\t" + Long.bitCount(hours[d]));
                    activity[d][0]++;
                    if (Integer.numberOfTrailingZeros(active) == d) {
                        activity[d][1]++;
                    }
                    if (d < days - 1 && (active & (1 << (d + 1))) != 0) {
                        activity[d][2]++;
                    }
                }
            }

            write("user_masks", user, active + "\t" + pv + "\t" + buy);

            int r = 0;
            for (int a = 0; a < days; a++) {
                for (int b = a + 1; b <= days; b++) {
                    // 构造覆盖 [a, b) 天的位掩码
                    int mask = ((1 << b) - 1) ^ ((1 << a) - 1);
                    long[] v = range[r++];
                    if ((active & mask) != 0) {
                        v[0]++;
                    }
                    if ((pv & mask) != 0) {
                        v[1]++;
                    }
                    if ((pv & mask) != 0 && (buy & mask) != 0) {
                        v[2]++;
                    }
                    for (int d = a; d < b; d++) {
                        for (long n : counts[d]) {
                            v[3] = Math.addExact(v[3], n);
                        }
                    }
                }
            }
        }

        @Override
        protected void cleanup(Context c) throws IOException, InterruptedException {
            int days = Event.DAYS;
            int r = 0;
            for (int a = 0; a < days; a++) {
                for (int b = a + 1; b <= days; b++) {
                    long[] v = range[r++];
                    write(
                            "partials",
                            "R\t" + Event.dateOf(a) + "\t" + Event.dateOf(b),
                            v[0] + "\t" + v[1] + "\t" + v[2] + "\t" + v[3]);
                }
            }
            for (int d = 0; d < days; d++) {
                // 窗口最后一天没有次日观测，次日留存固定标记为 -1
                write(
                        "partials",
                        "A\t" + Event.dateOf(d),
                        activity[d][0] + "\t" + activity[d][1] + "\t" + (d == days - 1 ? -1 : activity[d][2]));
            }
            out.close();
        }
    }

    /**
     * J04summary Mapper：透传各 Reducer 产出的 partials 局部汇总记录。
     */
    public static class PartialMap extends Mapper<Text, Text, Text, Text> {
        @Override
        protected void map(Text k, Text v, Context c) throws IOException, InterruptedException {
            c.write(k, v);
        }
    }

    /**
     * J04summary Reducer：合并各分片的区间统计（R）与日活跃/留存统计（A），分流写出最终汇总表。
     */
    public static class PartialReduce extends Reducer<Text, Text, Text, Text> {
        private MultipleOutputs<Text, Text> out;

        @Override
        protected void setup(Context c) {
            out = new MultipleOutputs<>(c);
            Event.init(c.getConfiguration());
        }

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context c) throws IOException, InterruptedException {
            String k = key.toString();
            boolean last = k.equals("A\t" + Event.lastDate());
            long[] sum = new long[k.startsWith("R") ? 4 : 3];
            for (Text value : values) {
                String[] a = value.toString().split("\t");
                for (int i = 0; i < sum.length; i++) {
                    if (!(last && i == 2)) {
                        sum[i] = Math.addExact(sum[i], Long.parseLong(a[i]));
                    }
                }
            }
            if (last) {
                sum[2] = -1;
            }
            StringBuilder s = new StringBuilder();
            for (long n : sum) {
                if (s.length() > 0) {
                    s.append('\t');
                }
                s.append(n);
            }
            out.write(
                    "summary",
                    new Text(k.substring(2)),
                    new Text(s.toString()),
                    (k.startsWith("R") ? "range_summary" : "activity_daily") + "/part");
        }

        @Override
        protected void cleanup(Context c) throws IOException, InterruptedException {
            out.close();
        }
    }
}
