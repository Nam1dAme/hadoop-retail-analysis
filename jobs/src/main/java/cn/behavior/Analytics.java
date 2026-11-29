package cn.behavior;

import java.io.*;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;

/**
 * 行为分析与用户聚合 MapReduce 任务集合，包含多维立方体统计、用户日粒度汇总及区间留存指标归并。
 */
public final class Analytics {

    /**
     * 多维立方体与实体日汇总 Mapper：将窗口内事件拆分为时间立方体、商品日指标和类目日指标三类键。
     */
    public static class CubeMap extends Mapper<LongWritable, Event, Text, LongWritable> {
        private final LongWritable one = new LongWritable(1);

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
     * 通用长整型求和 Combiner/Reducer，使用 {@link Math#addExact(long, long)} 防止计数溢出。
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
     * 立方体与实体日汇总 Reducer：按前缀路由到 {@code event_cube} 或 {@code entity_daily} 命名输出。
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
            out.write(
                    "aggregates",
                    new Text(s.substring(i + 1)),
                    new LongWritable(sum),
                    (kind.equals("cube") ? "event_cube" : "entity_daily") + "/part"
            );
            c.getCounter("ANALYTICS_TOTAL", kind).increment(sum);
        }

        @Override
        protected void cleanup(Context c) throws IOException, InterruptedException {
            out.close();
        }
    }

    /**
     * 用户级二次排序 Mapper：按用户分组并按时间戳、来源哈希与字节偏移排序，供用户分析和样本构建复用。
     */
    public static class UserMap extends Mapper<LongWritable, Event, SortKey, Event> {
        @Override
        protected void map(LongWritable k, Event e, Context c) throws IOException, InterruptedException {
            if (e.scoped()) {
                c.write(new SortKey(e.user, e.ts, e.source, e.offset), e);
            }
        }
    }

    /**
     * 用户行为日明细、位掩码及区间局部汇总 Reducer。
     * <p>
     * 9 天分析窗口共有 {@code 9 * 10 / 2 = 45} 个非空半开日期区间 {@code [a, b)}，
     * 在 Reducer 内存内累积局部区间统计与日活/首日新增/次日留存计数，并在 {@code cleanup} 阶段写出至 {@code partials}。
     */
    public static class UserReduce extends Reducer<SortKey, Event, Text, Text> {
        private MultipleOutputs<Text, Text> out;
        // range[r] 依次记录区间内活跃用户数、有浏览用户数、浏览且购买用户数及总事件数
        private final long[][] range = new long[45][4];
        // activity[d] 依次记录当日活跃用户数、窗口内首次活跃用户数及次日留存用户数
        private final long[][] activity = new long[9][3];

        @Override
        protected void setup(Context c) {
            out = new MultipleOutputs<>(c);
        }

        private void write(String dataset, String key, String value) throws IOException, InterruptedException {
            out.write("users", new Text(key), new Text(value), dataset + "/part");
        }

        @Override
        protected void reduce(SortKey key, Iterable<Event> values, Context c)
                throws IOException, InterruptedException {
            String user = key.group.toString();
            long[][] counts = new long[9][4];
            long[] first = new long[9];
            long[] last = new long[9];
            long[] hours = new long[9];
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
            for (int d = 0; d < 9; d++) {
                if ((active & (1 << d)) != 0) {
                    String date = java.time.LocalDate.of(2017, 11, 25).plusDays(d).toString();
                    write(
                            "user_daily",
                            user + "\t" + date,
                            counts[d][0] + "\t" + counts[d][1] + "\t" + counts[d][2] + "\t" + counts[d][3]
                                    + "\t" + first[d] + "\t" + last[d] + "\t" + Long.bitCount(hours[d])
                    );
                    activity[d][0]++;
                    // 最低位 1 所在的天即该用户在 9 天窗口内的首次活跃日
                    if (Integer.numberOfTrailingZeros(active) == d) {
                        activity[d][1]++;
                    }
                    if (d < 8 && (active & (1 << (d + 1))) != 0) {
                        activity[d][2]++;
                    }
                }
            }
            write("user_masks", user, active + "\t" + pv + "\t" + buy);
            int r = 0;
            for (int a = 0; a < 9; a++) {
                for (int b = a + 1; b <= 9; b++) {
                    // 构造覆盖半开区间 [a, b) 的日位掩码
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
            int r = 0;
            java.time.LocalDate start = java.time.LocalDate.of(2017, 11, 25);
            for (int a = 0; a < 9; a++) {
                for (int b = a + 1; b <= 9; b++) {
                    long[] v = range[r++];
                    write(
                            "partials",
                            "R\t" + start.plusDays(a) + "\t" + start.plusDays(b),
                            v[0] + "\t" + v[1] + "\t" + v[2] + "\t" + v[3]
                    );
                }
            }
            for (int d = 0; d < 9; d++) {
                // 窗口最后一天（d == 8）不存在次日留存，约定以 -1 表示
                write(
                        "partials",
                        "A\t" + start.plusDays(d),
                        activity[d][0] + "\t" + activity[d][1] + "\t" + (d == 8 ? -1 : activity[d][2])
                );
            }
            out.close();
        }
    }

    /**
     * 局部汇总透传 Mapper：将 {@code J04users} 输出的局部统计键值对原样送入最终归并阶段。
     */
    public static class PartialMap extends Mapper<Text, Text, Text, Text> {
        @Override
        protected void map(Text k, Text v, Context c) throws IOException, InterruptedException {
            c.write(k, v);
        }
    }

    /**
     * 局部汇总全局归并 Reducer：将各分片局部计数求和，并按前缀写入 {@code range_summary} 与 {@code activity_daily}。
     */
    public static class PartialReduce extends Reducer<Text, Text, Text, Text> {
        private MultipleOutputs<Text, Text> out;

        @Override
        protected void setup(Context c) {
            out = new MultipleOutputs<>(c);
        }

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context c)
                throws IOException, InterruptedException {
            String k = key.toString();
            boolean last = k.equals("A\t2017-12-03");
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
                    (k.startsWith("R") ? "range_summary" : "activity_daily") + "/part"
            );
        }

        @Override
        protected void cleanup(Context c) throws IOException, InterruptedException {
            out.close();
        }
    }
}
