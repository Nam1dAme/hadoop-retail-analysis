package cn.behavior;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.util.*;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;

/**
 * 建模样本构建任务（J05）与训练集数值特征标准化矩估计任务（J06）。
 * <p>
 * 按 7 个时间切点（4 个 TRAIN、1 个 VALIDATION、1 个 TEST、1 个 FORECAST）为每位用户流式构建
 * 48 小时历史窗口特征、定长 128 步事件序列及未来 24 小时购买标签。
 */
public final class Samples {
    private static final ObjectMapper JSON = new ObjectMapper();
    // 1 小时、24 小时、48 小时三个回看窗口（秒）
    private static final long[] WINDOWS = {3600L, 86400L, 172800L};
    private static final ThreadLocal<MessageDigest> SHA256 = ThreadLocal.withInitial(() -> {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    });

    /** 各切点相对分析窗口起始日的天数偏移。 */
    public static final int[] DAYS = {2, 3, 4, 5, 6, 7, 9};

    /** 与 {@link #DAYS} 一一对应的数据集划分名称。 */
    public static final String[] SPLITS = {"TRAIN", "TRAIN", "TRAIN", "TRAIN", "VALIDATION", "TEST", "FORECAST"};

    /**
     * 单个时间切点的有界流式状态机，仅保留最近 128 条历史事件与完整窗口统计量。
     */
    static final class State {
        final long anchor;
        final long[] counts = new long[12];
        long activeHours;
        long last;
        long history;
        boolean label;
        final ArrayDeque<Event> sequence = new ArrayDeque<>();

        State(long a) {
            anchor = a;
        }

        /**
         * 接收按时间有序到达的用户事件，更新 48 小时回看特征与未来 24 小时购买标签。
         */
        void accept(Event e) {
            if (e.ts >= anchor - 172800 && e.ts < anchor) {
                history = Math.addExact(history, 1);
                last = e.ts;
                activeHours |= 1L << ((e.ts - (anchor - 172800)) / 3600);
                for (int j = 0; j < 3; j++) {
                    if (e.ts >= anchor - WINDOWS[j]) {
                        counts[j * 4 + e.type] = Math.addExact(counts[j * 4 + e.type], 1);
                    }
                }
                if (sequence.size() == 128) {
                    sequence.removeFirst();
                }
                sequence.addLast(new Event(e));
            }
            if (e.ts >= anchor && e.ts < anchor + 86400 && e.type == 1) {
                label = true;
            }
        }

        /**
         * 将当前切点状态序列化为模型训练与导出所需的 JSON 对象（序列不足 128 步时以 0 尾部填充）。
         */
        ObjectNode output(String user, int i, boolean seen) {
            ObjectNode n = JSON.createObjectNode();
            n.put("sample_key", hex(user + "|" + anchor));
            n.put("user_id", user);
            n.put("as_of", anchor);
            n.put("split", SPLITS[i]);
            n.put("length", sequence.size());
            // 索引 6 对应 FORECAST 切点，无未来标签，约定置为 -1
            n.put("label", i == 6 ? -1 : (label ? 1 : 0));
            n.put("cohort", seen ? "SEEN_TRAIN" : "UNSEEN_TRAIN");
            n.put("history_event_count", history);
            ArrayNode numeric = n.putArray("numeric");
            for (long count : counts) {
                numeric.add(Math.log1p(count));
            }
            numeric.add(Math.log1p(anchor - last));
            numeric.add(Math.log1p(Long.bitCount(activeHours)));
            ArrayNode cats = n.putArray("category");
            ArrayNode types = n.putArray("behavior");
            ArrayNode hours = n.putArray("hour");
            ArrayNode gaps = n.putArray("gap");
            long previous = 0;
            for (Event e : sequence) {
                cats.add(Profile.bucket(e.category));
                types.add(e.type + 1);
                hours.add(e.hour() + 1);
                gaps.add(previous == 0 ? 0 : Math.log1p(Math.min(172800, e.ts - previous)) / Math.log1p(172800));
                previous = e.ts;
            }
            for (int j = sequence.size(); j < 128; j++) {
                cats.add(0);
                types.add(0);
                hours.add(0);
                gaps.add(0);
            }
            return n;
        }
    }

    /** 计算输入字符串的 UTF-8 SHA-256 小写十六进制摘要，用作确定性 {@code sample_key}。 */
    public static String hex(String s) {
        MessageDigest md = SHA256.get();
        md.reset();
        byte[] b = md.digest(s.getBytes(StandardCharsets.UTF_8));
        StringBuilder out = new StringBuilder(b.length * 2);
        for (byte v : b) {
            out.append(Character.forDigit((v >>> 4) & 15, 16));
            out.append(Character.forDigit(v & 15, 16));
        }
        return out.toString();
    }

    /**
     * 样本生成 Reducer（J05）：单遍扫描每位用户的有序事件流，输出所有存在历史记录的切点样本。
     */
    public static class Reduce extends Reducer<SortKey, Event, Text, Text> {
        @Override
        protected void reduce(SortKey key, Iterable<Event> values, Context c)
                throws IOException, InterruptedException {
            State[] states = new State[7];
            for (int i = 0; i < 7; i++) {
                states[i] = new State(Event.START + DAYS[i] * 86400L);
            }
            for (Event e : values) {
                for (State s : states) {
                    s.accept(e);
                }
            }
            boolean seen = false;
            for (int i = 0; i < 4; i++) {
                if (states[i].history > 0) {
                    seen = true;
                }
            }
            String user = key.group.toString();
            for (int i = 0; i < 7; i++) {
                if (states[i].history > 0) {
                    ObjectNode n = states[i].output(user, i, seen);
                    c.write(new Text(n.get("sample_key").asText()), new Text(n.toString()));
                    c.getCounter("SAMPLES", SPLITS[i]).increment(1);
                    c.getCounter("LABELS", SPLITS[i] + "_" + n.get("label").asInt()).increment(1);
                    if (states[i].history > 128) {
                        c.getCounter("TRUNCATED", SPLITS[i]).increment(1);
                    }
                }
            }
        }
    }

    /**
     * 14 维数值特征在线矩统计器。
     * <p>
     * 保留 {@code sum}/{@code squares} 供审计，同时使用 Welford/Chan 并行算法避免常量特征的相消误差。
     */
    static final class Moments {
        long count;
        final double[] sum = new double[14];
        final double[] squares = new double[14];
        final double[] mean = new double[14];
        final double[] m2 = new double[14];

        void add(double[] x) {
            count = Math.addExact(count, 1);
            for (int i = 0; i < 14; i++) {
                sum[i] += x[i];
                squares[i] += x[i] * x[i];
                double delta = x[i] - mean[i];
                mean[i] += delta / count;
                m2[i] += delta * (x[i] - mean[i]);
            }
        }

        void merge(JsonNode n) {
            long other = n.get("count").asLong();
            if (other == 0) {
                return;
            }
            long total = Math.addExact(count, other);
            for (int i = 0; i < 14; i++) {
                double delta = n.get("mean").get(i).asDouble() - mean[i];
                m2[i] += n.get("m2").get(i).asDouble() + delta * delta * ((double) count * other / total);
                mean[i] += delta * ((double) other / total);
                sum[i] += n.get("sum").get(i).asDouble();
                squares[i] += n.get("squares").get(i).asDouble();
            }
            count = total;
        }

        ObjectNode json() {
            ObjectNode n = JSON.createObjectNode();
            n.put("count", count);
            ArrayNode a = n.putArray("sum");
            ArrayNode b = n.putArray("squares");
            ArrayNode c = n.putArray("mean");
            ArrayNode d = n.putArray("m2");
            for (int i = 0; i < 14; i++) {
                a.add(sum[i]);
                b.add(squares[i]);
                c.add(mean[i]);
                d.add(m2[i]);
            }
            return n;
        }
    }

    /**
     * 训练集矩估计 Mapper（J06）：仅统计 {@code TRAIN} 划分样本的 14 维数值特征局部矩并在 {@code cleanup} 输出。
     */
    public static class MomentMap extends Mapper<Text, Text, Text, Text> {
        private final Moments moments = new Moments();

        @Override
        protected void map(Text k, Text value, Context c) throws IOException {
            JsonNode n = JSON.readTree(value.toString());
            if (!n.get("split").asText().equals("TRAIN")) {
                return;
            }
            double[] x = new double[14];
            for (int i = 0; i < 14; i++) {
                x[i] = n.get("numeric").get(i).asDouble();
            }
            moments.add(x);
        }

        @Override
        protected void cleanup(Context c) throws IOException, InterruptedException {
            c.write(new Text("moments"), new Text(moments.json().toString()));
        }
    }

    /**
     * 训练集矩估计 Reducer（J06）：合并各分片局部矩并输出均值与标准差（方差为 0 时标准差回退为 1 防止除零）。
     */
    public static class MomentReduce extends Reducer<Text, Text, Text, Text> {
        @Override
        protected void reduce(Text k, Iterable<Text> values, Context c)
                throws IOException, InterruptedException {
            Moments moments = new Moments();
            for (Text value : values) {
                moments.merge(JSON.readTree(value.toString()));
            }
            if (moments.count == 0) {
                throw new IOException("No TRAIN samples");
            }
            ObjectNode n = JSON.createObjectNode();
            n.put("count", moments.count);
            ArrayNode mean = n.putArray("mean");
            ArrayNode std = n.putArray("std");
            for (int i = 0; i < 14; i++) {
                double v = Math.max(0, moments.m2[i] / moments.count);
                mean.add(moments.mean[i]);
                std.add(v == 0 ? 1 : Math.sqrt(v));
            }
            c.write(k, new Text(n.toString()));
        }
    }
}
