package cn.behavior;

import java.io.*;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.util.*;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;

/**
 * J02 数据画像与质量剖析作业。
 *
 * <p>统计全量去重用户/商品/类目基数、五字段完全重复行、一对多类目商品、类目哈希桶冲突及时间戳极值。
 */
public final class Profile {
    private static final int MAX_LOCAL_CATEGORIES = 65536;
    private static final int DUPLICATE_HASH_BYTES = 16;

    // 线程局部 LRU 缓存，避免高频类目重复计算 SHA-256 桶号
    private static final ThreadLocal<java.util.Map<String, Integer>> BUCKETS = ThreadLocal.withInitial(
            () -> new LinkedHashMap<String, Integer>(16384, .75f, true) {
                @Override
                protected boolean removeEldestEntry(java.util.Map.Entry<String, Integer> e) {
                    return size() > 16384;
                }
            });

    private static final ThreadLocal<MessageDigest> SHA256 = ThreadLocal.withInitial(() -> {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    });

    /**
     * 将类目字符串确定性地映射至 [1, 16384] 哈希桶（0 保留为序列 padding）。
     *
     * @param s 类目 ID 字符串
     * @return 范围在 [1, 16384] 内的桶编号
     */
    public static int bucket(String s) {
        java.util.Map<String, Integer> cache = BUCKETS.get();
        Integer cached = cache.get(s);
        if (cached != null) {
            return cached;
        }
        MessageDigest md = SHA256.get();
        md.reset();
        int result = new BigInteger(1, md.digest(s.getBytes(StandardCharsets.UTF_8)))
                .mod(BigInteger.valueOf(16384))
                .intValue() + 1;
        cache.put(s, result);
        return result;
    }

    /**
     * 构造 D 组键：固定为 128 位哈希（含 {@code "D:"} 前缀共 34 字节），避免把整行文本作为排序/分区键。
     *
     * <p>完整五字段仍保存在 {@code SortKey.sort}，并由 {@link DuplicateGroup} 在哈希相同时回退比较，故碰撞不会改变计数。
     *
     * @param canonical 规范化的五字段 CSV 文本
     * @return 形如 {@code "D:<32位十六进制>"} 的紧凑分组键
     */
    public static String duplicateGroup(String canonical) {
        MessageDigest md = SHA256.get();
        md.reset();
        byte[] digest = md.digest(canonical.getBytes(StandardCharsets.UTF_8));
        StringBuilder sb = new StringBuilder(2 + DUPLICATE_HASH_BYTES * 2);
        sb.append("D:");
        for (int i = 0; i < DUPLICATE_HASH_BYTES; i++) {
            sb.append(Character.forDigit((digest[i] >> 4) & 15, 16));
            sb.append(Character.forDigit(digest[i] & 15, 16));
        }
        return sb.toString();
    }

    /**
     * J02 专用分组比较器：D 组键是五字段的 128 位哈希，哈希相同时再比较完整五字段。
     *
     * <p>其他组（U/I/K/C/H/T）仍只按 group 分组；K/H 的 distinct 统计依赖 sort 只参与排序而不参与分组。
     */
    public static final class DuplicateGroup extends WritableComparator {
        public DuplicateGroup() {
            super(SortKey.class, true);
        }

        @Override
        public int compare(WritableComparable a, WritableComparable b) {
            SortKey x = (SortKey) a;
            SortKey y = (SortKey) b;
            int c = x.group.compareTo(y.group);
            if (c != 0) {
                return c;
            }
            byte[] group = x.group.getBytes();
            if (x.group.getLength() >= 2 && group[0] == 'D' && group[1] == ':') {
                return x.sort.compareTo(y.sort);
            }
            return 0;
        }
    }

    /**
     * J02 Mapper：为每条事实发出用户（U）、商品（I）、完全重复（D）、商品类目（K）、类目（C）及类目桶（H）记录，
     * 并在 cleanup 阶段发出局部时间戳极值（T）。
     */
    public static class Map extends Mapper<LongWritable, Event, SortKey, Text> {
        private static final Text EMPTY = new Text("");
        private final java.util.Set<String> seenCategories = new HashSet<>();
        long minimum = Long.MAX_VALUE;
        long maximum = Long.MIN_VALUE;

        private void emit(Context c, String group, String sort, String value)
                throws IOException, InterruptedException {
            c.write(new SortKey(group, 0, sort, 0), value.isEmpty() ? EMPTY : new Text(value));
        }

        @Override
        protected void map(LongWritable k, Event e, Context c) throws IOException, InterruptedException {
            minimum = Math.min(minimum, e.ts);
            maximum = Math.max(maximum, e.ts);
            // 旧版 O: 为来源主键查重：source 来自单一 CSV 的 SHA，offset 是 RecordReader 的唯一行首字节偏移，
            // 每条事实恰好对应一个原始行，故每个 O: 组恒为 1，检查永不触发；见 docs/05-pipeline.md。
            emit(c, "U:" + e.user, "", "");
            emit(c, "I:" + e.item, "", "");
            // 原定义：合法记录五字段逐字相同（user,item,category,behavior,原始 timestamp token），
            // 即 D: 后的整行 CSV 文本；保留原 token（前导零/+ 都必须参与区分）。
            String canonical = e.user + "," + e.item + "," + e.category + ","
                    + Event.TYPES[e.type] + "," + e.timestampToken;
            c.write(new SortKey(duplicateGroup(canonical), 0, canonical, 0), EMPTY);
            emit(c, "K:" + e.item, e.category, e.category);
            if (seenCategories.size() < MAX_LOCAL_CATEGORIES
                    ? seenCategories.add(e.category)
                    : !seenCategories.contains(e.category)) {
                emit(c, "C:" + e.category, "", "");
                emit(c, "H:" + bucket(e.category), e.category, e.category);
            }
            c.getCounter("PROFILE_INPUT", "rows").increment(1);
        }

        @Override
        protected void cleanup(Context c) throws IOException, InterruptedException {
            if (minimum != Long.MAX_VALUE) {
                emit(c, "T:range", "", minimum + "\t" + maximum);
            }
        }
    }

    /**
     * J02 Combiner：在 Map 端按组语义进行局部去重、重复计数预聚合及时间戳极值归约。
     */
    public static class Combine extends Reducer<SortKey, Text, SortKey, Text> {
        private static final Text EMPTY = new Text("");

        @Override
        protected void reduce(SortKey k, Iterable<Text> values, Context c)
                throws IOException, InterruptedException {
            String group = k.group.toString();
            char kind = group.charAt(0);
            switch (kind) {
                case 'U':
                case 'I':
                case 'C':
                    c.write(new SortKey(group, 0, "", 0), EMPTY);
                    break;
                case 'D': {
                    long sum = 0;
                    for (Text v : values) {
                        sum = Math.addExact(sum, v.getLength() == 0 ? 1L : Long.parseLong(v.toString()));
                    }
                    // 保留 sort（完整五字段）供 grouping comparator 做哈希碰撞回退
                    c.write(new SortKey(group, 0, k.sort.toString(), 0), new Text(Long.toString(sum)));
                    break;
                }
                case 'T': {
                    long minimum = Long.MAX_VALUE;
                    long maximum = Long.MIN_VALUE;
                    for (Text v : values) {
                        String[] a = v.toString().split("\t");
                        minimum = Math.min(minimum, Long.parseLong(a[0]));
                        maximum = Math.max(maximum, Long.parseLong(a[1]));
                    }
                    c.write(new SortKey(group, 0, "", 0), new Text(minimum + "\t" + maximum));
                    break;
                }
                case 'K':
                case 'H': {
                    String previous = null;
                    for (Text v : values) {
                        String s = v.toString();
                        if (!s.equals(previous)) {
                            c.write(new SortKey(group, 0, s, 0), new Text(s));
                            previous = s;
                        }
                    }
                    break;
                }
                default:
                    throw new IOException("Unknown profile group");
            }
        }
    }

    /**
     * J02 Reducer：聚合各类画像指标，写出键值对并同步更新 PROFILE Counter。
     */
    public static class Reduce extends Reducer<SortKey, Text, Text, LongWritable> {
        private final java.util.Map<String, Long> totals = new TreeMap<>();

        private void add(String k, long v) {
            totals.merge(k, v, Math::addExact);
        }

        @Override
        protected void reduce(SortKey k, Iterable<Text> values, Context c)
                throws IOException, InterruptedException {
            char kind = k.group.toString().charAt(0);
            long count = 0;
            long distinct = 0;
            String previous = null;
            long minimum = Long.MAX_VALUE;
            long maximum = Long.MIN_VALUE;

            for (Text v : values) {
                long step = kind == 'D' && v.getLength() > 0 ? Long.parseLong(v.toString()) : 1L;
                count = Math.addExact(count, step);
                if (kind == 'T') {
                    String[] a = v.toString().split("\t");
                    minimum = Math.min(minimum, Long.parseLong(a[0]));
                    maximum = Math.max(maximum, Long.parseLong(a[1]));
                }
                if (kind == 'K' || kind == 'H') {
                    String s = v.toString();
                    if (!s.equals(previous)) {
                        distinct++;
                        previous = s;
                    }
                }
            }

            switch (kind) {
                case 'T':
                    c.write(new Text("timestamp_min"), new LongWritable(minimum));
                    c.write(new Text("timestamp_max"), new LongWritable(maximum));
                    break;
                case 'U':
                    add("user_count_all", 1);
                    break;
                case 'I':
                    add("item_count_all", 1);
                    break;
                case 'C':
                    add("category_count_all", 1);
                    break;
                case 'D':
                    if (count > 1) {
                        add("duplicate_groups", 1);
                        add("duplicate_extra", count - 1);
                    }
                    break;
                case 'K':
                    if (distinct > 1) {
                        add("multi_category_items", 1);
                    }
                    break;
                case 'H':
                    add("occupied_category_buckets", 1);
                    if (distinct > 1) {
                        add("collision_buckets", 1);
                        add("colliding_categories", distinct);
                    }
                    break;
                default:
                    throw new IOException("Unknown profile group");
            }
        }

        @Override
        protected void cleanup(Context c) throws IOException, InterruptedException {
            for (java.util.Map.Entry<String, Long> e : totals.entrySet()) {
                c.write(new Text(e.getKey()), new LongWritable(e.getValue()));
                c.getCounter("PROFILE", e.getKey()).increment(e.getValue());
            }
        }
    }
}
