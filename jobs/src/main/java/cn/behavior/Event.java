package cn.behavior;

import java.io.*;
import java.nio.*;
import java.nio.charset.*;
import java.time.*;
import java.util.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.*;

/**
 * 用户行为事实记录的 Hadoop Writable 表示与严格解析器。
 *
 * <p>原始标识始终保持为字符串；来源偏移（offset）仅用于溯源，不是业务事件 ID。
 */
public final class Event implements Writable {
    public static final ZoneId ZONE = ZoneId.of("Asia/Shanghai");
    public static final String START_KEY = "behavior.dataset.start";
    public static final String DAYS_KEY = "behavior.dataset.days";
    public static final String DEFAULT_START = "2017-11-25";
    public static final int DEFAULT_DAYS = 9;

    /** 默认值仅供未注入配置的单元测试；每个任务在 setup 中调用 init(conf) 后使用任务配置。 */
    public static volatile long START = epoch(DEFAULT_START);
    public static volatile int DAYS = DEFAULT_DAYS;
    public static volatile long END = START + (long) DAYS * 86400;
    private static volatile String[] DATES = dates(DEFAULT_START, DEFAULT_DAYS);
    public static final String[] TYPES = {"pv", "buy", "cart", "fav"};

    private static final java.util.regex.Pattern ID = java.util.regex.Pattern.compile("[0-9]{1,20}");
    private static final java.util.regex.Pattern TIMESTAMP = java.util.regex.Pattern.compile("[+-]?[0-9]+");

    public String source = "";
    public String user = "";
    public String item = "";
    public String category = "";
    public String timestampToken = "";
    public long offset;
    public long ts;
    public byte type;

    public Event() {
    }

    /**
     * 拷贝构造：在 Reducer 遍历 Iterable 时创建独立副本，避免复用对象被覆盖。
     *
     * @param e 源事件对象
     */
    public Event(Event e) {
        source = e.source;
        user = e.user;
        item = e.item;
        category = e.category;
        timestampToken = e.timestampToken;
        offset = e.offset;
        ts = e.ts;
        type = e.type;
    }

    /**
     * 从 Hadoop Configuration 初始化静态时间窗口；天数固定为 9，因为样本锚点与位图切分依赖 9 天窗口。
     *
     * @param conf Hadoop 任务配置，为 null 时保持默认配置
     */
    public static synchronized void init(Configuration conf) {
        if (conf == null) {
            return;
        }
        String start = conf.get(START_KEY, DEFAULT_START);
        int days = conf.getInt(DAYS_KEY, DEFAULT_DAYS);
        if (days != DEFAULT_DAYS) {
            throw new IllegalArgumentException(DAYS_KEY + " must be " + DEFAULT_DAYS + " (fixed 9-day sample split)");
        }
        long startEpoch = epoch(start);
        START = startEpoch;
        DAYS = days;
        END = startEpoch + (long) days * 86400;
        DATES = dates(start, days);
    }

    private static long epoch(String start) {
        return LocalDate.parse(start).atStartOfDay(ZONE).toEpochSecond();
    }

    /**
     * 生成预计算日期表，含 days + 1 个日期：下标 days 为右开结束日（如区间汇总 R 行的 end）。
     */
    private static String[] dates(String start, int days) {
        LocalDate first = LocalDate.parse(start);
        return java.util.stream.IntStream.rangeClosed(0, days)
                .mapToObj(d -> first.plusDays(d).toString())
                .toArray(String[]::new);
    }

    /**
     * 返回窗口内第 day 天的 ISO 日期字符串；day ∈ [0, DAYS]，其中 DAYS 表示右开结束日。
     */
    public static String dateOf(int day) {
        return DATES[day];
    }

    /**
     * 返回窗口最后一天的 ISO 日期字符串（下标 DAYS - 1）。
     */
    public static String lastDate() {
        return DATES[DAYS - 1];
    }

    /**
     * 判断事件时间戳是否落在分析窗口 [START, END) 内。
     */
    public boolean scoped() {
        return ts >= START && ts < END;
    }

    /**
     * 返回事件相对窗口起始日的偏移天数（仅适用于窗口内事件）。
     */
    public int day() {
        return (int) ((ts - START) / 86400);
    }

    /**
     * 返回事件在 Asia/Shanghai 时区下的 ISO 日期字符串；窗口内直接查表避免重复时区换算。
     */
    public String date() {
        if (scoped()) {
            return DATES[day()];
        }
        return Instant.ofEpochSecond(ts).atZone(ZONE).toLocalDate().toString();
    }

    /**
     * 返回事实表分区名：窗口内为日期字符串，窗口外统一路由至 "outside"。
     */
    public String partitionDate() {
        return scoped() ? DATES[day()] : "outside";
    }

    /**
     * 返回事件在 Asia/Shanghai 时区下的小时数（0..23）。
     */
    public int hour() {
        if (scoped()) {
            return (int) ((ts - START) % 86400) / 3600;
        }
        return Instant.ofEpochSecond(ts).atZone(ZONE).getHour();
    }

    private static int typeIndex(String s) {
        switch (s) {
            case "pv":
                return 0;
            case "buy":
                return 1;
            case "cart":
                return 2;
            case "fav":
                return 3;
            default:
                return -1;
        }
    }

    /**
     * 原始行解析失败异常，携带标准化的拒绝原因码。
     */
    public static final class Invalid extends Exception {
        public final String reason;

        Invalid(String reason) {
            super(reason);
            this.reason = reason;
        }
    }

    /**
     * 严格按 UTF-8 解码并校验五列 CSV 行为记录（user,item,category,behavior,timestamp）。
     *
     * @param bytes  原始字节数组
     * @param length 有效字节长度
     * @param sha    源文件 SHA-256 摘要
     * @param offset 行首字节偏移量
     * @return 解析后的 Event 实例
     * @throws Invalid 编码、列数、标识、行为类型或时间戳不合法时抛出
     */
    public static Event parse(byte[] bytes, int length, String sha, long offset) throws Invalid {
        String line;
        try {
            line = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes, 0, length))
                    .toString();
        } catch (CharacterCodingException e) {
            throw new Invalid("BAD_ENCODING");
        }

        String[] f = line.split(",", -1);
        if (f.length != 5) {
            throw new Invalid("BAD_FIELD_COUNT");
        }
        for (int i = 0; i < 3; i++) {
            if (!ID.matcher(f[i]).matches()) {
                throw new Invalid("BAD_ID");
            }
        }
        int t = typeIndex(f[3]);
        if (t < 0) {
            throw new Invalid("BAD_BEHAVIOR");
        }

        long ts;
        try {
            if (!TIMESTAMP.matcher(f[4]).matches()) {
                throw new IllegalArgumentException();
            }
            ts = Long.parseLong(f[4]);
            if (ts < START || ts >= END) {
                int year = Instant.ofEpochSecond(ts).atZone(ZONE).getYear();
                if (year < 1 || year > 9999) {
                    throw new IllegalArgumentException();
                }
            }
        } catch (RuntimeException e) {
            throw new Invalid("BAD_TIMESTAMP");
        }

        Event e = new Event();
        e.source = sha;
        e.offset = offset;
        e.user = f[0];
        e.item = f[1];
        e.category = f[2];
        e.type = (byte) t;
        e.ts = ts;
        e.timestampToken = f[4];
        return e;
    }

    @Override
    public void write(DataOutput o) throws IOException {
        Text.writeString(o, source);
        o.writeLong(offset);
        Text.writeString(o, user);
        Text.writeString(o, item);
        Text.writeString(o, category);
        o.writeByte(type);
        o.writeLong(ts);
        Text.writeString(o, timestampToken);
    }

    @Override
    public void readFields(DataInput i) throws IOException {
        source = Text.readString(i);
        offset = i.readLong();
        user = Text.readString(i);
        item = Text.readString(i);
        category = Text.readString(i);
        type = i.readByte();
        ts = i.readLong();
        timestampToken = Text.readString(i);
    }

    /**
     * 按导出列顺序返回全部派生字段字符串数组。
     */
    public String[] fields() {
        return new String[] {
                source,
                Long.toString(offset),
                user,
                item,
                category,
                TYPES[type],
                Long.toString(ts),
                date(),
                Integer.toString(hour()),
                Boolean.toString(scoped())
        };
    }

    @Override
    public String toString() {
        return String.join("\t", fields());
    }
}
