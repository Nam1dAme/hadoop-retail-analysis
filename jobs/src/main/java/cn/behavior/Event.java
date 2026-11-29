package cn.behavior;

import java.io.*;
import java.nio.*;
import java.nio.charset.*;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.*;
import org.apache.hadoop.io.*;

/**
 * 用户行为事件领域模型与 Hadoop {@link Writable} 序列化实现。
 * <p>
 * 原始标识始终为字符串；来源偏移不是业务事件 ID。
 */
public final class Event implements Writable {
    /** 业务分析统一使用的时区（Asia/Shanghai）。 */
    public static final ZoneId ZONE = ZoneId.of("Asia/Shanghai");

    /** 9 天分析窗口起始 Epoch 秒（2017-11-25 00:00:00+08:00）。 */
    public static final long START = LocalDate.of(2017, 11, 25).atStartOfDay(ZONE).toEpochSecond();

    /** 9 天分析窗口结束 Epoch 秒（半开区间上界，2017-12-04 00:00:00+08:00）。 */
    public static final long END = START + 9 * 86400;

    /** 行为类型索引与名称映射表：0=pv, 1=buy, 2=cart, 3=fav。 */
    public static final String[] TYPES = {"pv", "buy", "cart", "fav"};

    private static final java.util.regex.Pattern ID = java.util.regex.Pattern.compile("[0-9]{1,20}");
    private static final java.util.regex.Pattern TIMESTAMP = java.util.regex.Pattern.compile("[+-]?[0-9]+");
    private static final String[] DATES = java.util.stream.IntStream.range(0, 9)
            .mapToObj(d -> LocalDate.of(2017, 11, 25).plusDays(d).toString())
            .toArray(String[]::new);

    public String source = "";
    public String user = "";
    public String item = "";
    public String category = "";
    public String timestampToken = "";
    public long offset;
    public long ts;
    public byte type;

    /** 无参构造函数，供 Hadoop 反序列化框架调用。 */
    public Event() {
    }

    /**
     * 拷贝构造函数，用于在集合中保留事件快照（避免 Hadoop Reducer 复用同一实例）。
     *
     * @param e 待拷贝的源事件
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

    /** 判断事件时间戳是否落在 9 天主分析窗口 {@code [START, END)} 内。 */
    public boolean scoped() {
        return ts >= START && ts < END;
    }

    /** 计算事件相对窗口起始日的偏移天数（0..8，仅对窗口内事件有效）。 */
    public int day() {
        return (int) ((ts - START) / 86400);
    }

    /** 返回事件在 {@link #ZONE} 时区下的 ISO 日期字符串（YYYY-MM-DD）。 */
    public String date() {
        if (scoped()) {
            return DATES[day()];
        }
        return Instant.ofEpochSecond(ts).atZone(ZONE).toLocalDate().toString();
    }

    /** 返回清洗分区目录名：窗口内返回日期字符串，窗口外统一归入 {@code outside}。 */
    public String partitionDate() {
        return scoped() ? DATES[day()] : "outside";
    }

    /** 返回事件在 {@link #ZONE} 时区下的小时数（0..23）。 */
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

    /** 表示单行原始日志未通过格式或取值校验的异常，携带标准拒收原因码。 */
    public static final class Invalid extends Exception {
        public final String reason;

        Invalid(String reason) {
            super(reason);
            this.reason = reason;
        }
    }

    /**
     * 严格解析单行 UTF-8 CSV 原始字节为 {@link Event} 对象。
     * <p>
     * 校验优先级依次为：UTF-8 编码 -> 字段数（5 列）-> ID 格式 -> 行为类型 -> 时间戳格式与年份范围。
     *
     * @param bytes  原始字节数组
     * @param length 有效字节长度
     * @param sha    来源文件 SHA-256 哈希
     * @param offset 该行在来源文件中的字节偏移量
     * @return 解析后的事件对象
     * @throws Invalid 当输入违反任意校验规则时抛出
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

    /** 将事件展开为制表符导出所需的 10 列字符串数组。 */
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
