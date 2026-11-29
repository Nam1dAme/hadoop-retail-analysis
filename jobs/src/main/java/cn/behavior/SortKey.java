package cn.behavior;

import java.io.*;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Partitioner;

/**
 * 通用二次排序复合键：先按 {@code group} 分组，组内依次按时间戳、排序字节串与来源偏移升序排列；
 * 分区器与分组比较器仅取 {@code group} 字段。
 */
public final class SortKey implements WritableComparable<SortKey> {
    public Text group = new Text();
    public Text sort = new Text();
    public long time;
    public long offset;

    /** 无参构造函数，供 Hadoop 反序列化框架调用。 */
    public SortKey() {
    }

    /**
     * 构造二次排序复合键。
     *
     * @param g 分组键（用于 Partition 与 Grouping）
     * @param t 组内第一排序时间戳
     * @param s 组内第二排序字符串
     * @param o 组内最终平局决胜偏移量
     */
    public SortKey(String g, long t, String s, long o) {
        group.set(g);
        time = t;
        sort.set(s);
        offset = o;
    }

    @Override
    public void write(DataOutput o) throws IOException {
        group.write(o);
        o.writeLong(time);
        sort.write(o);
        o.writeLong(offset);
    }

    @Override
    public void readFields(DataInput i) throws IOException {
        group.readFields(i);
        time = i.readLong();
        sort.readFields(i);
        offset = i.readLong();
    }

    @Override
    public int compareTo(SortKey k) {
        int c = group.compareTo(k.group);
        if (c != 0) {
            return c;
        }
        c = Long.compare(time, k.time);
        if (c != 0) {
            return c;
        }
        c = sort.compareTo(k.sort);
        return c != 0 ? c : Long.compare(offset, k.offset);
    }

    /** 仅按 {@code group} 哈希分区，确保同组记录路由至同一 Reducer。 */
    public static final class Partition extends Partitioner<SortKey, Writable> {
        @Override
        public int getPartition(SortKey k, Writable v, int n) {
            return (k.group.hashCode() & Integer.MAX_VALUE) % n;
        }
    }

    /** 仅按 {@code group} 比较的分组比较器，使同组全部记录进入同一次 {@code reduce} 调用。 */
    public static final class Group extends WritableComparator {
        public Group() {
            super(SortKey.class, true);
        }

        @Override
        public int compare(WritableComparable a, WritableComparable b) {
            return ((SortKey) a).group.compareTo(((SortKey) b).group);
        }
    }
}
