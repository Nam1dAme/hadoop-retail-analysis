package cn.behavior;

import java.nio.charset.StandardCharsets;
import java.util.*;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * 核心数据契约回归测试：覆盖事件严格解析、校验优先级、9 天窗口边界、有界序列截断、
 * 完整窗口计数、尾部零填充、标签规则、在线矩估计及类目分桶范围。
 */
public final class ContractTest {

    static Event event(String s) throws Exception {
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        return Event.parse(b, b.length, "a".repeat(64), 0);
    }

    static void require(boolean value) {
        if (!value) {
            throw new AssertionError();
        }
    }

    static void invalid(byte[] b, String reason) throws Exception {
        try {
            Event.parse(b, b.length, "a".repeat(64), 0);
            throw new AssertionError();
        } catch (Event.Invalid e) {
            require(e.reason.equals(reason));
        }
    }

    /** 运行全部核心契约断言。 */
    public static void main(String[] args) throws Exception {
        Event e = event("001,20,300,pv," + Event.START);
        require(e.user.equals("001") && e.scoped() && e.hour() == 0);
        for (int d = 0; d < 9; d++) {
            for (int h = 0; h < 24; h++) {
                Event point = event("1,2,3,pv," + (Event.START + d * 86400L + h * 3600));
                require(
                        point.hour() == h
                                && point.date().equals(java.time.LocalDate.of(2017, 11, 25).plusDays(d).toString())
                );
            }
        }
        // 验证各类非法输入的拒收原因与优先级顺序
        invalid(new byte[] {(byte) 0xff}, "BAD_ENCODING");
        invalid("\n".getBytes(), "BAD_FIELD_COUNT");
        invalid("x,2,3,oops,0".getBytes(), "BAD_ID");
        invalid("1,2,3,oops,0".getBytes(), "BAD_BEHAVIOR");
        invalid("1,2,3,pv,9223372036854775808".getBytes(), "BAD_TIMESTAMP");
        invalid("1,2,3,pv, 0".getBytes(), "BAD_TIMESTAMP");
        require(!event("1,2,3,pv," + (Event.START - 1)).scoped());

        // 验证 48 小时历史窗口、128 步序列截断、完整历史计数与未来 24 小时正标签
        long t = Event.START + 7 * 86400;
        Samples.State s = new Samples.State(t);
        s.accept(event("1,2,3,pv," + (t - 172801)));
        s.accept(event("1,2,3,pv," + (t - 172800)));
        for (int i = 0; i < 130; i++) {
            s.accept(event("1,2,3,cart," + (t - 130 + i)));
        }
        s.accept(event("1,2,3,buy," + t));
        s.accept(event("1,2,3,buy," + (t + 86400)));
        ObjectNode n = s.output("1", 5, true);
        require(n.get("length").asInt() == 128 && n.get("history_event_count").asLong() == 131 && n.get("label").asInt() == 1);
        require(n.get("gap").get(0).asDouble() == 0);
        require(Math.abs(n.get("numeric").get(2).asDouble() - Math.log1p(130)) < 1e-12);
        require(n.get("sample_key").asText().equals(Samples.hex("1|" + t)));

        // 验证窗口右边界外购买不触发标签，以及 FORECAST 切点标签为 -1 且序列尾部补 0
        Samples.State negative = new Samples.State(t);
        negative.accept(event("1,2,3,pv," + (t - 1)));
        negative.accept(event("1,2,3,buy," + (t + 86400)));
        require(!negative.label);
        ObjectNode f = negative.output("1", 6, false);
        require(f.get("label").asInt() == -1 && f.get("category").get(1).asInt() == 0);

        // 验证超高频用户的序列内存严格有界（128）且总历史计数不丢失
        Samples.State bounded = new Samples.State(t);
        Event repeated = event("1,2,3,pv," + (t - 1));
        for (int i = 0; i < 1000000; i++) {
            bounded.accept(repeated);
        }
        require(bounded.sequence.size() == 128 && bounded.history == 1000000);

        // 验证 Welford 矩估计对常量特征不产生数值相消误差
        Samples.Moments moments = new Samples.Moments();
        double[] constant = new double[14];
        Arrays.fill(constant, Math.log(3));
        for (int i = 0; i < 100000; i++) {
            moments.add(constant);
        }
        require(moments.m2[0] == 0 && moments.mean[0] == Math.log(3));

        require(Profile.bucket("300") >= 1 && Profile.bucket("300") <= 16384);
        System.out.println("PASS: strict parsing, precedence, windows, bounded sequence, complete counts, padding, labels");
    }
}
