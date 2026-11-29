package cn.behavior;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.util.*;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import org.apache.hadoop.conf.*;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.io.*;
import org.apache.hadoop.util.*;

/**
 * HDFS 产物有界流式查看与校验工具，不将整个数据集收集到驱动内存。
 *
 * <p>支持两种子命令：
 * <ul>
 *   <li>{@code dump}：从标准输入读取 SequenceFile 路径列表并逐行输出 {@code key\tvalue}；</li>
 *   <li>{@code inspect <path>}：递归扫描目录并输出每个文件的大小、行数、SHA-256 及格式元数据（JSON 行）。</li>
 * </ul>
 */
public final class Files extends Configured implements Tool {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 1) {
            throw new IllegalArgumentException("inspect|dump path");
        }
        Configuration c = getConf();
        Event.init(c);

        if (args[0].equals("dump")) {
            java.util.List<String> inputs = new java.util.ArrayList<>();
            try (BufferedReader paths = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
                String path;
                while ((path = paths.readLine()) != null) {
                    inputs.add(path);
                }
            }
            BufferedWriter output = new BufferedWriter(
                    new OutputStreamWriter(System.out, StandardCharsets.UTF_8), 1024 * 1024);
            for (String path : inputs) {
                try (SequenceFile.Reader r = new SequenceFile.Reader(c, SequenceFile.Reader.file(new Path(path)))) {
                    Writable k = (Writable) ReflectionUtils.newInstance(r.getKeyClass(), c);
                    Writable v = (Writable) ReflectionUtils.newInstance(r.getValueClass(), c);
                    while (r.next(k, v)) {
                        output.write(k.toString());
                        output.write('\t');
                        output.write(v.toString());
                        output.newLine();
                    }
                }
            }
            output.flush();
            return 0;
        }

        if (!args[0].equals("inspect") || args.length < 2) {
            throw new IllegalArgumentException("inspect|dump path");
        }

        FileSystem fs = new Path(args[1]).getFileSystem(c);
        RemoteIterator<LocatedFileStatus> it = fs.listFiles(new Path(args[1]), true);
        while (it.hasNext()) {
            LocatedFileStatus f = it.next();
            String name = f.getPath().getName();
            if (name.startsWith(".")) {
                continue;
            }

            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            long rows = 0;
            String keyClass = null;
            String valueClass = null;
            byte[] header = new byte[3];
            int headerLen = 0;
            try (InputStream in = fs.open(f.getPath())) {
                byte[] b = new byte[1024 * 1024];
                int n;
                while ((n = in.read(b)) != -1) {
                    if (headerLen < 3) {
                        int copy = Math.min(3 - headerLen, n);
                        System.arraycopy(b, 0, header, headerLen, copy);
                        headerLen += copy;
                    }
                    digest.update(b, 0, n);
                }
            }

            // 通过魔数 "SEQ" 识别 SequenceFile；rejected 目录恒按文本处理
            boolean sequence = !f.getPath().toString().contains("/rejected/")
                    && headerLen == 3
                    && header[0] == 'S'
                    && header[1] == 'E'
                    && header[2] == 'Q';
            if (sequence) {
                try (SequenceFile.Reader r = new SequenceFile.Reader(c, SequenceFile.Reader.file(f.getPath()))) {
                    keyClass = r.getKeyClassName();
                    valueClass = r.getValueClassName();
                    Writable k = (Writable) ReflectionUtils.newInstance(r.getKeyClass(), c);
                    Writable v = (Writable) ReflectionUtils.newInstance(r.getValueClass(), c);
                    while (r.next(k, v)) {
                        rows++;
                    }
                }
            } else if (name.startsWith("part") || f.getPath().toString().contains("/rejected/")) {
                // TextOutputFormat 拒绝文件可能有压缩后缀，通过 Hadoop codec 解码后统计行数
                org.apache.hadoop.io.compress.CompressionCodec codec =
                        new org.apache.hadoop.io.compress.CompressionCodecFactory(c).getCodec(f.getPath());
                try (InputStream raw = fs.open(f.getPath());
                        InputStream in = codec == null ? raw : codec.createInputStream(raw)) {
                    byte[] b = new byte[1024 * 1024];
                    int n;
                    int last = -1;
                    while ((n = in.read(b)) != -1) {
                        for (int i = 0; i < n; i++) {
                            if (b[i] == '\n') {
                                rows++;
                            }
                        }
                        last = b[n - 1];
                    }
                    if (last != -1 && last != '\n') {
                        rows++;
                    }
                }
            }

            ObjectNode arrayMetadata = null;
            if (name.endsWith(".npy")) {
                try (InputStream in = fs.open(f.getPath())) {
                    arrayMetadata = Npy.inspect(in, f.getLen());
                    rows = arrayMetadata.get("shape").size() == 0 ? 1 : arrayMetadata.get("shape").get(0).asLong();
                }
            }

            ObjectNode result = JSON.createObjectNode();
            if (arrayMetadata != null) {
                result.set("array", arrayMetadata);
            }
            result.put("path", f.getPath().toUri().getPath());
            result.put("bytes", f.getLen());
            result.put("rows", rows);
            StringBuilder h = new StringBuilder();
            for (byte b : digest.digest()) {
                h.append(String.format("%02x", b & 255));
            }
            result.put("sha256", h.toString());
            if (sequence) {
                result.put("key_class", keyClass);
                result.put("value_class", valueClass);
            }
            System.out.println(result);
        }
        return 0;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Files(), args));
    }
}
