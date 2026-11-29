package cn.behavior;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.regex.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.*;

/**
 * 严格有界的 NumPy {@code .npy} 文件头校验器。
 * <p>
 * 仅支持基础标量类型与扁平结构化数组，不执行反序列化（永不 unpickle 数据），
 * 并校验文件总字节数与头部声明的 {@code dtype}/{@code shape} 负载长度精确一致。
 */
final class Npy {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Pattern TYPE = Pattern.compile("[<>=|]([biufcSU])([0-9]+)");

    /**
     * 解析单个 NumPy dtype 字符串并返回其单元素字节宽度（Unicode {@code U} 按 4 字节/字符计）。
     */
    private static long width(String dtype) throws IOException {
        Matcher m = TYPE.matcher(dtype);
        if (!m.matches()) {
            throw new IOException("Unsupported NPY dtype: " + dtype);
        }
        try {
            long n = Long.parseLong(m.group(2));
            String kind = m.group(1);
            boolean valid = kind.equals("b")
                    ? n == 1
                    : kind.equals("i") || kind.equals("u")
                            ? n == 1 || n == 2 || n == 4 || n == 8
                            : kind.equals("f")
                                    ? n == 2 || n == 4 || n == 8
                                    : kind.equals("c") ? n == 8 || n == 16 : n > 0;
            if (!valid) {
                throw new IOException("Invalid NPY type width");
            }
            return Math.multiplyExact(n, kind.equals("U") ? 4 : 1);
        } catch (ArithmeticException | NumberFormatException e) {
            throw new IOException("Invalid NPY type width", e);
        }
    }

    /**
     * 读取并校验 {@code .npy} 输入流的魔数、版本、头部字典及负载字节长度，返回包含 {@code dtype} 与 {@code shape} 的 JSON 节点。
     *
     * @param stream    待校验的文件输入流
     * @param fileBytes 文件实际总字节数
     * @return 解析得到的数组元数据 JSON 对象
     * @throws IOException 当文件头格式非法、类型不受支持、维度溢出或字节数不匹配时抛出
     */
    static ObjectNode inspect(InputStream stream, long fileBytes) throws IOException {
        try {
            DataInputStream in = new DataInputStream(stream);
            byte[] magic = new byte[6];
            in.readFully(magic);
            if (!Arrays.equals(magic, new byte[] {(byte) 0x93, 'N', 'U', 'M', 'P', 'Y'})) {
                throw new IOException("Invalid NPY magic");
            }
            int major = in.readUnsignedByte();
            int minor = in.readUnsignedByte();
            if (major < 1 || major > 3 || minor != 0) {
                throw new IOException("Unsupported NPY version");
            }
            // v1.0 头部长度为 2 字节小端无符号整数，v2.0/v3.0 扩展为 4 字节小端无符号整数
            long headerSize = in.readUnsignedByte() | (in.readUnsignedByte() << 8);
            if (major >= 2) {
                headerSize |= ((long) in.readUnsignedByte() << 16) | ((long) in.readUnsignedByte() << 24);
            }
            if (headerSize < 1 || headerSize > 1024 * 1024) {
                throw new IOException("Invalid NPY header size");
            }
            byte[] header = new byte[(int) headerSize];
            in.readFully(header);
            String text = new String(header, major == 3 ? StandardCharsets.UTF_8 : StandardCharsets.ISO_8859_1).trim();
            Matcher head = Pattern.compile(
                    "\\{\\s*'descr':\\s*('([^']+)'|\\[([^\\]]+)\\]),\\s*'fortran_order':\\s*(True|False),\\s*'shape':\\s*\\(([^)]*)\\),?\\s*\\}"
            ).matcher(text);
            if (!head.matches()) {
                throw new IOException("Invalid or unsupported NPY header");
            }
            ObjectNode result = JSON.createObjectNode();
            long itemBytes = 0;
            if (head.group(2) != null) {
                result.put("dtype", head.group(2));
                itemBytes = width(head.group(2));
            } else {
                ArrayNode fields = result.putArray("dtype");
                String descriptor = head.group(3);
                int offset = 0;
                Set<String> names = new HashSet<>();
                Pattern field = Pattern.compile("\\s*\\('([^']+)',\\s*'([^']+)'\\)\\s*(,\\s*|$)");
                while (offset < descriptor.length()) {
                    Matcher m = field.matcher(descriptor);
                    m.region(offset, descriptor.length());
                    if (!m.lookingAt() || !names.add(m.group(1))) {
                        throw new IOException("Invalid or unsupported structured NPY dtype");
                    }
                    fields.addArray().add(m.group(1)).add(m.group(2));
                    itemBytes = Math.addExact(itemBytes, width(m.group(2)));
                    offset = m.end();
                }
                if (fields.size() == 0) {
                    throw new IOException("Empty NPY dtype");
                }
            }
            ArrayNode dims = result.putArray("shape");
            long elements = 1;
            String shape = head.group(5).trim();
            if (!shape.isEmpty()) {
                if (!shape.matches("[0-9]+\\s*,\\s*([0-9]+\\s*,?\\s*)*")) {
                    throw new IOException("Invalid NPY shape");
                }
                for (String d : shape.split(",")) {
                    if (!d.trim().isEmpty()) {
                        long n = Long.parseLong(d.trim());
                        dims.add(n);
                        elements = Math.multiplyExact(elements, n);
                    }
                }
            }
            long expected = Math.addExact(
                    major == 1 ? 10 : 12,
                    Math.addExact(headerSize, Math.multiplyExact(elements, itemBytes))
            );
            if (expected != fileBytes) {
                throw new IOException("NPY payload size differs: expected " + expected + ", actual " + fileBytes);
            }
            return result;
        } catch (ArithmeticException | NumberFormatException e) {
            throw new IOException("NPY dimensions overflow", e);
        }
    }
}
