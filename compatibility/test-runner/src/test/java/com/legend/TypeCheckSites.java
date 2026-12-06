// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.List;
import java.util.function.Predicate;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;

/**
 * WHERE A CLASS TESTS A VALUE'S TYPE, READ FROM ITS BYTECODE (the one-edition program's build 5, 2026-12-04: the
 * scoreboard's M7, an edge-only type checked outside the edge). A dependency graph (ArchUnit) sees an {@code instanceof}
 * but not a cast, and a pattern switch's labels are no instruction at all: they are the class constants a
 * {@code SwitchBootstraps.typeSwitch} call site takes as its bootstrap arguments ({@code switch (x) { case Foo f -> }}
 * compiles to one {@code invokedynamic} whose arguments name {@code Foo}). This walks each method's code and reports
 * every {@code instanceof}, every {@code checkcast} and every class a type switch's call site names, each with its
 * method and source line; and, since the guard's audit (2026-12-04, its F4: {@code planner.PlanMaker}'s
 * {@code decided.getClass() != dialect.getClass()} was seen by no measure), the tests of a value's CLASS: every
 * {@code getClass()} call (the type the call is written on: javac names the receiver's static type), every static field
 * compared by identity ({@code x == NoEdgeRun.NONE}: a {@code getstatic} with an {@code if_acmp} within the next two
 * instructions; the type is the field's), and every class literal compared or tested ({@code Foo.class} with an
 * {@code if_acmp}, or {@code Class.isInstance}, {@code cast}, {@code isAssignableFrom} or {@code equals}, within the next
 * three). A reader of the JVM class-file format (JVMS 4.4, 4.7.3, 4.7.12, 4.7.23 and chapter 6), JDK only, no bytecode
 * library, as {@link ConstantPools} is.
 *
 * <p>What it cannot tell apart, said plainly: a {@code checkcast} javac writes for an erased generic (a
 * {@code List<Foo>}'s {@code get} read as a {@code Foo}) is a cast here, as a written one is; a pattern
 * {@code instanceof Foo f} is an {@code instanceof} and a {@code checkcast} on one line, which the scoreboard reads as
 * one site; an identity compare of a value held in a local variable or an instance field (not read straight from the
 * named field), and a class compared through a helper method, are not seen.
 */
final class TypeCheckSites {

    private TypeCheckSites() {
    }

    /** How a class tests a type: a written {@code instanceof}, a {@code checkcast}, a type switch's label, a
     *  {@code getClass()} call, a named field compared by identity, or a class literal compared or tested. */
    enum Kind { INSTANCEOF, CAST, SWITCH_LABEL, GET_CLASS, IDENTITY, CLASS_LITERAL }

    /** One test of {@code type} (a binary name, {@code a.b.C$D}), in {@code owner}'s method {@code method}, at
     *  {@code line} (0 when the class carries no line numbers). */
    record Check(String owner, String method, int line, Kind kind, String type) {
        String text() {
            return owner + "#" + method + ":" + line + " " + kind.name().toLowerCase(java.util.Locale.ROOT) + " " + type;
        }
    }

    /** Every check in every class of {@code jars} whose binary name {@code reads} accepts, of a type {@code types}
     *  accepts. */
    static List<Check> ofJars(List<Path> jars, Predicate<String> reads, Predicate<String> types) {
        List<Check> out = new ArrayList<>();
        for (Path jar : jars) {
            try (JarFile f = new JarFile(jar.toFile())) {
                Enumeration<JarEntry> entries = f.entries();
                while (entries.hasMoreElements()) {
                    JarEntry e = entries.nextElement();
                    String n = e.getName();
                    // a multi-release jar's versioned class is the same class: read once, its base entry
                    if (!n.endsWith(".class") || n.endsWith("module-info.class") || n.startsWith("META-INF/")) {
                        continue;
                    }
                    String name = n.substring(0, n.length() - ".class".length()).replace('/', '.');
                    if (!reads.test(name)) {
                        continue;
                    }
                    try (var in = f.getInputStream(e)) {
                        for (Check c : of(in.readAllBytes())) {
                            if (types.test(c.type())) {
                                out.add(c);
                            }
                        }
                    }
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        return out;
    }

    /** Every check of the class file {@code bytes}. */
    static List<Check> of(byte[] bytes) {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes))) {
            if (in.readInt() != 0xCAFEBABE) {
                throw new IllegalArgumentException("not a class file");
            }
            in.readUnsignedShort();
            in.readUnsignedShort();
            int count = in.readUnsignedShort();
            int[] tags = new int[count];
            String[] utf8 = new String[count];
            int[] first = new int[count];
            int[] second = new int[count];
            for (int i = 1; i < count; i++) {
                int tag = in.readUnsignedByte();
                tags[i] = tag;
                switch (tag) {
                    case 1 -> utf8[i] = in.readUTF();
                    case 7, 8, 16, 19, 20 -> first[i] = in.readUnsignedShort();
                    case 15 -> {
                        first[i] = in.readUnsignedByte();
                        second[i] = in.readUnsignedShort();
                    }
                    case 9, 10, 11, 12, 17, 18 -> {
                        first[i] = in.readUnsignedShort();
                        second[i] = in.readUnsignedShort();
                    }
                    case 3, 4 -> in.skipNBytes(4);
                    case 5, 6 -> {
                        in.skipNBytes(8);
                        i++;
                    }
                    default -> throw new IllegalArgumentException("constant pool tag " + tag + " at " + i);
                }
            }
            in.readUnsignedShort();
            String self = className(utf8, first, in.readUnsignedShort());
            in.readUnsignedShort();
            in.skipNBytes(2L * in.readUnsignedShort());
            int fields = in.readUnsignedShort();
            for (int i = 0; i < fields; i++) {
                in.skipNBytes(6);
                skipAttributes(in);
            }
            int methods = in.readUnsignedShort();
            List<String> names = new ArrayList<>();
            List<byte[]> codes = new ArrayList<>();
            List<int[]> lines = new ArrayList<>();
            for (int i = 0; i < methods; i++) {
                in.readUnsignedShort();
                String name = utf8[in.readUnsignedShort()];
                in.readUnsignedShort();
                int attributes = in.readUnsignedShort();
                for (int a = 0; a < attributes; a++) {
                    String attribute = utf8[in.readUnsignedShort()];
                    int length = in.readInt();
                    if (!attribute.equals("Code")) {
                        in.skipNBytes(length);
                        continue;
                    }
                    in.skipNBytes(4);
                    byte[] code = new byte[in.readInt()];
                    in.readFully(code);
                    in.skipNBytes(8L * in.readUnsignedShort());
                    int[] table = new int[0];
                    int inner = in.readUnsignedShort();
                    for (int k = 0; k < inner; k++) {
                        String innerName = utf8[in.readUnsignedShort()];
                        int innerLength = in.readInt();
                        if (innerName.equals("LineNumberTable")) {
                            int n = in.readUnsignedShort();
                            int[] more = new int[table.length + 2 * n];
                            System.arraycopy(table, 0, more, 0, table.length);
                            for (int j = 0; j < n; j++) {
                                more[table.length + 2 * j] = in.readUnsignedShort();
                                more[table.length + 2 * j + 1] = in.readUnsignedShort();
                            }
                            table = more;
                        } else {
                            in.skipNBytes(innerLength);
                        }
                    }
                    names.add(name);
                    codes.add(code);
                    lines.add(table);
                }
            }
            // the class's attributes: its bootstrap methods, where a type switch's labels are
            List<int[]> bootstraps = new ArrayList<>();
            int attributes = in.readUnsignedShort();
            for (int a = 0; a < attributes; a++) {
                String attribute = utf8[in.readUnsignedShort()];
                int length = in.readInt();
                if (!attribute.equals("BootstrapMethods")) {
                    in.skipNBytes(length);
                    continue;
                }
                int n = in.readUnsignedShort();
                for (int b = 0; b < n; b++) {
                    int handle = in.readUnsignedShort();
                    int[] entry = new int[1 + in.readUnsignedShort()];
                    entry[0] = handle;
                    for (int k = 1; k < entry.length; k++) {
                        entry[k] = in.readUnsignedShort();
                    }
                    bootstraps.add(entry);
                }
            }
            List<Check> out = new ArrayList<>();
            for (int m = 0; m < names.size(); m++) {
                walk(self, names.get(m), codes.get(m), lines.get(m), tags, utf8, first, second, bootstraps, out);
            }
            return out;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void skipAttributes(DataInputStream in) throws IOException {
        int n = in.readUnsignedShort();
        for (int i = 0; i < n; i++) {
            in.readUnsignedShort();
            in.skipNBytes(in.readInt());
        }
    }

    /** The binary name a {@code CONSTANT_Class} entry names, or null for an array type. */
    private static String className(String[] utf8, int[] first, int classEntry) {
        String internal = utf8[first[classEntry]];
        return internal.startsWith("[") ? null : internal.replace('/', '.');
    }

    private static void walk(String self, String method, byte[] code, int[] lines, int[] tags, String[] utf8,
            int[] first, int[] second, List<int[]> bootstraps, List<Check> out) {
        List<int[]> ins = new ArrayList<>();
        for (int pc = 0; pc < code.length; pc += length(code, pc)) {
            ins.add(new int[] {pc, code[pc] & 0xFF});
        }
        for (int i = 0; i < ins.size(); i++) {
            int pc = ins.get(i)[0];
            int op = ins.get(i)[1];
            if (op == 0xC0 || op == 0xC1) {
                String type = className(utf8, first, u2(code, pc + 1));
                if (type != null) {
                    out.add(new Check(self, method, line(lines, pc), op == 0xC1 ? Kind.INSTANCEOF : Kind.CAST, type));
                }
            } else if (op == 0xBA) {
                int indy = u2(code, pc + 1);
                int[] bootstrap = bootstraps.get(first[indy]);
                int handle = bootstrap[0];
                int ref = second[handle];
                String owner = utf8[first[first[ref]]];
                String name = utf8[first[second[ref]]];
                if (owner.equals("java/lang/runtime/SwitchBootstraps") && name.equals("typeSwitch")) {
                    for (int k = 1; k < bootstrap.length; k++) {
                        if (tags[bootstrap[k]] == 7) {
                            String type = className(utf8, first, bootstrap[k]);
                            if (type != null) {
                                out.add(new Check(self, method, line(lines, pc), Kind.SWITCH_LABEL, type));
                            }
                        }
                    }
                }
            } else if (op == 0xB6 || op == 0xB7 || op == 0xB9) {
                // a getClass() call: the class its method reference names is the receiver's static type
                int ref = u2(code, pc + 1);
                int nat = second[ref];
                if (utf8[first[nat]].equals("getClass") && utf8[second[nat]].equals("()Ljava/lang/Class;")) {
                    String type = className(utf8, first, first[ref]);
                    if (type != null) {
                        out.add(new Check(self, method, line(lines, pc), Kind.GET_CLASS, type));
                    }
                }
            } else if (op == 0xB2) {
                // a named field compared by identity: x == Owner.FIELD, or Owner.FIELD == x
                if (followedBy(ins, code, utf8, first, second, i, 2, false)) {
                    String type = descriptorClass(utf8[second[second[u2(code, pc + 1)]]]);
                    if (type != null) {
                        out.add(new Check(self, method, line(lines, pc), Kind.IDENTITY, type));
                    }
                }
            } else if (op == 0x12 || op == 0x13) {
                int index = op == 0x12 ? code[pc + 1] & 0xFF : u2(code, pc + 1);
                if (tags[index] == 7 && followedBy(ins, code, utf8, first, second, i, 3, true)) {
                    String type = className(utf8, first, index);
                    if (type != null) {
                        out.add(new Check(self, method, line(lines, pc), Kind.CLASS_LITERAL, type));
                    }
                }
            }
        }
    }

    /** Whether one of the {@code within} instructions after {@code ins[i]} compares references ({@code if_acmpeq},
     *  {@code if_acmpne}), or, with {@code classTests}, tests with a {@code Class} ({@code isInstance}, {@code cast},
     *  {@code isAssignableFrom}, {@code equals}). */
    private static boolean followedBy(List<int[]> ins, byte[] code, String[] utf8, int[] first, int[] second, int i,
            int within, boolean classTests) {
        for (int k = i + 1; k <= i + within && k < ins.size(); k++) {
            int op = ins.get(k)[1];
            if (op == 0xA5 || op == 0xA6) {
                return true;
            }
            if (classTests && op == 0xB6) {
                int ref = u2(code, ins.get(k)[0] + 1);
                String owner = utf8[first[first[ref]]];
                String name = utf8[first[second[ref]]];
                if (owner.equals("java/lang/Class") && (name.equals("isInstance") || name.equals("cast")
                        || name.equals("isAssignableFrom") || name.equals("equals"))) {
                    return true;
                }
            }
        }
        return false;
    }

    /** The binary name a field descriptor names ({@code Lcom/legend/X;}), or null for a primitive or an array. */
    private static String descriptorClass(String descriptor) {
        return descriptor.startsWith("L") && descriptor.endsWith(";")
                ? descriptor.substring(1, descriptor.length() - 1).replace('/', '.') : null;
    }

    private static int u2(byte[] code, int at) {
        return ((code[at] & 0xFF) << 8) | (code[at + 1] & 0xFF);
    }

    private static int s4(byte[] code, int at) {
        return ((code[at] & 0xFF) << 24) | ((code[at + 1] & 0xFF) << 16) | ((code[at + 2] & 0xFF) << 8)
                | (code[at + 3] & 0xFF);
    }

    /** The source line of the instruction at {@code pc}: the line table's entry with the largest start at or before
     *  it. */
    private static int line(int[] table, int pc) {
        int best = -1;
        int line = 0;
        for (int i = 0; i < table.length; i += 2) {
            if (table[i] <= pc && table[i] > best) {
                best = table[i];
                line = table[i + 1];
            }
        }
        return line;
    }

    /** The length of the instruction at {@code pc} (JVMS chapter 6). */
    static int length(byte[] code, int pc) {
        int op = code[pc] & 0xFF;
        if (op == 0xAA) {
            int at = pc + 1 + ((4 - ((pc + 1) % 4)) % 4);
            int low = s4(code, at + 4);
            int high = s4(code, at + 8);
            return at + 12 + 4 * (high - low + 1) - pc;
        }
        if (op == 0xAB) {
            int at = pc + 1 + ((4 - ((pc + 1) % 4)) % 4);
            int pairs = s4(code, at + 4);
            return at + 8 + 8 * pairs - pc;
        }
        if (op == 0xC4) {
            return (code[pc + 1] & 0xFF) == 0x84 ? 6 : 4;
        }
        if (op <= 0x0F) {
            return 1;
        }
        if (op == 0x10 || op == 0x12 || (op >= 0x15 && op <= 0x19) || (op >= 0x36 && op <= 0x3A) || op == 0xA9
                || op == 0xBC) {
            return 2;
        }
        if (op == 0x11 || op == 0x13 || op == 0x14 || op == 0x84 || (op >= 0x99 && op <= 0xA8)
                || (op >= 0xB2 && op <= 0xB8) || op == 0xBB || op == 0xBD || op == 0xC0 || op == 0xC1 || op == 0xC6
                || op == 0xC7) {
            return 3;
        }
        if (op == 0xC5) {
            return 4;
        }
        if (op == 0xB9 || op == 0xBA || op == 0xC8 || op == 0xC9) {
            return 5;
        }
        if (op <= 0xC3) {
            return 1;
        }
        throw new IllegalArgumentException("opcode " + op + " at " + pc);
    }
}
