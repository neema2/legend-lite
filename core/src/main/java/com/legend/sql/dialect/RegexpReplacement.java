// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.sql.dialect;

import com.legend.sql.DialectCapability;
import com.legend.sql.SqlExpr;

import java.util.ArrayList;
import java.util.List;
import java.util.function.IntFunction;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * Pure's {@code regexpReplace} replacement, read into its parts for a dialect to write in its database's own syntax
 * (G12 of step 8's burn-down, 2026-11-30; register S458). {@link com.legend.sql.SqlFn#REGEXP_REPLACE}'s replacement
 * carries Pure's convention, which is Java's: legend-engine's native ({@code RegexpReplace}, READ in the pinned
 * sources) is {@code Pattern.compile(regexp).matcher(string).replaceAll(replacement)} (or {@code replaceFirst}), so
 * {@code $n} is a group (its first digit always, each digit after it while the number names a group the pattern has),
 * {@code ${name}} a named group and a backslash makes the next character itself. The databases spell a replacement
 * three ways (each read in its documentation, 2026-11-30): {@code \n} for a group of one digit and {@code \\} for a
 * backslash (DuckDB's and BigQuery's RE2, ClickHouse, MariaDB, Snowflake; Postgres too, its whole match {@code \&});
 * {@code $n} with a backslash escaping {@code $} and itself (MySQL's ICU, Trino); Java's own (H2, Databricks). SQLite
 * and MongoDB have none: their dialects compose the parts. A replacement that is no literal cannot be read here: a
 * dialect whose database's syntax is not Java's refuses it by name, never guessing.
 */
final class RegexpReplacement {

    /** A part of a replacement: text written as it is, or a group of the match ({@code 0} the whole match). */
    sealed interface Part permits Text, Group {
    }

    /** Text, each character itself. */
    record Text(String text) implements Part {
    }

    /** The text the match's group {@code number} matched; nothing where the group took no part. */
    record Group(int number) implements Part {
    }

    private RegexpReplacement() {
    }

    /** {@code replacement}, a call's literal replacement, read as Java's matcher reads it; {@code pattern} the call's
     *  pattern (read only for its groups); {@code database} names the database refused in a message. Refused by name:
     *  a replacement Java's matcher refuses (a trailing backslash, a {@code $} that names no group), and a group the
     *  pattern does not have (Java raises when the pattern matches; DuckDB's RE2 would answer the subject unchanged);
     *  the digits after a group's first, or a named group, where the pattern is no literal. */
    static List<Part> parts(String replacement, SqlExpr pattern, String database) {
        List<Part> parts = new ArrayList<>();
        StringBuilder text = new StringBuilder();
        int i = 0;
        while (i < replacement.length()) {
            char ch = replacement.charAt(i);
            if (ch == '\\') {
                if (i + 1 == replacement.length()) {
                    throw refused(database, replacement, "ends in a backslash, which escapes nothing");
                }
                text.append(replacement.charAt(i + 1));
                i += 2;
                continue;
            }
            if (ch != '$') {
                text.append(ch);
                i++;
                continue;
            }
            if (i + 1 == replacement.length()) {
                throw refused(database, replacement, "ends in a $ that names no group");
            }
            char next = replacement.charAt(i + 1);
            int group;
            if (next == '{') {
                int end = i + 2;
                while (end < replacement.length() && isNameCharacter(replacement.charAt(end))) {
                    end++;
                }
                if (end == i + 2 || end == replacement.length() || replacement.charAt(end) != '}'
                        || Character.isDigit(replacement.charAt(i + 2))) {
                    throw refused(database, replacement, "names a group no group's name can be");
                }
                group = namedGroup(pattern, replacement.substring(i + 2, end), replacement, database);
                i = end + 1;
            } else if (next >= '0' && next <= '9') {
                group = next - '0';
                i += 2;
                while (i < replacement.length() && replacement.charAt(i) >= '0' && replacement.charAt(i) <= '9') {
                    int wider = group * 10 + (replacement.charAt(i) - '0');
                    if (wider > groupCount(pattern, replacement, database)) {
                        break;
                    }
                    group = wider;
                    i++;
                }
            } else {
                throw refused(database, replacement, "holds a $ that names no group");
            }
            if (text.length() > 0) {
                parts.add(new Text(text.toString()));
                text.setLength(0);
            }
            parts.add(new Group(group));
        }
        if (text.length() > 0) {
            parts.add(new Text(text.toString()));
        }
        if (pattern instanceof SqlExpr.StringLit) {
            int most = 0;
            for (Part p : parts) {
                if (p instanceof Group g) {
                    most = Math.max(most, g.number());
                }
            }
            if (most > 0 && most > groupCount(pattern, replacement, database)) {
                throw refused(database, replacement, "names group " + most + ", and its pattern has "
                        + groupCount(pattern, replacement, database));
            }
        }
        return parts;
    }

    /** Whether the parts read a group of the match other than the whole match. */
    static boolean readsNumberedGroups(List<Part> parts) {
        for (Part p : parts) {
            if (p instanceof Group g && g.number() > 0) {
                return true;
            }
        }
        return false;
    }

    /** Whether the parts read the whole match. */
    static boolean readsTheMatch(List<Part> parts) {
        for (Part p : parts) {
            if (p instanceof Group g && g.number() == 0) {
                return true;
            }
        }
        return false;
    }

    /** The parts with each numbered group moved by {@code shift} (the groups a first-match form adds before the
     *  pattern's), and the whole match as group {@code match} (the group a first-match form wraps the pattern in;
     *  {@code 0} where it wraps it in none). */
    static List<Part> moved(List<Part> parts, int shift, int match) {
        List<Part> out = new ArrayList<>(parts.size());
        for (Part p : parts) {
            out.add(p instanceof Group g ? new Group(g.number() == 0 ? match : g.number() + shift) : p);
        }
        return out;
    }

    /** The parts in the backslash syntax: a group as {@code group} spells it, a backslash doubled, every other
     *  character itself. */
    static String backslashed(List<Part> parts, IntFunction<String> group) {
        StringBuilder out = new StringBuilder();
        for (Part p : parts) {
            switch (p) {
                case Text t -> out.append(t.text().replace("\\", "\\\\"));
                case Group g -> out.append(group.apply(g.number()));
            }
        }
        return out.toString();
    }

    /** A group as a backslash and its one digit, refused past 9 ({@code database}'s syntax reads one digit). */
    static IntFunction<String> oneDigit(String database) {
        return n -> {
            if (n > 9) {
                throw new DialectCapability("a regexp_replace replacement reading group " + n + " reached " + database
                        + ", whose replacement names groups 0 to 9 alone");
            }
            return "\\" + n;
        };
    }

    /** The parts in the dollar syntax (Java's, MySQL's ICU, Trino's): a group as {@code $n}, a digit right after one
     *  escaped so it joins no group's number, {@code $} and the backslash escaped. */
    static String dollared(List<Part> parts) {
        StringBuilder out = new StringBuilder();
        boolean afterGroup = false;
        for (Part p : parts) {
            switch (p) {
                case Text t -> {
                    for (int i = 0; i < t.text().length(); i++) {
                        char ch = t.text().charAt(i);
                        if (ch == '$' || ch == '\\' || i == 0 && afterGroup && ch >= '0' && ch <= '9') {
                            out.append('\\');
                        }
                        out.append(ch);
                    }
                    afterGroup = false;
                }
                case Group g -> {
                    out.append('$').append(g.number());
                    afterGroup = true;
                }
            }
        }
        return out.toString();
    }

    /** A literal pattern {@code pattern} compiled by Java's own regular expressions (Pure's), to read its groups. */
    private static Pattern compiled(SqlExpr pattern, String replacement, String database) {
        if (!(pattern instanceof SqlExpr.StringLit lit)) {
            throw new DialectCapability("a regexp_replace replacement " + quoted(replacement) + " whose groups are"
                    + " read by the pattern's (a digit after a group's, or a group's name), its pattern no literal,"
                    + " reached " + database);
        }
        try {
            return Pattern.compile(lit.value());
        } catch (PatternSyntaxException e) {
            throw new DialectCapability("a regexp_replace pattern Java's regular expressions (Pure's) do not read"
                    + " reached " + database + ": " + e.getDescription());
        }
    }

    private static int groupCount(SqlExpr pattern, String replacement, String database) {
        return compiled(pattern, replacement, database).matcher("").groupCount();
    }

    private static int namedGroup(SqlExpr pattern, String name, String replacement, String database) {
        Integer n = compiled(pattern, replacement, database).namedGroups().get(name);
        if (n == null) {
            throw refused(database, replacement, "names a group, " + name + ", its pattern does not have");
        }
        return n;
    }

    private static boolean isNameCharacter(char ch) {
        return ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9';
    }

    private static String quoted(String replacement) {
        return "'" + replacement + "'";
    }

    private static DialectCapability refused(String database, String replacement, String why) {
        return new DialectCapability("a regexp_replace replacement " + quoted(replacement) + " that " + why
                + " reached " + database + " (Pure reads a replacement as Java's matcher does)");
    }

    /** The refusal of a replacement that is no literal, on {@code database}, whose syntax is not Java's. */
    static DialectCapability notALiteral(String database) {
        return new DialectCapability("a regexp_replace replacement that is no literal reached " + database
                + ", whose replacement syntax is not Java's (Pure's): it is read here only where it is written");
    }
}
