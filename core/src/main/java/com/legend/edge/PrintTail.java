// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.compiler.spec.typed.TypedCInteger;
import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;

import java.util.List;

/**
 * THE TAIL OF A PRINT, COMPUTED IN JAVA AT A COMPATIBILITY DOOR (the edition program's step 8, 2026-11-26; the user's
 * words that day: "we saw toCSV-&gt;replace() and we should do that as one call at the end to replace newline in csv,
 * so maybe small set up string/count functions chained should all be in java"; the first member, {@code replace}, by
 * the user's ruling of 2026-11-24, "also do the replace in java too"). Where a program's last steps are a print the
 * door lifts ({@link PrintedRelations}) followed only by calls of this CLOSED SET with literal arguments, the door
 * takes the whole tail off the program: the text is upstream's, written in Java, and the tail is applied to it here,
 * so the database prints nothing and computes nothing over a text it did not write.
 *
 * <p>A member is a function of the text alone whose meaning here is exactly legend-pure's own Java for it (legend-pure
 * 5.99.0, {@code CompiledSupport} and {@code CoreHelper}, read 2026-11-26; the interpreter's natives call the same
 * {@code java.lang.String} methods), with no error case and nothing that depends on the machine it runs on. Left out,
 * each for that rule: {@code toUpper}/{@code toLower} (the JVM's default locale), {@code ltrim}/{@code rtrim}
 * (commons-lang's set of characters, not {@code trim}'s), {@code substring} (raises out of range), {@code split}
 * (a {@code StringTokenizer}, and it answers a list), {@code reverseString}, {@code size}, {@code toOne}, and the
 * functions legend-engine defines in Pure ({@code lpad}, {@code rpad}, {@code repeatString}). The user ruled the
 * set's seven members and the guard exception they need on 2026-11-26: "yes should add guard". They are pinned
 * ({@code PrintTailTest}): one is added with the user's word or not at all.
 *
 * <p>{@code replace} is {@link Replace}, the set's first member. {@code split} ({@link Split}) and a {@code +} with
 * literal Strings ({@link Joined}) are the eighth and ninth, by the user's words of 2026-11-29 (the print rule's item 4).
 * One function reads a printed LIST and not a text, so it is no record here: a plain {@code sort()} of the rows'
 * texts or of a split's pieces, by the same test ({@code PrintedRelations.PLAIN_SORT}; the user that day, "Let's
 * apply our tenet/rule for the sort case").
 *
 * <p>Java's answer is legend-pure's, which is not always lite's own SQL's for the same call: {@code length} counts
 * UTF-16 units where a database counts characters, and {@code trim} strips a line break at either end where lite's SQL
 * strips spaces alone (measured 2026-11-26 on DuckDB, H2 and SQLite, {@code PrintTailParityTest}). On the plain texts
 * a printed table holds the two agree for every member but {@code trim}: a CSV text ends with a line break, which
 * Java's {@code trim} strips, as legend-pure's does, and lite's SQL keeps.
 *
 * <p>A step answers a String, an Integer or a Boolean. Only a String can be read further, so a step that answers
 * another type is a tail's last: {@link #beneath} takes such a step at the root alone, which is what {@link #applied}'s
 * cast relies on.
 *
 * <p>Applied at the DOOR that lifted the print ({@code PrintedRelations.Side.answer}, {@code Lifted.answer}), from
 * the text the writer handed it; never by a result writer, which writes and computes nothing (the independent audit
 * of slice 2, 2026-11-26; {@code SystemArchitectureTest.noWriterDependsOnAPrintsTail}). At legend-pure's doors alone
 * for every member but {@code replace}: legend-engine's door lifts a relation's print with its replaces, as before
 * the set grew, since what legend-engine itself answers for another member after a relation's print has not been
 * asked of it ({@code PrintedRelations.lift}).
 */
public sealed interface PrintTail permits PrintTail.Replace, PrintTail.Length, PrintTail.Trim,
        PrintTail.StartsWith, PrintTail.EndsWith, PrintTail.Contains, PrintTail.IndexOf, PrintTail.Split,
        PrintTail.Joined {

    /** This step applied to {@code text}. */
    Object applied(String text);

    /** {@code replace(target, replacement)}: {@code String.replace} ({@code CompiledSupport.replace}), every
     *  occurrence, left to right, the target read as text and never as a pattern. The set's first member (the user's
     *  ruling of 2026-11-24, "also do the replace in java too"; it was {@code PureRelationText}'s nested record until
     *  2026-11-26). */
    record Replace(String target, String replacement) implements PrintTail {
        public Replace {
            java.util.Objects.requireNonNull(target, "target");
            java.util.Objects.requireNonNull(replacement, "replacement");
        }

        @Override
        public Object applied(String text) {
            return text.replace(target, replacement);
        }
    }

    /** {@code length()}: {@code String.length} ({@code CompiledSupport.length}), UTF-16 units as legend-pure counts. */
    record Length() implements PrintTail {
        @Override
        public Object applied(String text) {
            return (long) text.length();
        }
    }

    /** {@code trim()}: {@code String.trim} ({@code CoreHelper.trim}), every character up to U+0020 at either end. */
    record Trim() implements PrintTail {
        @Override
        public Object applied(String text) {
            return text.trim();
        }
    }

    /** {@code startsWith(prefix)}: {@code String.startsWith} ({@code CompiledSupport.startsWith}). */
    record StartsWith(String prefix) implements PrintTail {
        @Override
        public Object applied(String text) {
            return text.startsWith(prefix);
        }
    }

    /** {@code endsWith(suffix)}: {@code String.endsWith} ({@code CoreHelper.endsWith}). */
    record EndsWith(String suffix) implements PrintTail {
        @Override
        public Object applied(String text) {
            return text.endsWith(suffix);
        }
    }

    /** A String's {@code contains(part)}: {@code String.contains} ({@code CoreHelper.contains}). */
    record Contains(String part) implements PrintTail {
        @Override
        public Object applied(String text) {
            return text.contains(part);
        }
    }

    /** {@code indexOf(part)} and {@code indexOf(part, from)}: {@code String.indexOf} ({@code CompiledSupport.indexOf}),
     *  a UTF-16 index, -1 where absent; a {@code from} out of range is clamped by Java, never an error, and is read as
     *  an int as legend-pure reads it ({@code from.intValue()}). */
    record IndexOf(String part, @com.legend.base.Nullable Long from) implements PrintTail {
        @Override
        public Object applied(String text) {
            return (long) (from == null ? text.indexOf(part) : text.indexOf(part, from.intValue()));
        }
    }

    /** {@code split(token)}: legend-pure's own Java for it, a {@code java.util.StringTokenizer} over the text with
     *  {@code token} as its delimiters ({@code CompiledSupport.split}, and the interpreter's {@code Split}, read
     *  2026-11-29 in legend-pure 5.99.0): EACH CHARACTER of the token is a delimiter, and an empty piece is no piece
     *  (two delimiters side by side, or one at either end, give none). It answers the pieces, a list, so it is a
     *  tail's last step. The eighth member (the user, 2026-11-29, of {@code toCSV()->split(...)}: "isn't that exactly
     *  the same as the replace shape?"): left out on 2026-11-26 because it answers a list, which a lifted print could
     *  not then be; a test body's side can (the print rule's lines). Not lifted at a query's door
     *  ({@code PrintedRelations.lift}). */
    record Split(String token) implements PrintTail {
        public Split {
            java.util.Objects.requireNonNull(token, "token");
        }

        @Override
        public Object applied(String text) {
            List<String> pieces = new java.util.ArrayList<>();
            java.util.StringTokenizer tokenizer = new java.util.StringTokenizer(text, token);
            while (tokenizer.hasMoreTokens()) {
                pieces.add(tokenizer.nextToken());
            }
            return List.copyOf(pieces);
        }
    }

    /** {@code 'before' + <the text> + 'after'}: a String's {@code +} with literal Strings alone around the text
     *  (AGENTS.md, the print rule's item 4: "{@code +} with literals"; the user's ruling of 2026-11-29). Pure reads a
     *  run of {@code +} over Strings as {@code plus(String[*])}, whose Java in legend-pure appends each String in the
     *  order written ({@code CompiledSupport.plus}, the interpreter's {@code Plus}: a {@code StringBuilder}); so the
     *  literals before the text and the literals after it, each joined as written. A {@code +} with another computed
     *  text is no member: that text is the database's. */
    record Joined(String before, String after) implements PrintTail {
        public Joined {
            java.util.Objects.requireNonNull(before, "before");
            java.util.Objects.requireNonNull(after, "after");
        }

        @Override
        public Object applied(String text) {
            return before + text + after;
        }
    }

    /** A call read as a step with the text it is applied to. */
    record Read(PrintTail step, TypedSpec text) {
    }

    /** {@code c} read as a {@link Joined} over the one element of its run that is no literal, or null: a String
     *  {@code +} whose run holds exactly one such element, every other a String literal. */
    static @com.legend.base.Nullable Read joined(TypedNativeCall c) {
        if (!com.legend.builtin.Pure.AT_STRING_PLUS.contains(c.callee().id()) || c.args().size() != 1
                || !(c.args().get(0) instanceof com.legend.compiler.spec.typed.TypedCollection run)) {
            return null;
        }
        StringBuilder before = new StringBuilder();
        StringBuilder after = new StringBuilder();
        TypedSpec text = null;
        for (TypedSpec element : run.elements()) {
            if (element instanceof TypedCString literal) {
                (text == null ? before : after).append(literal.value());
            } else if (text == null) {
                text = element;
            } else {
                return null;
            }
        }
        return text == null ? null : new Read(new Joined(before.toString(), after.toString()), text);
    }

    /** What a tail that ends in a {@link Split} answers: the text's pieces, a list of Strings. */
    static final String STRINGS = "String*";

    /** The Pure type a tail of {@code steps} answers over a text: the last step's, a String's where there is none
     *  ({@link #STRINGS} for a list of them). */
    static String answers(List<PrintTail> steps) {
        if (steps.isEmpty()) {
            return "String";
        }
        return switch (steps.get(steps.size() - 1)) {
            case PrintTail.Replace r -> "String";
            case Trim t -> "String";
            case Joined j -> "String";
            case Length l -> "Integer";
            case IndexOf i -> "Integer";
            case StartsWith s -> "Boolean";
            case EndsWith e -> "Boolean";
            case Contains c -> "Boolean";
            case Split s -> STRINGS;
        };
    }

    /** {@code text} with {@code steps} applied in the program's order. */
    static Object applied(String text, List<PrintTail> steps) {
        Object out = text;
        for (PrintTail step : steps) {
            // only a String is read further: the reader below (beneath) takes no step above one that answers another
            // type
            out = step.applied((String) out);
        }
        return out;
    }

    /** One call read as a step of the set over its first argument, or null: a call outside the set, or one whose
     *  other arguments are not literals. The call is known by its resolved declaration, one of legend-pure's string
     *  natives in the catalog ({@code builtin.Pure}); a collection's {@code contains} and {@code indexOf} are other
     *  declarations. */
    static @com.legend.base.Nullable PrintTail step(TypedNativeCall c) {
        List<TypedSpec> a = c.args();
        com.legend.model.FunctionId id = c.callee().id();
        if (a.size() == 1) {
            return id.equals(Declared.LENGTH) ? new Length()
                    : id.equals(Declared.TRIM) || id.equals(Declared.ENGINES_TRIM) ? new Trim() : null;
        }
        if (a.size() == 2 && a.get(1) instanceof TypedCString s) {
            if (id.equals(Declared.STARTS_WITH)) {
                return new StartsWith(s.value());
            }
            if (id.equals(Declared.ENDS_WITH)) {
                return new EndsWith(s.value());
            }
            if (id.equals(Declared.CONTAINS)) {
                return new Contains(s.value());
            }
            if (id.equals(Declared.INDEX_OF)) {
                return new IndexOf(s.value(), null);
            }
            if (id.equals(Declared.SPLIT)) {
                return new Split(s.value());
            }
            return null;
        }
        if (a.size() == 3 && a.get(1) instanceof TypedCString s) {
            if (id.equals(Declared.REPLACE)
                    && a.get(2) instanceof TypedCString with) {
                return new PrintTail.Replace(s.value(), with.value());
            }
            if (id.equals(Declared.INDEX_OF_FROM)
                    && a.get(2) instanceof TypedCInteger from
                    && (from.value() instanceof Long || from.value() instanceof Integer)) {
                return new IndexOf(s.value(), from.value().longValue());
            }
        }
        return null;
    }

    /** The set's declarations, each identity computed once: legend-pure's string natives, from the catalog. */
    final class Declared {
        private Declared() {
        }

        static final com.legend.model.FunctionId REPLACE =
                com.legend.model.FunctionId.of(com.legend.builtin.Pure.REPLACE__STRING_1__STRING_1__STRING_1);
        static final com.legend.model.FunctionId LENGTH =
                com.legend.model.FunctionId.of(com.legend.builtin.Pure.LENGTH__STRING_1);
        static final com.legend.model.FunctionId TRIM =
                com.legend.model.FunctionId.of(com.legend.builtin.Pure.TRIM__STRING_1);
        /** legend-engine's {@code trim} as the type-checker writes it in its edition (P2, 2026-12-02): after a print it
         *  is the test's own code, Pure's trim (the audit of the proof, B1). */
        static final com.legend.model.FunctionId ENGINES_TRIM =
                com.legend.model.FunctionId.of(com.legend.builtin.Pure.TRIM_AS_THE_DATABASE__STRING_1);
        static final com.legend.model.FunctionId STARTS_WITH =
                com.legend.model.FunctionId.of(com.legend.builtin.Pure.STARTS_WITH__STRING_1__STRING_1);
        static final com.legend.model.FunctionId ENDS_WITH =
                com.legend.model.FunctionId.of(com.legend.builtin.Pure.ENDS_WITH__STRING_1__STRING_1);
        static final com.legend.model.FunctionId CONTAINS =
                com.legend.model.FunctionId.of(com.legend.builtin.Pure.CONTAINS__STRING_1__STRING_1);
        static final com.legend.model.FunctionId INDEX_OF =
                com.legend.model.FunctionId.of(com.legend.builtin.Pure.INDEX_OF__STRING_1__STRING_1);
        static final com.legend.model.FunctionId SPLIT =
                com.legend.model.FunctionId.of(com.legend.builtin.Pure.SPLIT__STRING_1__STRING_1);
        static final com.legend.model.FunctionId INDEX_OF_FROM =
                com.legend.model.FunctionId.of(com.legend.builtin.Pure.INDEX_OF__STRING_1__STRING_1__INTEGER_1);
    }

    /** {@code e} beneath its tail, each step added to {@code steps} in the program's order; {@code e} itself where its
     *  root is no step of the set. A step that answers no String is taken only at the root. */
    static TypedSpec beneath(TypedSpec e, List<PrintTail> steps) {
        TypedSpec last = e;
        while (last instanceof TypedNativeCall c && !c.args().isEmpty()) {
            PrintTail step = step(c);
            Read read = step != null ? new Read(step, c.args().get(0)) : joined(c);
            if (read == null || (!steps.isEmpty() && !answers(List.of(read.step())).equals("String"))) {
                break;
            }
            steps.add(0, read.step());
            last = read.text();
        }
        return last;
    }
}
