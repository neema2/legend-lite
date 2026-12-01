// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.compiler.element.type.Type;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import com.legend.sql.SqlType;

import java.util.List;
import java.util.Objects;

/**
 * R2's SQL-side canonical scalar render (docs/CANONICAL_FORM_SPEC.md
 * §2): the DATABASE computes the byte-channel text — tenet #1, the
 * render IS the semantic work; Java's only remaining act on a verdict
 * is comparing two DB-computed byte strings. The kind comes from the
 * STAMP (types drive construction — never runtime sniffing), and every
 * rule mirrors the host reference render ({@code CanonicalForm}), the
 * pair the divergence census holds together.
 *
 * <p>Returns null for kinds the SQL channel does not (yet) claim —
 * the caller falls back to the host lattice and the decline is
 * counted, never silent.
 */
public final class CanonicalRenderSql {

    /** A PRESENT NULL CELL in the judges' canon: the bare, unquoted token {@code null} (census C5's step C, C-2,
     *  2026-11-17, the orchestrator's ruling (B)) -- every String canon is quoted, so the token is disjoint from any
     *  string, the way JSON tells null from "null". An ABSENT element is SQL NULL, a different thing by construction. */
    public static final String NULL_CELL = "null";

    /** A present null cell's VALUE on the wire, where an expected side holds one (a String literal of it, step 9):
     *  a marker no expected String is written as (U+2400, the symbol for null), read back by the canon as
     *  {@link #NULL_CELL} and by the host judge as the null cell it stands for. */
    public static final String NULL_CELL_WIRE = com.legend.sql.SqlExpr.NULL_CELL_WIRE;


    private CanonicalRenderSql() {
    }

    /** A grid's rows as its fetch egresses them ({@code Fold.conformValueEgress} on the grid lane): the values a grid's
     *  canon is spelled from (step 9's S10, 2026-11-30: the entry the test runner's canon wrap reads, so the lowering's
     *  fold stays its own). */
    public static com.legend.sql.SqlSelect gridEgress(com.legend.sql.SqlSelect s) {
        return Fold.conformValueEgress(s, LiteralSpelling.ValueLane.GRID_FETCH);
    }

    /** A Float-declared cell as its canon reads it ({@link LiteralSpelling}'s rule 2 conversion, the same entry). */
    public static SqlExpr declaredDouble(SqlExpr v) {
        return LiteralSpelling.declaredDouble(v);
    }

    /** The canon of a tagged root's slot of kind {@code kind} (a mixed selection's winner,
     *  docs/RESULTS_AND_RENDERERS_2026_10_22.md section 5a): the literal of its kind, a DateTime at its WRITTEN precision
     *  (the kind DateTime(n): a literal's digits, a relation cell's nine) at exactly those digits, as its literal spells
     *  (the spelling carrier's identity canon kept them; the TIMESTAMP's trimmed text would equate .000 with none, which
     *  Pure does not: A1). The same entry. */
    public static SqlExpr slotCanon(SqlExpr ref, String kind) {
        Integer digits = MixedEncoding.writtenDigits(kind);
        return digits != null ? LiteralSpelling.dateTimeLiteralAt(ref, digits)
                : Objects.requireNonNull(literalCanon(ref, MixedEncoding.kindType(kind)));
    }

    /** Canonical VARCHAR of a scalar value expression, by STAMPED kind. */
    /** Canon LEAF spellings live in {@link LiteralSpelling} (F10
     * proper slice 1 — one grammar owner); this name survives as the
     * verdict lane's entry. */
    public static @com.legend.base.Nullable SqlExpr scalarCanon(SqlExpr v, Type t) {
        return LiteralSpelling.leaf(v, t);
    }

    /** F13 — the IDENTITY canon of an instance whose layout carries the
     * synthetic {@code __id}: {@code {_type, _id}}, JSON-framed like the
     * keyed canon. Null when the layout has no identity field (Any/
     * variant wire trees, layoutless classes). */
    public static @com.legend.base.Nullable SqlExpr identityCanon(SqlExpr v,
            String fqn, SqlType layout) {
        String idField = com.legend.compiler.element.ClassLayouts
                .SYNTHETIC_ID;
        if (!(layout instanceof SqlType.Struct st) || st.fields().stream()
                .noneMatch(f -> idField.equals(f.name()))) {
            return null;
        }
        return new SqlExpr.Case(List.of(new SqlExpr.Case.When(
                SqlExpr.Call.of(SqlFn.IS_NULL, v),
                new SqlExpr.NullLit())),
                identityText(trackedId(v), new SqlExpr.StringLit(fqn)), SqlExpr.Reason.PRINT);
    }

    /** An identity as Pure's {@code %r} prints an object, {@code <id instanceOf T>}: the canon of a keyless
     *  instance at every site (a struct's value, a construction, a JSON slot), so two identities compare as before
     *  -- one text against another -- and a failing assert's message reads upstream's (2026-11-03, the database judge
     *  on par with the host: the canon was the JSON {@code {"_type", "_id"}}, which the message printed). */
    static SqlExpr identityText(SqlExpr id, SqlExpr type) {
        return SqlExpr.Call.of(SqlFn.CONCAT, new SqlExpr.StringLit("<"),
                new SqlExpr.Cast(id, SqlType.Scalar.VARCHAR, SqlExpr.Reason.PRINT), new SqlExpr.StringLit(" instanceOf "), type,
                new SqlExpr.StringLit(">"));
    }

    /** An object's identity where it is read (compared, printed): an object whose evaluations the product does not
     *  track carries none (docs/OBJECT_IDENTITY_2026_10_20.md §4, {@code Lowerer.objectId}), and reading it raises by
     *  name rather than answer by a shared or absent id. */
    static SqlExpr trackedId(SqlExpr object) {
        return tracked(new SqlExpr.StructGet(object, com.legend.compiler.element.ClassLayouts.SYNTHETIC_ID));
    }

    private static SqlExpr tracked(SqlExpr id) {
        return new SqlExpr.Case(List.of(new SqlExpr.Case.When(SqlExpr.Call.of(SqlFn.IS_NULL, id),
                SqlExpr.Call.of(SqlFn.ERROR, new SqlExpr.StringLit(UNTRACKED)))), id, SqlExpr.Reason.PRINT);
    }

    static final String UNTRACKED = "an object's identity is read where the product does not track it: an object read"
            + " from a store, built in a fold's reducer, or named by a lambda body's let and read inside a nested lambda"
            + " (docs/OBJECT_IDENTITY_2026_10_20.md §4)";

    /** F13c — instance equality's ONE canon (the in-SQL eq/equal arm's
     * entry): keyed classes render their key tree ({@code instanceCanon},
     * the X5 relation), keyless classes their identity. Null =
     * unclaimable shape (the caller keeps its legacy behavior). */
    static @com.legend.base.Nullable SqlExpr instanceEqualityCanon(SqlExpr v,
            com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys
                    keys,
            String fqn, SqlType layout) {
        return keys == null ? identityCanon(v, fqn, layout)
                : instanceCanon(v, keys, layout);
    }

    /**
     * X5 — the KEYED-INSTANCE canon: {@code Fqn(k1, k2, ...)} over the
     * struct column's key fields, in the model's key order. The
     * SPELLING of each leaf comes from the struct LAYOUT's field SQL
     * type (the layout was built from the concrete lowered values, so
     * it carries what the erased ClassType stamp cannot — the V11
     * doctrine: SQL types pick the recipe, runtime values gate the
     * rule); each leaf is KIND-TAGGED ('i:8' vs 'd:8') so cross-kind
     * key values can never byte-collide — the engine's same-primitive-
     * kind rule one level down. An empty [0..1] key value renders '[]'
     * (the engine compares key VALUE COLLECTIONS — empty equals
     * empty); a NULL instance cell stays NULL (EMPTY side semantics).
     * Null = unclaimed shape (to-many key, unknown field, unclaimable
     * leaf kind) — the caller declines, counted.
     */
    /** A key collection's element, {@code __e}, typed as the collection's element. */
    private static SqlExpr element(SqlType type) {
        return SqlExpr.Column.of(null, "__e", type, true, com.legend.sql.OutputCol.Origin.DERIVED);
    }

    /** The class an object IS, where its record carries it (the object layouts' own field: an object declared its
     *  parent's class is the class it was built as); the class it is declared where its record carries none (an
     *  object read from a store). The run-time class is part of the value (the equality rule). */
    private static SqlExpr classItIs(SqlExpr v, com.legend.compiler.element.EqualityKeys keys, SqlType layout) {
        return layout instanceof SqlType.Struct st && st.fields().stream().anyMatch(f ->
                com.legend.compiler.element.ClassLayouts.SYNTHETIC_TYPE.equals(f.name()))
                ? SqlExpr.StructGet.of(v, com.legend.compiler.element.ClassLayouts.SYNTHETIC_TYPE)
                : new SqlExpr.StringLit(keys.classFqn());
    }

    public static @com.legend.base.Nullable SqlExpr instanceCanon(SqlExpr v,
            com.legend.compiler.element.EqualityKeys keys, SqlType layout) {
        // the BARE-ARRAY carrier (List<T>): the SQL value IS the one
        // to-many key's collection (PureSql — List travels as an array,
        // never a struct), so the key reads the value itself
        if (layout instanceof SqlType.Array at
                && keys.keys().size() == 1 && keys.keys().get(0).many()) {
            var k = keys.keys().get(0);
            // the element typed as the list's (a dialect carrying a struct as JSON reads its fields by their types)
            SqlExpr leaf = taggedLeaf(element(at.element()),
                    at.element(), k.nested());
            if (leaf == null) {
                return null;
            }
            SqlExpr leaves = SqlExpr.Call.of(SqlFn.LIST_TRANSFORM, v,
                    new SqlExpr.Lambda(List.of("__e"), leaf));
            SqlExpr arr = SqlExpr.Call.of(SqlFn.COALESCE, leaves, emptyLike(leaves));
            return new SqlExpr.Case(List.of(new SqlExpr.Case.When(
                    SqlExpr.Call.of(SqlFn.IS_NULL, v),
                    new SqlExpr.NullLit())),
                    new SqlExpr.JsonObject(List.of(
                            new SqlExpr.StringLit("_type"),
                            new SqlExpr.StringLit(keys.classFqn()),
                            new SqlExpr.StringLit(k.name()), arr)), SqlExpr.Reason.PRINT);
        }
        if (!(layout instanceof SqlType.Struct st)) {
            return null;
        }
        // JSON is the FRAMING, never the SPELLING (user ruling
        // 2026-08-22): every leaf value is OUR canonical string —
        // json_object contributes structure and escaping only, so
        // distinct key values can never collide ('a, b' vs 'a','b' —
        // the concat-framing ambiguity class is dead here). '_type'
        // carries the classifier FQN in the bytes themselves (the
        // engine's classifier-must-match rule rides the text, not just
        // the stamp gate). Nested keyed instances nest as JSON objects
        // (JSON-typed values embed structurally, no double-escaping);
        // to-many keys (List.values) are arrays of leaf canons via
        // list_transform — the engine compares key value COLLECTIONS
        // under the ordered list rule, which is exactly JSON array
        // equality over the element texts.
        List<SqlExpr> kv = new java.util.ArrayList<>();
        kv.add(new SqlExpr.StringLit("_type"));
        kv.add(classItIs(v, keys, layout));
        for (var k : keys.keys()) {
            SqlType ft = st.fields().stream()
                    .filter(f -> f.name().equals(k.name()))
                    .map(SqlType.Struct.Field::type)
                    .findFirst().orElse(null);
            SqlExpr field = new SqlExpr.StructGet(v, k.name());
            SqlExpr c;
            if (k.many()) {
                SqlType elem = ft instanceof SqlType.Array at
                        ? at.element() : null;
                SqlExpr leaf = elem == null ? null
                        : taggedLeaf(element(elem),
                                elem, k.nested());
                if (leaf == null) {
                    return null;
                }
                // NULL and empty are both the EMPTY key collection
                // (engine: empty equals empty) — normalize to []
                SqlExpr leaves = SqlExpr.Call.of(SqlFn.LIST_TRANSFORM, field,
                        new SqlExpr.Lambda(List.of("__e"), leaf));
                c = SqlExpr.Call.of(SqlFn.COALESCE, leaves, emptyLike(leaves));
            } else if (ft == null) {
                return null;
            } else {
                c = taggedLeaf(field, ft, k.nested());
                if (c == null) {
                    return null;
                }
                // an empty [0..1] key value is the EMPTY collection —
                // renderSide '[]' (engine: empty equals empty)
                c = SqlExpr.Call.of(SqlFn.COALESCE, c,
                        new SqlExpr.StringLit("[]"));
            }
            kv.add(new SqlExpr.StringLit(k.name()));
            kv.add(c);
        }
        return new SqlExpr.Case(List.of(new SqlExpr.Case.When(
                SqlExpr.Call.of(SqlFn.IS_NULL, v),
                new SqlExpr.NullLit())),
                new SqlExpr.JsonObject(kv), SqlExpr.Reason.PRINT);
    }

    /** F12 — the MAP canon: entry texts {@code [kLeaf, vLeaf]} built
     * per key (map_extract pairs each key with its value), SORTED (the
     * engine's order-insensitive mapEquals becomes byte-decidable),
     * JSON-framed with the carrier fqn. Leaf spellings are pure
     * literals (quoted strings end unambiguously, so the entry text
     * cannot collide across different key/value splits). Key and value
     * kinds come from the MAP layout's static types; an unclaimable
     * kind declines, counted. */
    public static @com.legend.base.Nullable SqlExpr mapCanon(SqlExpr v,
            SqlType layout, String fqn) {
        if (!(layout instanceof SqlType.Map mt)) {
            return null;
        }
        SqlExpr k = SqlExpr.Column.derived(null, "__k");
        SqlExpr kLeaf = taggedLeaf(k, mt.key(), null);
        SqlExpr vLeaf = taggedLeaf(valueAtKey(v), mt.value(), null);
        if (kLeaf == null || vLeaf == null) {
            return null;
        }
        SqlExpr entry = SqlExpr.Call.of(SqlFn.CONCAT,
                SqlExpr.Call.of(SqlFn.CONCAT,
                        SqlExpr.Call.of(SqlFn.CONCAT,
                                new SqlExpr.StringLit("["), kLeaf),
                        new SqlExpr.StringLit(", ")),
                SqlExpr.Call.of(SqlFn.CONCAT, vLeaf,
                        new SqlExpr.StringLit("]")));
        SqlExpr entries = sortedEntries(v, entry);
        return new SqlExpr.Case(List.of(new SqlExpr.Case.When(
                SqlExpr.Call.of(SqlFn.IS_NULL, v),
                new SqlExpr.NullLit())),
                new SqlExpr.JsonObject(List.of(
                        new SqlExpr.StringLit("_type"),
                        new SqlExpr.StringLit(fqn),
                        new SqlExpr.StringLit("entries"), entries)), SqlExpr.Reason.PRINT);
    }

    /** A map's entries sorted, each {@code entry}, an expression over the key, {@code __k} (and the map): the one
     *  reading of a map's entries in key order, its canon's and its typed member's (VerdictSql.typedCollections). */
    static SqlExpr sortedEntries(SqlExpr map, SqlExpr entry) {
        return SqlExpr.Call.of(SqlFn.LIST_SORT, SqlExpr.Call.of(SqlFn.LIST_TRANSFORM,
                SqlExpr.Call.of(SqlFn.MAP_KEYS, map), new SqlExpr.Lambda(List.of("__k"), entry)));
    }

    /** A map's value at the key {@code __k}, its entry's ({@link #sortedEntries}). */
    static SqlExpr valueAtKey(SqlExpr map) {
        return SqlExpr.Call.of(SqlFn.LIST_GET, SqlExpr.Call.of(SqlFn.MAP_EXTRACT, map,
                SqlExpr.Column.derived(null, "__k")), new SqlExpr.IntLit(1));
    }

    /** One key LEAF: a nested keyed instance recurses (JSON-typed,
     * nests structurally); a scalar renders as PURE'S OWN LITERAL
     * SPELLING ({@link #literalCanon}). */
    private static @com.legend.base.Nullable SqlExpr taggedLeaf(SqlExpr field,
            SqlType ft,
            com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys
                    nested) {
        // F10 proper: a constructed instance carries its own canon
        // (__canon, stamped at its construction site) — a nested struct
        // contributes it directly, a JSON-carried one through its object
        if (ft instanceof SqlType.Struct st && hasCanonField(st)) {
            return SqlExpr.StructGet.of(field,
                    com.legend.compiler.element.ClassLayouts.SYNTHETIC_CANON);
        }
        if (ft == SqlType.Scalar.JSON) {
            return jsonSlotCanon(field, false);
        }
        if (nested != null) {
            return instanceCanon(field, nested, ft);
        }
        Type kind = Type.kindOfSqlType(ft);
        if (kind == null) {
            return null;
        }
        // (a Decimal key by its NUMBER, at one scale, so two writings of one value are one key: 1.0D and 1.00D --
        // the equality rule; until 2026-11-28 the key was its text at its own scale, and two lists of such objects
        // were never equal)
        SqlExpr lit = literalCanon(byItsNumber(field, ft, kind), kind);
        // a NULL field canons NULL like a JSON-carried one (the caller's
        // coalesce spells both '[]'): DuckDB's concat swallows a NULL
        // operand, so an unguarded String spelling read '' — the NULL
        // parentName of pair($r.values->at(0), $r.values->at(1)) beside
        // the expected ^TDSNull() (bucket 9)
        return lit == null ? null : new SqlExpr.Case(List.of(new SqlExpr.Case.When(
                SqlExpr.Call.of(SqlFn.IS_NULL, field), new SqlExpr.NullLit())), lit, SqlExpr.Reason.PRINT);
    }

    /** The EMPTY key collection (NULL and empty both normalize to it; InstanceEquality's collections of canons too). */
    static SqlExpr emptyArray() {
        return new SqlExpr.ArrayLit(List.of());
    }

    /** The empty list of {@code list}'s type (a dialect that types every list literal reads it), else untyped. */
    private static SqlExpr emptyLike(SqlExpr list) {
        return list.type() instanceof com.legend.sql.TypeFact.Typed t && t.type() instanceof SqlType.Array
                ? new SqlExpr.Cast(emptyArray(), t.type(), SqlExpr.Reason.PRINT) : emptyArray();
    }

    public static boolean hasCanonField(SqlType.Struct st) {
        return st.fields().stream().anyMatch(f ->
                com.legend.compiler.element.ClassLayouts.SYNTHETIC_CANON.equals(f.name()));
    }

    /**
     * F10 proper — the canon a CONSTRUCTION site stamps into its
     * instance's {@code __canon} field, from the sibling fields: a keyed
     * class renders its key tree ({@code _type} + keys, the
     * {@link #instanceCanon} framing) with each key value's canon read
     * off the value itself — a nested constructed instance contributes
     * its OWN {@code __canon} (built before its parent, so recursive
     * polymorphic shapes stay finite), a JSON-carried one the
     * {@code __canon} in its object (an object without one is its
     * identity), a scalar its literal spelling; a keyless class is its
     * identity. An unclaimable leaf marks {@link #TREE_MARKER}: the
     * verdict declines the pair, never guesses.
     */
    public static SqlExpr constructionCanon(List<SqlExpr.StructLit.Field> fields,
            com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys keys,
            String classFqn) {
        java.util.Map<String, SqlExpr.StructLit.Field> byName = new java.util.LinkedHashMap<>();
        for (SqlExpr.StructLit.Field f : fields) {
            byName.put(f.name(), f);
        }
        if (keys == null) {
            SqlExpr.StructLit.Field idF = byName.get(
                    com.legend.compiler.element.ClassLayouts.SYNTHETIC_ID);
            return identityText(idF == null ? new SqlExpr.StringLit("null") : idF.value(),
                    new SqlExpr.StringLit(classFqn));
        }
        List<SqlExpr> kv = new java.util.ArrayList<>();
        kv.add(new SqlExpr.StringLit("_type"));
        kv.add(new SqlExpr.StringLit(keys.classFqn()));
        for (var k : keys.keys()) {
            SqlExpr.StructLit.Field f = byName.get(k.name());
            SqlExpr c;
            if (f == null) {
                c = new SqlExpr.StringLit(TREE_MARKER);
            } else {
                // the VALUE's own type first (the layout is value-built:
                // a JSON-declared Any slot holding a VARCHAR spells as the
                // string it is); the declared slot only for an untyped value
                SqlType ft = f.value().type() instanceof com.legend.sql.TypeFact.Typed tt
                        ? tt.type() : f.declared();
                if (k.many()) {
                    SqlType elem = ft instanceof SqlType.Array at ? at.element() : null;
                    c = elem == null ? new SqlExpr.StringLit(TREE_MARKER)
                            : SqlExpr.Call.of(SqlFn.COALESCE,
                                    SqlExpr.Call.of(SqlFn.LIST_TRANSFORM, f.value(),
                                            new SqlExpr.Lambda(List.of("__e"),
                                                    valueCanon(SqlExpr.Column.derived(null, "__e"),
                                                            elem, k))),
                                    emptyArray());
                } else {
                    c = SqlExpr.Call.of(SqlFn.COALESCE,
                            valueCanon(f.value(), ft, k),
                            new SqlExpr.StringLit("[]"));
                }
            }
            kv.add(new SqlExpr.StringLit(k.name()));
            kv.add(c);
        }
        return new SqlExpr.JsonObject(kv);
    }

    /** One value's canon by its CARRIER (the construction-site rule). */
    private static SqlExpr valueCanon(SqlExpr v, @com.legend.base.Nullable SqlType t,
            com.legend.compiler.element.EqualityKeys.Key k) {
        var nested = k.nested();
        if (t instanceof SqlType.Struct st) {
            if (hasCanonField(st)) {
                return SqlExpr.StructGet.of(v,
                        com.legend.compiler.element.ClassLayouts.SYNTHETIC_CANON);
            }
            SqlExpr c = nested == null ? null : instanceCanon(v, nested, st);
            return c == null ? new SqlExpr.StringLit(TREE_MARKER) : c;
        }
        if (t == SqlType.Scalar.JSON) {
            return jsonSlotCanon(v, k.objectOnly());
        }
        Type kind = t == null ? null : Type.kindOfSqlType(t);
        // (a Decimal key by its NUMBER, at one scale, as taggedLeaf's: 1.0D and 1.00D are one key)
        SqlExpr lit = kind == null ? null : literalCanon(byItsNumber(v, t, kind), kind);
        if (lit == null) {
            return new SqlExpr.StringLit(TREE_MARKER);
        }
        // a NULL slot canons NULL like the JSON-carried slot does (the
        // caller's coalesce spells both '[]'): DuckDB's concat swallows a
        // NULL operand, so an unguarded String spelling read '' — a
        // NULL parentName beside the expected ^TDSNull() (bucket 9)
        return new SqlExpr.Case(List.of(new SqlExpr.Case.When(
                SqlExpr.Call.of(SqlFn.IS_NULL, v), new SqlExpr.NullLit())), lit, SqlExpr.Reason.PRINT);
    }

    /** A JSON-carried slot's canon: NULL stays NULL; an OBJECT is the
     * {@code __canon} its constructor stamped (an object without one —
     * a producer outside the construction sites — is its identity,
     * {@code _type} + {@code _id}); a scalar takes the Any-cell spelling —
     * except in an {@code objectOnly} slot (declared as a model class), where
     * no primitive can arrive: there a non-object is the unclaimable marker,
     * declined, instead of six primitive spellings that can never run. */
    private static SqlExpr jsonSlotCanon(SqlExpr v, boolean objectOnly) {
        SqlExpr canon = SqlExpr.Call.of(SqlFn.VARIANT_GET, v,
                new SqlExpr.StringLit(com.legend.compiler.element.ClassLayouts.SYNTHETIC_CANON));
        SqlExpr type = new SqlExpr.Cast(SqlExpr.Call.of(SqlFn.VARIANT_GET, v,
                new SqlExpr.StringLit(com.legend.compiler.element.ClassLayouts.SYNTHETIC_TYPE)),
                SqlType.Scalar.VARCHAR, SqlExpr.Reason.PRINT);
        SqlExpr id = new SqlExpr.Cast(SqlExpr.Call.of(SqlFn.VARIANT_GET, v,
                new SqlExpr.StringLit(com.legend.compiler.element.ClassLayouts.SYNTHETIC_ID)),
                SqlType.Scalar.VARCHAR, SqlExpr.Reason.PRINT);
        SqlExpr identity = identityText(tracked(id), type);
        return new SqlExpr.Case(List.of(
                new SqlExpr.Case.When(SqlExpr.Call.of(SqlFn.IS_NULL, v),
                        new SqlExpr.NullLit()),
                // the object arm is TEXT like every other arm: DuckDB types a
                // CASE by its JSON arm and PARSES the text arms as JSON
                // (a quoted 'ROOT' string canon raised Malformed JSON —
                // selfJoin::testSelfJoinPropertyMapping, bucket 9)
                new SqlExpr.Case.When(isKind(SqlExpr.Call.of(SqlFn.JSON_TYPE, v), com.legend.sql.JsonKind.OBJECT),
                        new SqlExpr.Cast(SqlExpr.Call.of(SqlFn.COALESCE, canon, identity),
                                SqlType.Scalar.VARCHAR, SqlExpr.Reason.PRINT))),
                objectOnly ? new SqlExpr.Case(List.of(new SqlExpr.Case.When(
                        isKind(SqlExpr.Call.of(SqlFn.JSON_TYPE, v), com.legend.sql.JsonKind.NULL),
                        new SqlExpr.StringLit("'" + NULL_CELL_WIRE + "'"))),
                        new SqlExpr.StringLit(TREE_MARKER), SqlExpr.Reason.PRINT)
                        : anyJsonCanon(v), SqlExpr.Reason.PRINT);
    }

    /** A Decimal key by its NUMBER, at one scale, so two writings of one value are one key ({@code 1.0D},
     *  {@code 1.00D}): where the column's own DECIMAL(p,s) fits the one scale with nothing lost (at most 18 decimal
     *  places and 20 whole digits). A wider column keeps its own text -- never a cast that could overflow or round
     *  (the audit of 2026-11-29, M4). Any other kind as it is. */
    private static SqlExpr byItsNumber(SqlExpr v, @com.legend.base.Nullable SqlType held, Type kind) {
        return kind == Type.Primitive.DECIMAL && held instanceof SqlType.Decimal d && d.scale() <= 18
                && d.precision() - d.scale() <= 20 ? new SqlExpr.Cast(v, new SqlType.Decimal(38, 18),
                        SqlExpr.Reason.OPERATOR) : v;
    }

    /** PURE'S OWN LITERAL SPELLING of a scalar (user ruling 2026-08-22
     * — no invented tag micro-format: the engine's grammar already
     * carries kind in text). Integer is bare ({@code 1}), Float always
     * has its point ({@code 1.0}), Decimal keeps its D suffix
     * ({@code 8.00D}), String is pure-quoted with pure escaping
     * ({@code 'a, b'}, {@code 'it\\'s'}), Boolean is bare, temporals
     * carry pure's {@code %} prefix — six disjoint spellings, the
     * engine's same-primitive-kind rule carried by engine syntax.
     * (X5's key-leaf rule, promoted to the shared literal channel —
     * F10 v1 compares Any-involving pairs in it.) */
    public static @com.legend.base.Nullable SqlExpr literalCanon(SqlExpr v, Type kind) {
        return LiteralSpelling.literal(v, kind);
    }

    /** F10 v1 — the unclaimable-tree sentinel: an Any cell holding a
     * JSON array/object canons to this marker, and the VERDICT layer
     * DECLINES the pair on sight (a marker can never be compared — two
     * equal trees byte-matching it would fabricate equality). No
     * legitimate canon text contains U+0001. */
    public static final String TREE_MARKER = "\u0001tree";

    /** F10 v1 — the ANY-cell canon: pure-literal spelling dispatched
     * on the JSON carrier's RUNTIME type IN THE DATABASE (the carrier
     * keeps JSON-native kinds faithful: number-int/number-frac/string/
     * boolean; erased kinds — temporals and Decimals travel as their
     * JSON forms — canon as what the carrier holds, matching the host
     * judge's decode of the same wire; the kind-tagged carrier that
     * retires this blindness is F10 proper). Arrays/objects mark
     * {@link #TREE_MARKER} — decline, never guess. */
    public static SqlExpr anyJsonCanon(SqlExpr v) {
        SqlExpr jt = SqlExpr.Call.of(SqlFn.JSON_TYPE, v);
        SqlExpr txt = new SqlExpr.Cast(
                SqlExpr.Call.of(SqlFn.VARIANT_GET, v,
                        new SqlExpr.StringLit("$")),
                SqlType.Scalar.VARCHAR, SqlExpr.Reason.PRINT);
        SqlExpr strLit = Objects.requireNonNull(
                literalCanon(txt, Type.Primitive.STRING));
        SqlExpr floatLit = Objects.requireNonNull(
                literalCanon(txt, Type.Primitive.FLOAT));
        return new SqlExpr.Case(List.of(
                new SqlExpr.Case.When(
                        SqlExpr.Call.of(SqlFn.IS_NULL, v),
                        new SqlExpr.NullLit()),
                // a JSON null cell IS the TDSNull slot of a row read through
                // the variant carrier (rows.get(col)); the expected side's
                // ^TDSNull() rewrites to the STRING sentinel, spelled quoted —
                // the same equivalence the host judge applies
                new SqlExpr.Case.When(isKind(jt, com.legend.sql.JsonKind.NULL),
                        new SqlExpr.StringLit("'" + NULL_CELL_WIRE + "'")),
                new SqlExpr.Case.When(isKind(jt, com.legend.sql.JsonKind.STRING), strLit),
                new SqlExpr.Case.When(SqlExpr.Call.of(SqlFn.OR,
                        isKind(jt, com.legend.sql.JsonKind.INTEGER),
                        isKind(jt, com.legend.sql.JsonKind.UNSIGNED_INTEGER)), txt),
                new SqlExpr.Case.When(isKind(jt, com.legend.sql.JsonKind.FLOAT), floatLit),
                new SqlExpr.Case.When(isKind(jt, com.legend.sql.JsonKind.BOOLEAN), txt)),
                new SqlExpr.StringLit(TREE_MARKER), SqlExpr.Reason.PRINT);
    }

    /** {@code jsonType} (a JSON_TYPE call) answers {@code kind}: the kind is typed, its name the dialect's. */
    private static SqlExpr isKind(SqlExpr jsonType, com.legend.sql.JsonKind kind) {
        return SqlExpr.Call.of(SqlFn.EQUAL, jsonType, new SqlExpr.JsonKindLit(kind));
    }
}
