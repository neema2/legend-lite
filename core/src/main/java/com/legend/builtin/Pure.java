// Ported from engine/com.gs.legend.compiler.Pure (auto-generated there from
// BuiltinRegistry.registerSignature calls). Kept verbatim except for:
//   - package + imports retargeted to core
//   - NativeFunctionDef -> NativeFunctionDefinition (core's parser record)
//   - signature(...) routes through ElementParser instead of engine's
//     hand-rolled PureNativeSignatureParser, eliminating the second parser
//     and giving us a single parse pipeline for user source AND stdlib.
//
// Naming scheme: <NAME>__<ARG1TYPE>_<ARG1MULT>__<ARG2TYPE>_<ARG2MULT>__...
// Multiplicity: [1]->1, [N]->N, [*]->MANY, [0..1]->0_1, [1..*]->1_MANY, [N..M]->N_M.
// Return type omitted (Pure overloads on args only).
//
// HAND-CURATED port of the real legend-pure/legend-engine native catalog.
// Every signature is VERBATIM to its real .pure source (verified per
// function; NO divergence categories remain as of 2026-07-08) — except the
// individually-commented INVENTED pipeline natives (tableReference, tds,
// legacyNavigate, ...), which are internal plumbing, not stdlib claims.
// To add a native: add the verbatim signature citing its .pure path,
// re-run tests (the golden catalog file shows the diff).
package com.legend.builtin;

import com.legend.door.ModelFromText;
import com.legend.model.ClassDefinition;
import com.legend.model.EnumDefinition;
import com.legend.model.NativeFunctionDefinition;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Typed identifiers for every Pure native overload &mdash; the single source
 * of truth for Pure-name strings in the system. Every consumer (type checker,
 * checkers, binding tables, lowering) should reference natives by these
 * constants, not by string lookups.
 *
 * <p>Each constant is a {@link NativeFunctionDefinition} produced by routing
 * the signature through {@link ModelFromText} at class-load time. Class init
 * fails loudly if any signature stops parsing &mdash; that is the
 * parse-coverage guarantee.
 *
 * <p>Constants are populated in declaration order; {@link #all()} returns the
 * full list for downstream consumers to ingest at bootstrap.
 */
public final class Pure {
    private Pure() {}

    // ================================================================
    // Built-in type FQNs.
    //
    // Single source of truth for the names of stdlib types Pure code
    // refers to without an explicit import. Same role as the
    // {@link NativeFunctionDefinition} constants below, restricted to
    // strings until {@code NativeClassDefinition} (planned follow-up)
    // lands and these get promoted to structured records.
    //
    // Consumers (NameResolver, TypeChecker, tests, etc.) should
    // reference these constants instead of hard-coding the FQN string.
    // ================================================================

    /** {@code meta::pure::metamodel::type::} &mdash; package for core
     *  primitives and {@code Any}, {@code Type}, etc. */
    public static final String TYPE_PKG = "meta::pure::metamodel::type";

    /** {@code meta::pure::metamodel::relation::} &mdash; package for
     *  {@link #RELATION}, {@link #COL_SPEC}, etc. */
    public static final String RELATION_PKG = "meta::pure::metamodel::relation";

    /** {@code meta::pure::metamodel::function::} &mdash; package for
     *  {@link #FUNCTION}. */
    public static final String FUNCTION_PKG = "meta::pure::metamodel::function";

    /** {@code meta::pure::functions::relation::} &mdash; package for
     *  relation-algebra helpers ({@link #WINDOW}, {@link #SORT_INFO}, ...). */
    public static final String RELATION_FUNCTIONS_PKG = "meta::pure::functions::relation";

    /** {@code meta::pure::functions::date::} &mdash; package for date-related
     *  enums ({@link #DURATION_UNIT}, {@link #MONTH}, ...) and helpers. */
    public static final String DATE_FUNCTIONS_PKG = "meta::pure::functions::date";

    /** {@code meta::pure::functions::hash::} &mdash; package for hash-related
     *  enums ({@link #HASH_TYPE}). */
    public static final String HASH_FUNCTIONS_PKG = "meta::pure::functions::hash";

    /** {@code meta::pure::functions::collection::} &mdash; package for collection
     *  helper carriers ({@link #LIST}, {@link #PAIR}). */
    public static final String COLLECTION_PKG = "meta::pure::functions::collection";

    /** {@code meta::pure::functions::math::mathUtility::} &mdash; package for math
     *  helper carriers ({@link #ROW_MAPPER}). */
    public static final String MATH_UTILITY_PKG = "meta::pure::functions::math::mathUtility";

    /** {@code meta::pure::metamodel::variant::} &mdash; package for {@link #VARIANT}. */
    public static final String VARIANT_PKG = "meta::pure::metamodel::variant";

    /** {@code meta::pure::graphFetch::} &mdash; package for graph-fetch
     *  tree carriers ({@link #ROOT_GRAPH_FETCH_TREE}). */
    public static final String GRAPH_FETCH_PKG = "meta::pure::graphFetch";

    /** {@code meta::relational::metamodel::} &mdash; package for relational-store
     *  built-ins ({@link #SORT_DIRECTION}). Distinct from
     *  {@link #RELATION_FUNCTIONS_PKG} which carries Pure-level relation
     *  algebra: this one lives under {@code meta::relational::} and is owned
     *  by the relational DSL. */
    public static final String RELATIONAL_PKG = "meta::relational::metamodel";

    // ================================================================
    // Native class catalog.
    //
    // Built-in types declared as parsed {@link ClassDefinition} records
    // (with {@code isNative=true}) so consumers can treat them uniformly
    // with user classes: same record type, same access patterns, same
    // {@link com.legend.context.ModelContext} lookups. Bodies are empty
    // for now &mdash; we only carry name + type parameters + superclass
    // hierarchy. Property bodies will land in a follow-up when the
    // type-checker needs them.
    //
    // Hierarchy mirrors the engine's M3 platform Pure declarations.
    //
    // Naming: the constants below are the records themselves
    // (e.g. {@link #INTEGER} is a {@link ClassDefinition}, not a string).
    // For the FQN string, call {@code .qualifiedName()}.
    // ================================================================

    /** Native classes in declaration order. Populated by {@link #nativeClass(String)}. */
    private static final com.legend.base.Sealed.SealedList<ClassDefinition> ALL_CLASSES =
            com.legend.base.Sealed.list(new ArrayList<>());

    /** Snapshot of every native class declared by {@link Pure}, declaration order. */
    public static List<ClassDefinition> allNativeClasses() {
        return Collections.unmodifiableList(ALL_CLASSES);
    }

    /**
     * Parse one {@code native Class ...} declaration through
     * {@link ModelFromText} and stash the resulting record.
     *
     * <p>Call sites contain real Pure source verbatim &mdash; the same
     * text that would appear in an engine {@code .pure} file. This keeps
     * the catalog visually identical to engine declarations and means
     * any copy-paste from engine sources just works.
     *
     * <p>Class-load fails loudly if {@code pureSource} is malformed, parses
     * to something other than a {@link ClassDefinition}, or comes back
     * with {@code isNative=false}.
     */
    static ClassDefinition nativeClass(String pureSource) {
        // the bootstrap payload is WRITTEN IN platform dialect
        var parsed = ModelFromText.parse(pureSource,
                com.legend.parser.GrammarLevel.LEGEND_PLATFORM);
        if (parsed.elements().size() != 1) {
            throw new IllegalStateException(
                    "expected exactly one element parsed from: " + pureSource
                            + " (got " + parsed.elements().size() + ")");
        }
        var el = parsed.elements().get(0);
        if (!(el instanceof ClassDefinition cls)) {
            throw new IllegalStateException(
                    "expected ClassDefinition but got " + el.getClass().getSimpleName()
                            + " from: " + pureSource);
        }
        if (!cls.isNative()) {
            throw new IllegalStateException(
                    "expected native class but parsed isNative=false from: " + pureSource);
        }
        ALL_CLASSES.add(cls);
        return cls;
    }


    // ---- Top of the hierarchy ----
    // (Any is a prelude MODULE class since batch 163, printed from m3.pure
    // with its two reflection properties; ClassLayouts.isReflectionCarrier
    // gives them no slot, so the struct/variant carrier is unchanged)
    // real m3: Type extends PackageableElement extends ... ModelElement — the
    // chain contracts to the link we model (a Class value conforms to
    // ModelElement; letFn's removeDuplicates over classes needs it)
    // real m3.pure Type (tools/m3shape.py): name[0..1] + the generalization
    // ends — pureToSQLQuery's buildUniqueName reads `$u->type()->toOne().name`
    /** Real M3 GenericType — {@code $x->genericType().rawType} reflection
     * (inheritance testGetAll: per-instance member class over a union). */
    // real m3.pure GenericType / TypeParameter (tools/m3shape.py, 2026-09-04)
    // leg 3b (dossier D3): the MINIMUM reflection surface — genericType
    // only, so every other ValueSpecification read walls at ordinary
    // property resolution instead of fabricating
    // real m3.pure bootstrap: Multiplicity { lowerBound: MultiplicityValue[1];
    // upperBound: MultiplicityValue[1] }, MultiplicityValue { value:
    // Integer[0..1] } (an unbounded upper bound has no value) — group H
    // burn 2026-09-03: the expression rows carry their multiplicity
    // real m3 ValueSpecification.properties[genericType, multiplicity]
    // the expression-tree node kinds (real m3.pure: InstanceValue.values
    // Any[*]; VariableExpression.name String[1]; FunctionExpression
    // :1955 — func Function<Any>[1] (not modeled: a function reference
    // is not a row yet), functionName String[0..1], parametersValues
    // ValueSpecification[*]; SimpleFunctionExpression extends it)
    // m3.pure: FunctionExpression.func : Function<Any>[1] — the callee as a value
    // (the engine's router/store-contract hooks read $fe.func; Phase 5 batch 147 —
    // the row carrier is slice 2a, docs/PHASE5_SIZING_2026_09_08.md)
    /** Real M3's element root (meta::pure::metamodel::ModelElement) — corpus fixtures pass these around. */
    // real m3.pure ModelElement carries name: String[0..1] (tools/m3shape.py) —
    // every generated PackageableElement (Database, Schema, Mapping…) reads it
    /** Real m3.pure PackageableElement (extends ModelElement, Referenceable; the
     * package property grows by witness) — the elementToPath domain. */
    /** Real m3.pure Package (m3.pure:1469 — extends PackageableElement;
     * its children end grows by witness): the owning-package value
     * (^Database(package = ::)). */
    // m3 bootstrap shapes (tools/m3shape.py DataType PrimitiveType FunctionType): the
    // spec's instanceOf/cast targets and the FunctionType metaclass
    // units (m3.pure:783 Measure, :922 Unit — tools/m3shape.py cannot read them: hand receipts)
    // m3 PackageableElement.package (legend-pure m3.pure): the owning
    // package — a constructed element names it (^Database(package = ::))
    // Real m3 Property<U,T|m> (AbstractProperty -> Function -> Packageable
    // Element; name from ModelElement) — the generic arguments and the
    // function surface are not modeled; ONE property, name, which the
    // metamodel store's properties rows carry (group F burn 2026-09-02).
    // 2026-09-04: the real parameters <U,V|m> (tools/m3shape.py; the spec's
    // PropertyMapping.property is Property<Nil,Any|*>[1]). Real m3 also
    // generalizes to AbstractProperty<V>; our checker pairs generalization
    // arguments POSITIONALLY with the class's own parameters
    // (parameterizedGeneralizationsAreIdentityArgument), so that end and the
    // m3 aggregation/defaultValue ends grow by witness.
    // (the AbstractProperty ends genericType/multiplicity/owner are copied
    // DOWN here for the same reason — toPostgresModel's getVariableType
    // reads $p.genericType.rawType)
    // M3 BOOTSTRAP shapes (2026-09-04, option S): the language's own
    // metamodel is declared in legend-pure's platform/pure/grammar/m3.pure as
    // a GRAPH (^Root.children[…] instances), not in class syntax, so the
    // generated prelude cannot read it — m3 stays hand-declared. These ten
    // (plus ElementOverride above, re-packaged) are the m3 classes the
    // generated library declarations name; each shape
    // is extracted verbatim by tools/m3shape.py (receipt) — run it with the
    // simple names to re-derive.

    // ---- Numeric tower ----
    public static final ClassDefinition NUMBER  = nativeClass("native Class meta::pure::metamodel::type::Number  extends meta::pure::metamodel::type::Any {}");
    public static final ClassDefinition INTEGER = nativeClass("native Class meta::pure::metamodel::type::Integer extends meta::pure::metamodel::type::Number {}");
    public static final ClassDefinition FLOAT   = nativeClass("native Class meta::pure::metamodel::type::Float   extends meta::pure::metamodel::type::Number {}");
    public static final ClassDefinition DECIMAL = nativeClass("native Class meta::pure::metamodel::type::Decimal extends meta::pure::metamodel::type::Number {}");

    // ---- Other primitives ----
    public static final ClassDefinition STRING  = nativeClass("native Class meta::pure::metamodel::type::String  extends meta::pure::metamodel::type::Any {}");
    public static final ClassDefinition BOOLEAN = nativeClass("native Class meta::pure::metamodel::type::Boolean extends meta::pure::metamodel::type::Any {}");
    public static final ClassDefinition BYTE    = nativeClass("native Class meta::pure::metamodel::type::Byte    extends meta::pure::metamodel::type::Any {}");

    // ---- Date hierarchy ----
    public static final ClassDefinition DATE        = nativeClass("native Class meta::pure::metamodel::type::Date        extends meta::pure::metamodel::type::Any {}");
    public static final ClassDefinition STRICT_DATE = nativeClass("native Class meta::pure::metamodel::type::StrictDate  extends meta::pure::metamodel::type::Date {}");
    public static final ClassDefinition DATE_TIME   = nativeClass("native Class meta::pure::metamodel::type::DateTime    extends meta::pure::metamodel::type::Date {}");
    public static final ClassDefinition LATEST_DATE = nativeClass("native Class meta::pure::metamodel::type::LatestDate  extends meta::pure::metamodel::type::Date {}");
    public static final ClassDefinition STRICT_TIME = nativeClass("native Class meta::pure::metamodel::type::StrictTime  extends meta::pure::metamodel::type::Any {}");

    // ---- Relation algebra (parameterized) ----
    // (the ColSpec family — ColSpec/FuncColSpec/AggColSpec and their
    // Array forms — moved to the generated prelude module in batch 157,
    // phase 2 family 1: relation.pure verbatim, the Typer names them by
    // PlatformTypes constants and reads their definitions from the model)




    // ---- Function carrier (parameterized over a function-type token) ----
    // The m3 definition hierarchy under it (real pure: LambdaFunction<F>
    // extends FunctionDefinition<F> extends Function<F>) — corpus code
    // annotates with these (LambdaFunction<{->TabularDataSet[1]}>), and
    // the kernel's unwrapFunction treats all carriers as wrapper
    // spellings of the bare FunctionType.
    // real m3 (legend-pure m3.pure graph): FunctionDefinition.expressionSequence : ValueSpecification[1..*]

    // ---- Metaclass ----
    // Pure exposes the metaclass as `Class<T>` (parameterized over the
    // class it describes); used by signatures like `getAll(Class<T>):T[*]`.
    // name: real M3 inherits it from ModelElement (m3.pure); declared
    // here directly since our native chain carries no ModelElement
    // properties — the metamodel-store leg's witnessed reflection
    // surface (METAMODEL_STORE_HANDOFF.md §4, 2026-08-28). `package`
    // stays a store COLUMN only until a witness reads the property.
    // the m3 relation COLUMN metaclass (columns() reflection — the
    // witnessed surface is .name; real m3 Column<T,X|z>'s multiplicity
    // param drops per the ratified single-divergence convention)
    // The enumeration metaclass (real m3: Class Enumeration<T> extends Type) —
    // a bare enumeration reference (STR_GeographicEntityType->toString()) is a
    // value of this type.







    // ================================================================
    // Native enum catalog.
    //
    // Engine declares several stdlib types as {@code Enum} rather than
    // {@code Class} (e.g. {@link #DURATION_UNIT}, {@link #JOIN_KIND}).
    // Modelled as parsed {@link EnumDefinition} records so they round-trip
    // through {@link ModelFromText} the same way native classes do.
    //
    // Same naming convention as the class catalog: the constant is the
    // record itself (e.g. {@link #JOIN_KIND} is an {@link EnumDefinition}).
    // ================================================================

    /** Native enums in declaration order. Populated by {@link #nativeEnum(String)}. */
    private static final com.legend.base.Sealed.SealedList<EnumDefinition> ALL_ENUMS =
            com.legend.base.Sealed.list(new ArrayList<>());

    /** Snapshot of every native enum declared by {@link Pure}, declaration order. */
    public static List<EnumDefinition> allNativeEnums() {
        return Collections.unmodifiableList(ALL_ENUMS);
    }

    /**
     * Parse one {@code Enum ...} declaration through {@link ModelFromText}
     * and stash the resulting record.
     *
     * <p>Like {@link #nativeClass(String)}, call sites contain real Pure
     * source verbatim. Class-load fails loudly on any malformed declaration.
     */
    static EnumDefinition nativeEnum(String pureSource) {
        // the bootstrap payload is WRITTEN IN platform dialect
        var parsed = ModelFromText.parse(pureSource,
                com.legend.parser.GrammarLevel.LEGEND_PLATFORM);
        if (parsed.elements().size() != 1) {
            throw new IllegalStateException(
                    "expected exactly one element parsed from: " + pureSource
                            + " (got " + parsed.elements().size() + ")");
        }
        var el = parsed.elements().get(0);
        if (!(el instanceof EnumDefinition def)) {
            throw new IllegalStateException(
                    "expected EnumDefinition but got " + el.getClass().getSimpleName()
                            + " from: " + pureSource);
        }
        ALL_ENUMS.add(def);
        return def;
    }



    // ---- Relation enums ----
    public static final EnumDefinition SORT_TYPE = nativeEnum(
            "Enum meta::pure::functions::relation::SortType { ASC, DESC }");

    public static final EnumDefinition STRICT_DATE_FORMAT = nativeEnum(
            "Enum meta::pure::functions::date::StrictDateFormat { ISO8601 }");
    public static final EnumDefinition DATE_TIME_FORMAT = nativeEnum(
            "Enum meta::pure::functions::date::DateTimeFormat { ISO8601_NanoSecondPrecision }");

    // ---- Hash enum ----
    public static final EnumDefinition HASH_TYPE = nativeEnum(
            "Enum meta::pure::functions::hash::HashType { MD5, SHA1, SHA256 }");

    // ---- Relational-store enum (lives under meta::relational, not meta::pure) ----
    public static final EnumDefinition SORT_DIRECTION = nativeEnum(
            "Enum meta::relational::metamodel::SortDirection { ASC, DESC }");

    /** The legacy TDS join kind (join(tds, JoinType.INNER, ...)). */
    public static final EnumDefinition JOIN_TYPE = nativeEnum(
            "Enum meta::relational::metamodel::join::JoinType"
            + " { INNER, LEFT_OUTER, RIGHT_OUTER, FULL_OUTER }");

    // ================================================================
    // Native function catalog.
    // ================================================================

    /**
     * Definitions in declaration order &mdash; which is LOAD-BEARING (overload
     * selection keeps the FIRST best-scoring candidate on ties, so reordering
     * can change tie-breaks; the golden catalog file pins it) and NOT
     * constant name. Populated by {@link #signature(String)}.
     */
    private static final com.legend.base.Sealed.SealedList<NativeFunctionDefinition> ALL =
            com.legend.base.Sealed.list(new ArrayList<>());

    /**
     * The lite-internal native package's vocabulary, as COMPILE-TIME
     * CONSTANTS — the only sanctioned spellings for internal producers
     * (normalizer/lowering emissions), internal consumers (structural
     * matchers), and lowering registrations. A bare name is a QUERY
     * against the user's namespace; the compiler talking to itself uses
     * exact identity, so string literals of these names at use sites
     * are banned. The governance test binds every constant to a
     * registered catalog native (a typo here cannot survive one run).
     */
    public static final class Lite {
        public static final String PKG = "meta::legend::lite::";

        // -- INTERNAL DESUGAR IR (invention audit 2026-08-14, per-name
        // verified against both upstream repos): emitted by lite's
        // normalizer/lowering -- no upstream
        // counterpart — legacy-mapping
        // semantics, declared-type shims, and arity-disambiguating
        // renames of engine dynaFns (parseDate etc. with a format
        // arg -> *Format). NOT user-reachable: bare-name resolution
        // excludes the lite package.
        public static final String CAST_AS_DECLARED = PKG + "castAsDeclared";
        public static final String TYPE_AS_DECLARED = PKG + "typeAsDeclared";
        public static final String LEGACY_NAVIGATE = PKG + "legacyNavigate";
        /** ONE ROUTE of a several-route legacyNavigate (legacy routes as
         * composition, docs/LEGACY_ROUTES_AS_COMPOSITION_2026_09_13.md §5):
         * {@code route(<target set's function>, <target rows>, {s,t|cond})}
         * — the target set named by its OWN function (composition, never a
         * set id), the rows the condition reads, the join as the author
         * wrote it. Only ever an element of legacyNavigate's route list. */
        public static final String ROUTE = PKG + "route";
        public static final String LEGACY_ASSOC_PREDICATE = PKG + "legacyAssocPredicate";
        public static final String LEGACY_LOCAL_PROPERTY = PKG + "legacyLocalProperty";
        public static final String OTHERWISE = PKG + "otherwise";
        public static final String PARSE_DATE_FORMAT = PKG + "parseDateFormat";
        public static final String CONVERT_DATE_FORMAT = PKG + "convertDateFormat";
        public static final String CONVERT_DATE_TIME_FORMAT = PKG + "convertDateTimeFormat";
        public static final String CONVERT_TIME_ZONE_FORMAT = PKG + "convertTimeZoneFormat";
        /** date::adjust semantics; the FQN marks the LEGACY-print channel:
         *  engine legacy H2 prints the dateadd unit UPPERCASE
         *  (extensionDefaults.pure mapToDBUnitType) while the new
         *  sqlDialectTranslation defaults print lowercase — TemporalFrame
         *  stamps this on milestoning window-condition dates so
         *  the engine-text printer could render the channel it was quoting
         *  (that printer went with A2, 2026-11-19). */
        public static final String ADJUST_TEMPORAL = PKG + "adjustTemporal";
        /** A time of day in SQL (2026-10-16, the Cypher island's time-of-day leg): {@code timeOf(dateTime)} is the
         *  date-time's time of day, {@code atTime(date, time)} the date-time at that time of that day. Emitted by
         *  the Cypher translator only (its {@code localtime} values); neither has an upstream counterpart,
         *  legend-engine refuses StrictTime in SQL. */
        public static final String TIME_OF = PKG + "timeOf";
        /** The identity of a mapped instance as a value (the Cypher island's, 2026-10-17). */
        public static final String ELEMENT_ID = PKG + "elementId";
        /** Whether a Variant holds a value of a JSON kind, named as Cypher names them ({@code string},
         *  {@code number}, {@code boolean}, {@code list}, {@code map}, {@code null}): the database's reading of
         *  the kind, which Pure's Variant has no function for (the Cypher island's predicates over values the
         *  rows hold as Variants, 2026-10-17); null of a null Variant. */
        public static final String IS_KIND = PKG + "isKind";
        /** The value at the smallest or the largest of text keys ({@code minBy}, {@code maxBy} over
         *  {@code rowMapper(value, key)} rows, the lowering's ARG_MIN and ARG_MAX): what Cypher's {@code min} and
         *  {@code max} over values of several kinds answer, the key the island's orderability text (the Cypher
         *  island's W11, 2026-10-17); Pure's own {@code minBy} and {@code maxBy} take a number key. */
        public static final String MIN_BY = PKG + "minBy";
        public static final String MAX_BY = PKG + "maxBy";
        /** An exponential moving average (register: ema-moving-average; the trader screens' EMA, the user,
         *  2026-10-25): {@code ema(values, alpha)} folds a window's values in its order -- the first value, then each
         *  {@code alpha * value + (1 - alpha) * so far}, a null skipped, a NaN carried -- the lowering's EMA. An
         *  ordered window's aggregate only: a group's rows have no order. legend-pure and legend-engine have no
         *  moving average but a window's {@code average} over a frame (the simple one), so none of this. User-facing
         *  (LITE_SURFACE). */
        public static final String EMA = PKG + "ema";
        public static final String AT_TIME = PKG + "atTime";
        /** A named zone, read by the database (2026-10-16, the Cypher island's zoned date-time leg):
         *  {@code instantIn(local, zone)} the instant a wall time names in the zone, {@code localIn(instant, zone)}
         *  the wall time of an instant in it. Emitted by the Cypher translator only. */
        public static final String INSTANT_IN = PKG + "instantIn";
        public static final String LOCAL_IN = PKG + "localIn";
        /** An integer quotient, cut toward zero (2026-10-17, the IQ island's scale): {@code quotient(a, b)} is
         *  {@code a / b} without its remainder, the database's own integer division ({@code //}, {@code div}).
         *  Pure has none -- its {@code divide} of integers is a Float -- so the SQL islands wrote the quotient as a
         *  Float estimate corrected by remainders, each operand read about fourteen times; nested quotients
         *  multiplied that into statements of megabytes. Emitted by the SQL islands only, where both operands are
         *  integers and the divisor's zero is tested before. */
        public static final String QUOTIENT = PKG + "quotient";
        /** SQL's SUBSTRING, by name (A3 of the compatibility program, 2026-11-19): {@code sqlSubstring(s, start[,
         *  length])} is the database's SUBSTRING verbatim -- a 1-based start and a length, the meaning lite's SQL,
         *  Cypher and IQ islands and the {@code ###Relational} {@code substring} dynaFunction write. Pure's own
         *  {@code substring} is 0-based and end-exclusive; the frontends say SQL's meaning by this name, so Pure's
         *  function can take Pure's meaning (docs/records/compat-homework/A3-shape-note.md, PR1, option (a)). It is
         *  lite's one SQL meaning on every database ({@code SqlFn.SUBSTRING}: a start below 1 is raised to 1 where a
         *  database reads it otherwise, {@code SubstringClamp}), NOT the database's own reading of any start, which
         *  is legend-engine's {@code substringOfTheDatabase}, its edition's own function (L4, 2026-12-02; a rule its
         *  table named from 2026-11-26, a native here until then). */
        public static final String SQL_SUBSTRING = PKG + "sqlSubstring";
        /** SQL's POSITION, by name (A3, as {@link #SQL_SUBSTRING}): {@code sqlPosition(s, t)} is where {@code t}
         *  first occurs in {@code s}, 1-based, 0 when it does not -- the database's STRPOS verbatim, which the islands
         *  and the {@code indexOf} and {@code position} dynaFunctions write. Pure's {@code indexOf} is 0-based, -1
         *  on a miss. */
        public static final String SQL_POSITION = PKG + "sqlPosition";
        /** SQL's TRIM, by name (B6 of the edition program's step 8; the user, 2026-11-29: "can we use our rewrite door
         *  mechanism to match pure and engine and lite all faithfully at the doors", ruled the same day as "one
         *  function per meaning through the doors"): {@code sqlTrim(s)} is {@code s} without the SPACES at either end,
         *  the SQL language's TRIM with its default characters, which the Postgres and IQ islands write wherever they
         *  mean it. Pure's own {@code trim} strips every white-space character up to a space ({@code String.trim}),
         *  a tab and a line break too, so the islands say SQL's meaning by this name, as {@link #SQL_SUBSTRING}. It is
         *  lite's one SQL meaning on every database: the space written as the set to trim, never a database's own
         *  one-argument TRIM, which strips other white space on some (Unicode's spaces on DuckDB; white space on
         *  BigQuery, Trino and MongoDB). */
        public static final String SQL_TRIM = PKG + "sqlTrim";
        /** A temporal value in text carriage (2026-10-18, the Cypher island's nanosecond values as a date and a time
         *  of day, docs/CYPHER_TCK_TO_ZERO_PLAN_2026_10_17.md W13): {@code dateTimeOfText(text)} is the date-time,
         *  {@code timeOfText(text)} the time of day, the database's ISO text spells, carried to the caller as that
         *  text (the TEMPORAL_TEXT label, the executor's decode): a value finer than every database's date-time
         *  type leaves the database so. Emitted by the Cypher translator only, at a result's columns. */
        public static final String DATE_TIME_OF_TEXT = PKG + "dateTimeOfText";
        public static final String TIME_OF_TEXT = PKG + "timeOfText";
        /** The #TDS literal's desugar target (SpecParser spells this
         *  FQN literally — the parser stays free of this class). */
        public static final String TDS = PKG + "tds";
        /** The SQL-LANE to-one conformance wrap (multiplicity audit
         * slice 3, the C2 provenance split): synthesized machinery —
         * dyna translation, mapping coercions, qualifier β-inlines,
         * union shims — asserts [1] over an optional read WITHOUT a
         * runtime guard (SQL null-propagates; the engine's own
         * processNoOp / no-guard qualifier behavior). USER-written
         * toOne is CHECKED (raises on size != 1, pure's semantics);
         * this spelling is how the lowering tells them apart. */
        public static final String TRUST_ONE = PKG + "trustOne";
        /** A TDS cell's text ({@code $r.get('c')->toString()}, TdsDesugars): the product's is the text, EMPTY where
         *  the cell is (the user's ruling of 2026-11-10, relayed 2026-11-15: the same rule as makeString's "skips empty
         *  elements"); legend-engine prints an empty cell as {@code TDSNull}, the compatibility edge's. Lowers to
         *  {@code SqlFn.CELL_TEXT} (phase D's D1.3, 2026-11-15). */
        public static final String CELL_TEXT = PKG + "cellText";
        /** A run-time type check's failure as the product's raise (W5 of docs/records/d-plan-2026-11-16.md,
         *  2026-11-16): {@code typeRaise(kind, from, to)}, {@code kind} a {@code sql.RaiseKind}'s name
         *  ({@code CAST_IMPOSSIBLE}, {@code INSTANCE_NOT_OF}) and the two types' paths its operands -- what the
         *  resolver's chain dispatch and subtype reads raised as legend-pure's sentence through {@code fail} until
         *  then; the sentence is the edge's ({@code edge.PureMessages}). Lowers to {@code SqlFn.ERROR}. */
        public static final String TYPE_RAISE = PKG + "typeRaise";
        /** An in-body assert's failure where its caller gave no message (item 3's S6, 2026-11-23; the user's Q-C = C1
         *  and Q-S6): {@code assertRaise(kind)}, {@code kind} the name of {@code sql.RaiseKind.ASSERT_TRUE},
         *  {@code ASSERT_FALSE} or {@code ASSERT_NOT_EMPTY}, which {@code compiler.spec.LambdaBodies} writes as the
         *  guard's raise. A site with no operand: the one catalog words it ({@code ErrorKind}'s sentence of the kind,
         *  lite's words on every route, Q15 = A), and the plan carries no sentence. It replaced
         *  {@code assertFailedText()}, the message the plan's style wrote into the statement (the user's R1 of
         *  2026-11-18), one for one. Lowers to {@code SqlFn.ERROR}. */
        public static final String ASSERT_RAISE = PKG + "assertRaise";
        /** A SQL island's INLINE VIEW (2026-10-16, docs/LITE_INVENTION_CENSUS.md): a derived table or a common table
         *  expression whose own query computes window functions. SQL computes those windows over all of the view's
         *  rows, before the enclosing query's WHERE; Pure's relation composition folds a later filter under them
         *  (legend-engine's PCT testExtendFilterOutNull, {@code Fold.filterSlot}). The marker types as its relation,
         *  every window inside stamped as a boundary ({@code TypedExtendWindow.extentBoundary}, the class extent's
         *  rule): the lowerer closes each window's select, so the enclosing filter lands outside. Erased at typing. */
        public static final String INLINE_VIEW = PKG + "inlineView";
        /** A recursion over a relation (2026-10-17, the Cypher island's unbounded variable-length patterns,
         *  docs/CYPHER_STUDY_2026_10_15.md §12.67): {@code recurse(base, r | step(r))} is the rows of {@code base}
         *  and, repeatedly, the rows the step yields from the rows of the previous round, until a round yields none:
         *  the database's recursive common table expression ({@code WITH RECURSIVE}, UNION ALL). The step's relation
         *  has the base's columns. Emitted by the Cypher translator only. */
        public static final String RECURSE = PKG + "recurse";
        /** Rows computed once and held (2026-10-19, the Cypher island's writes, docs/WRITES_DESIGN_2026_10_18.md
         *  §8, leg 6): {@code let s = rows->stage()} computes {@code rows} at that statement's turn into a temporary
         *  table of the session, and every statement after it reads the table, so the writes between read the rows
         *  as they were (a statement that writes changes what a recomputed query finds). Types as its relation;
         *  a let's value only. Emitted by the Cypher translator and by the #SQL island's RETURNING, and written in
         *  Pure by its full name (PR #67's review, 2026-10-22: this said the Cypher translator only). */
        public static final String STAGE = PKG + "stage";
        /** Class writes over direct mappings (2026-10-20, docs/WRITES_DESIGN_2026_10_18.md §4, L2: the Cypher island's
         *  writes on a graph of a domain model, leg 5): each over a relation of rows and a class, the rows' column
         *  {@code key} holding each instance's key (the class's identity: its mapping's {@code ~primaryKey}, else its
         *  main table's PRIMARY KEY, what {@code elementId} spells), the other columns its properties by name.
         *  {@code writeInstances} creates an instance per row; {@code mergeInstances} sets the named properties of
         *  the instance of each row's key (created where none has it); {@code deleteInstances} deletes the instances
         *  of the rows' keys. {@code link} and {@code unlink} write an association end of the class: each row a pair,
         *  the column {@code key} the instance's key and the column the end names the other instance's. The store
         *  resolver writes each as L1's statement over the mapping's table (StoreResolver, resolver/ClassWrites); a
         *  mapping that is not direct is refused by name. Each one's value is the rows the database wrote. Emitted by
         *  the Cypher translator only. */
        public static final String WRITE_INSTANCES = PKG + "writeInstances";
        public static final String MERGE_INSTANCES = PKG + "mergeInstances";
        public static final String DELETE_INSTANCES = PKG + "deleteInstances";
        public static final String LINK = PKG + "link";
        public static final String UNLINK = PKG + "unlink";
        /** ASOR store-object-reference readers (batch 72b): the pk value
         *  at position i of a reference (typed by the resolver as the pk
         *  column's type), and the engine's decode-to-pkMap JSON over a
         *  spelled setId->pk-column-names table. Both decode IN SQL. */
        public static final String ASOR_PK_VALUE = PKG + "asorPkValue";
        public static final String ASOR_DECODE_PK_MAP = PKG + "asorDecodePkMap";

        // -- ENGINE-VOCABULARY typing shims: the NAME is a legend-engine
        // dynafunction (DynaFn: registered by dynaFnToSql in the engine's
        // SQL renderer, or in its type-inference map) whose shape no pure
        // signature has — the registry's SHIM rows resolve to these
        // identities, and the mapping translator's format arms land on
        // the four *Format ones. Only the FQN package is ours. The set is
        // DERIVED-VERIFIED: DynaFnRegistryTest holds ENGINE_VOCAB_SHIMS
        // equal to the SHIM rows plus the translator's declared landings.
        public static final String DIVIDE_ROUND = PKG + "divideRound";
        public static final String NOT_EQUAL_ANSI = PKG + "notEqualAnsi";
        /** Engine DynaFunc ORDERING comparisons in join/filter conditions:
         *  the engine never type-checks these operands (untyped Literal in
         *  a DynaFunc — RelationalParseTreeWalker), so the shim is
         *  Any-typed like notEqualAnsi; a Date column vs a quoted string
         *  literal must not die in pure overload resolution (ledger
         *  cluster 18). */
        public static final String LESS_THAN_ANY = PKG + "lessThan";
        public static final String LESS_THAN_EQUAL_ANY = PKG + "lessThanEqual";
        public static final String GREATER_THAN_ANY = PKG + "greaterThan";
        public static final String GREATER_THAN_EQUAL_ANY = PKG + "greaterThanEqual";
        public static final String IS_NUMERIC = PKG + "isNumeric";
        /** The engine's relational dynaFn {@code isDistinct(a, b)} (SQL
         *  IS DISTINCT FROM; extensionDefaults.pure) — spelled
         *  {@code isDistinctFrom} here so it never shares a name with pure's
         *  {@code isDistinct} (the collection test, 1-arg, and the
         *  by-tree form, 2-arg); the dyna-function's own name stays
         *  {@code isDistinct} in DynaFn (engine vocabulary). */
        public static final String IS_DISTINCT_FROM = PKG + "isDistinctFrom";
        /** INTERNAL VALUE: the ROW of a tree's leaf values — what the by-tree
         *  {@code isDistinct(collection, #{T{a, b}}#)} compares on
         *  (IsDistinctChecker desugars to {@code map(e | tuple([$e.a, $e.b]))
         *  ->isDistinct()}); lowers to a struct literal, distinct-counted as
         *  one value. */
        public static final String TUPLE = PKG + "tuple";
        /** INTERNAL DESUGAR IR: the pipeline SLOT join the normalizer emits
         *  (JoinChecker: "lite-INTERNAL vocabulary, exists ONLY under its exact
         *  spelling") — never user-reachable; the user's relation join is
         *  upstream's own. Until the batch-5 audit (2026-09-11) it was filed with
         *  the engine shims AND spelled {@code lite::join}, sharing upstream's
         *  bare name — which the internal-desugar rule (a bare internal name is
         *  refused) cannot hold for a name users write; internal IR gets its own
         *  name. */
        public static final String JOIN_SLOT = PKG + "joinSlot";
        /** LITE SURFACE (USER 2026-09-11): the relation join / asOfJoin with a
         *  right-column PREFIX — {@code join(l, r, kind, {a,b|…}, 'p_')} renames
         *  every right-side column p_&lt;name&gt; in the output (JoinChecker
         *  computes the prefixed union). Upstream's join has no such form (it
         *  resolves collisions by rename before the join); a lite-dialect feature. */
        public static final String JOIN_WITH_PREFIX = PKG + "joinWithPrefix";
        /** INTERNAL DESUGAR IR: the relation-style group-by over a COLLECTION OF
         *  INSTANCES — the landing shape of the legacy tds::groupBy(K[*], …)
         *  desugar and of the mapping ~groupBy synthesis (GroupBySynthesis).
         *  Upstream declares no such overload (its relation groupBy takes a
         *  Relation; its instance groupBy is the legacy 4-arg form we carry
         *  byte-identical); this is OUR intermediate form, never user-reachable
         *  (batch 5 leg 5d). */
        public static final String GROUP_BY_OVER_INSTANCES = PKG + "groupByOverInstances";
        /** INTERNAL DESUGAR IR: the relation group-by with COMPUTED keys — the
         *  mapping ~groupBy synthesis and the view ~groupBy group TABLE rows by
         *  key EXPRESSIONS (FuncColSpec keys over the row). Upstream's relation
         *  groupBy takes bare column names; the engine's own SQL for these is
         *  {@code GROUP BY <expr>}, which this form lowers to directly. OUR
         *  intermediate form, never user-reachable (batch 5 leg 5d). */
        public static final String GROUP_BY_COMPUTED_KEYS = PKG + "groupByComputedKeys";
        public static final String AS_OF_JOIN_WITH_PREFIX = PKG + "asOfJoinWithPrefix";

        // -- USER-FACING lite natives (product surface): bare-name
        // resolvable. 'navigate' is the relation-navigation extension
        // the integration tests pin from user query text (it subsumed
        // the deleted traverse machinery; zero internal emitters).
        // 'sourceUrl' is the data-URI relation source, DELIBERATELY
        // user-callable (SourceUrlUserCallableTest javadoc: "not just
        // inside synthesised mapping bodies") — it also has internal
        // emitters, which spell this constant. The 08-14 census had
        // mis-filed both as internal.
        public static final String NAVIGATE = PKG + "navigate";
        public static final String SOURCE_URL = PKG + "sourceUrl";
        /** The store writes beside upstream's {@code write} (2026-10-18, docs/WRITES_DESIGN_2026_10_18.md §4, L1):
         *  {@code #>{db.t}#->delete(r | pred)} deletes the table's rows the predicate holds for,
         *  {@code #>{db.t}#->update(r | pred, ~[c: r | expr])} sets their columns, and
         *  {@code rel->merge(#>{db.t}#, ~[keys])} upserts the relation's rows by key. Each is the database's
         *  statement ({@code DELETE}, {@code UPDATE}, {@code MERGE}), its value the rows the database affected;
         *  user-facing, so bare-name resolvable. */
        public static final String DELETE = PKG + "delete";
        public static final String UPDATE = PKG + "update";
        public static final String MERGE = PKG + "merge";
        /** A relation less the named columns (2026-10-27, docs/SEMANTICS_REGISTER.md S113):
         *  {@code rel->without(~[a, b])} is {@code Relation<T-Z>}, typed as the {@code select} of every other column
         *  (SelectChecker), so its SQL is that select's column list. legend-pure 5.99.0 and legend-engine 4.145.0
         *  drop rows ({@code drop}) but never columns: {@code rename}'s {@code T-Z+V} is upstream's only signature
         *  that subtracts columns. A function generic over any table (S112) cannot name the caller's columns to
         *  select them, so it drops the ones it made; user-facing, so bare-name resolvable. */
        public static final String WITHOUT = PKG + "without";
        /** A row's column read through a column spec (2026-10-27, docs/SEMANTICS_REGISTER.md S114): {@code $r->read(~close)}
         *  is {@code $r.close}, typed as that read (ReadChecker), so a function generic over any table reads the column
         *  its caller names without renaming it first. Upstream reads a column only as a reflected {@code Column}
         *  evaluated on a row ({@code $rel->columns()}, typed {@code Any}); a {@code ColSpec} there is a name alone. */
        public static final String READ = PKG + "read";

        /** Two sides' elements the same in ANY order (the user, 2026-11-27, the edition program's step 6: {@code ==}
         *  on two tables is strict, and "a separate function" compares them when the order does not matter: "Yeah or
         *  ~= if want to be cute, or setCompare()"): {@code hasSameElements($a, $b)} is true where two lists hold the same
         *  elements, or two tables the same rows under the same column names, whatever their order -- each element as
         *  often on one side as on the other (so it is no comparison of sets: {@code [1, 1, 2]} and {@code [1, 2, 2]}
         *  are not the same), each pair by the one equality ({@code lowering.SideEqualities}, the comparison
         *  {@code assertSameElements} is judged by, after which it is named). A function and no operator: the grammar is
         *  checked against upstream's. Upstream has the assert alone. Answered as a query's last statement
         *  ({@code planner.RootComparison}); inside an expression it is refused by name. */
        public static final String HAS_SAME_ELEMENTS = PKG + "hasSameElements";

        /** THE COMPATIBILITY DOORS' COMPARISONS (step 6B, slice 7, 2026-11-28; the user: "Yes to carrier", "You pick
         *  the names", "As many functions as needed to make it correct and exact is fine"). Code admitted by
         *  legend-pure's or legend-engine's door compares as upstream does: a number by its WRITTEN type (an Integer,
         *  a Float and a Decimal three types) and a date by its written precision. That meaning is a function of its
         *  own beside each of lite's comparisons, named {@code ...AsWritten}; legend-engine's equality is {@code
         *  equalAsWrittenInPlace}, the same comparison whose empty side is answered by where the call runs (outside
         *  a store as Pure answers it, inside one as the database does). The type-checker calls them where it types
         *  a comparison in a door's code ({@code compiler.spec.Typer.compared}); the lowering has one rule a function
         *  and asks nobody which door it serves. No query or model may name one: they are the compiler's own
         *  ({@link #COMPILER_OWN}). The family each belongs to is {@link Comparisons}'. */
        public static final String EQUAL_AS_WRITTEN = PKG + "equalAsWritten";
        public static final String EQUAL_AS_WRITTEN_IN_PLACE = PKG + "equalAsWrittenInPlace";
        public static final String EQ_AS_WRITTEN = PKG + "eqAsWritten";
        public static final String CONTAINS_AS_WRITTEN = PKG + "containsAsWritten";
        public static final String IN_AS_WRITTEN = PKG + "inAsWritten";
        /** Legend-engine's memberships: defined by legend-engine's equality ({@link #EQUAL_AS_WRITTEN_IN_PLACE}),
         *  which is what the store resolver reads where it writes one out as an EXISTS
         *  ({@code Comparisons.equalityOf}). Where the list is written in the query they are
         *  {@link #CONTAINS_AS_WRITTEN} and {@link #IN_AS_WRITTEN} to the letter. */
        public static final String CONTAINS_AS_WRITTEN_IN_PLACE = PKG + "containsAsWrittenInPlace";
        public static final String IN_AS_WRITTEN_IN_PLACE = PKG + "inAsWrittenInPlace";
        /** {@code tdsContains} at the compatibility doors: a membership over a table's rows, which the store
         *  resolver writes out as an EXISTS whose equality is the function's own ({@code Comparisons.equalityOf});
         *  legend-pure's, and legend-engine's. */
        public static final String TDS_CONTAINS_AS_WRITTEN = PKG + "tdsContainsAsWritten";
        public static final String TDS_CONTAINS_AS_WRITTEN_IN_PLACE = PKG + "tdsContainsAsWrittenInPlace";
        /** {@code in} over a relation's rows at the compatibility doors ({@code meta::pure::functions::relation::in}):
         *  the fourth membership the store resolver writes out as an EXISTS with a derived equality. */
        public static final String IN_RELATION_AS_WRITTEN = PKG + "inRelationAsWritten";
        public static final String IN_RELATION_AS_WRITTEN_IN_PLACE = PKG + "inRelationAsWrittenInPlace";
        public static final String INDEX_OF_AS_WRITTEN = PKG + "indexOfAsWritten";
        public static final String REMOVE_DUPLICATES_AS_WRITTEN = PKG + "removeDuplicatesAsWritten";
        public static final String LESS_THAN_AS_WRITTEN = PKG + "lessThanAsWritten";
        public static final String LESS_THAN_EQUAL_AS_WRITTEN = PKG + "lessThanEqualAsWritten";
        public static final String GREATER_THAN_AS_WRITTEN = PKG + "greaterThanAsWritten";
        public static final String GREATER_THAN_EQUAL_AS_WRITTEN = PKG + "greaterThanEqualAsWritten";
        /** P1 of the one-edition program (2026-12-01; L3, 2026-12-02): legend-engine's {@code substring}, which the
         *  type-checker writes in the engine edition -- the database's SUBSTRING where the call runs inside a store
         *  query, Pure's outside one (placed by the planner from the program's shape,
         *  {@code compiler.spec.edition.OutsideAStoreQuery}; settled per database, {@code OfTheDatabase}). */
        public static final String SUBSTRING_AS_THE_DATABASE = PKG + "substringAsTheDatabase";
        /** P1 (2026-12-01): legend-engine's {@code divide}: the database's own answer for a zero divisor inside a
         *  store query (no check written), Pure's raise outside one. */
        public static final String DIVIDE_AS_THE_DATABASE = PKG + "divideAsTheDatabase";
        /** P1 (2026-12-01): legend-engine's cast that can never succeed: the value itself inside a store query (its
         *  processCast of a scalar is a no-op), Pure's raise outside one. The node's own type is the target's. */
        public static final String CAST_AS_THE_DATABASE = PKG + "castAsTheDatabase";
        /** P1 (2026-12-01): legend-engine's {@code trim}: the database's TRIM inside a store query on the databases
         *  legend-engine writes it so, Pure's elsewhere and outside a store query. */
        public static final String TRIM_AS_THE_DATABASE = PKG + "trimAsTheDatabase";
        /** P2: the database's own SUBSTRING over the arguments as given, and its own one-argument TRIM: the plain
         *  functions the planner settles the two above into, for a statement's database. */
        public static final String SUBSTRING_OF_THE_DATABASE = PKG + "substringOfTheDatabase";
        public static final String TRIM_OF_THE_DATABASE = PKG + "trimOfTheDatabase";
        /** P5 (the one-edition program's proof, 2026-12-02): a plain sort whose equal numbers of different types keep
         *  the order they were written in ({@code [3.0, 3, 1]} sorts to {@code [1, 3.0, 3]}), legend-pure's and
         *  legend-engine's sort: a lasting function, the same on every database and wherever it runs. */
        public static final String SORT_KEEPING_TIES = PKG + "sortKeepingTies";
        /** L4: legend-engine's {@code substr}: the database's SUBSTRING over {@code start + 1} and {@code end - start} inside a store query, Pure's outside one. */
        public static final String SUBSTR_AS_THE_DATABASE = PKG + "substrAsTheDatabase";
        /** L4: The database's own SUBSTRING over Pure's indexes as {@code start + 1} and {@code end - start}, with no range check. */
        public static final String SUBSTR_OF_THE_DATABASE = PKG + "substrOfTheDatabase";
        /** L4's flags (2026-12-03): the database's plain {@code =} of the two values, NULL never equal to NULL -- the
         *  equality legend-engine writes inside a store query under its LEGACY_SQL_NULL_UNSAFE_EQUALS flag. */
        public static final String EQUAL_OF_THE_DATABASE = PKG + "equalOfTheDatabase";
        /** L4: legend-engine's two-argument String {@code indexOf}: the database's position inside a store query, Pure's outside one. */
        public static final String INDEX_OF_AS_THE_DATABASE = PKG + "indexOfAsTheDatabase";
        /** L4: SQL's POSITION: where the second text first occurs in the first, 1-based, 0 when it does not (the database's STRPOS). */
        public static final String POSITION_OF_THE_DATABASE = PKG + "positionOfTheDatabase";
        /** L4: legend-engine's {@code round}: the database's own ROUND inside a store query (a half away from zero on DuckDB and H2), Pure's outside one. */
        public static final String ROUND_AS_THE_DATABASE = PKG + "roundAsTheDatabase";
        /** L4: The database's own ROUND over the arguments as given. */
        public static final String ROUND_OF_THE_DATABASE = PKG + "roundOfTheDatabase";
        /** L4: legend-engine's relational {@code isNumeric}: its own form on each database inside a store query, lite's outside one. */
        public static final String IS_NUMERIC_AS_THE_DATABASE = PKG + "isNumericAsTheDatabase";
        /** L4: Whether a text is a plain decimal number: an optional minus sign, digits, and optionally a point and digits, the whole text; NULL of NULL. */
        public static final String TEXT_IS_PLAIN_DECIMAL = PKG + "textIsPlainDecimal";
        /** L4: Whether a text has no cased letter ({@code LOWER(s) = UPPER(s)}); NULL of NULL. */
        public static final String TEXT_HAS_NO_CASED_LETTER = PKG + "textHasNoCasedLetter";
        /** L4: legend-engine's {@code dateDiff}: the database's own date difference for every unit inside a store query, Pure's outside one. */
        public static final String DATE_DIFF_AS_THE_DATABASE = PKG + "dateDiffAsTheDatabase";
        /** L4: The database's own date difference, for every unit. */
        public static final String DATE_DIFF_OF_THE_DATABASE = PKG + "dateDiffOfTheDatabase";
        /** L4: legend-engine's {@code splitPart}: the database's own split_part where legend-engine writes it, inside a store query; Pure's elsewhere. */
        public static final String SPLIT_PART_AS_THE_DATABASE = PKG + "splitPartAsTheDatabase";
        /** L4: The database's own split_part, its index made 1-based and nothing else. */
        public static final String SPLIT_PART_OF_THE_DATABASE = PKG + "splitPartOfTheDatabase";
        /** L4: legend-engine's {@code toDecimal}: the database's DECIMAL with no precision written where its answer was read, inside a store query; Pure's elsewhere. */
        public static final String TO_DECIMAL_AS_THE_DATABASE = PKG + "toDecimalAsTheDatabase";
        /** L4: A value read as the database's DECIMAL with no precision written: the database's own default precision and scale. */
        public static final String BARE_DECIMAL_OF_THE_DATABASE = PKG + "bareDecimalOfTheDatabase";
        /** L4: legend-engine's {@code parseInteger}: the database's own cast of the text inside a store query, on the databases legend-engine has; Pure's elsewhere. */
        public static final String PARSE_INTEGER_AS_THE_DATABASE = PKG + "parseIntegerAsTheDatabase";
        /** L4: A text read as an Integer by the database's own cast, its refusal the database's own conversion error. */
        public static final String INTEGER_CAST_OF_THE_DATABASE = PKG + "integerCastOfTheDatabase";
        /** L4: legend-engine's {@code parseFloat}: the database's own cast of the text inside a store query, on the databases legend-engine has; Pure's elsewhere. */
        public static final String PARSE_FLOAT_AS_THE_DATABASE = PKG + "parseFloatAsTheDatabase";
        /** L4: A text read as a Float by the database's own cast, its refusal the database's own conversion error. */
        public static final String FLOAT_CAST_OF_THE_DATABASE = PKG + "floatCastOfTheDatabase";
        /** L4: legend-engine's {@code toOne} of an operand that is always empty: the operand's SQL null inside a store query (no check), Pure's raise outside one. */
        public static final String TO_ONE_OF_EMPTY_AS_THE_DATABASE = PKG + "toOneOfEmptyAsTheDatabase";
        /** L4: legend-engine's {@code toString} of a Float: the database's own cast to text inside a store query, on the databases legend-engine has; Pure's elsewhere. */
        public static final String FLOAT_TEXT_AS_THE_DATABASE = PKG + "floatTextAsTheDatabase";
        /** L4: A Float's text as the database's own cast to text writes it, a Float literal written as the exact numeric of its shortest digits. */
        public static final String FLOAT_TEXT_OF_THE_DATABASE = PKG + "floatTextOfTheDatabase";
        /** L4: A Float's text as the database's own cast to text writes it, a Float literal read as the database's double first. */
        public static final String FLOAT_TEXT_OF_THE_DATABASES_DOUBLE = PKG + "floatTextOfTheDatabasesDouble";
        /** L4: legend-engine's {@code toString} of a DateTime: the database's own cast to text inside a store query, on the databases legend-engine has; Pure's elsewhere. */
        public static final String DATE_TIME_TEXT_AS_THE_DATABASE = PKG + "dateTimeTextAsTheDatabase";
        /** L4: A DateTime's text as the database's own cast to text writes it. */
        public static final String DATE_TIME_TEXT_OF_THE_DATABASE = PKG + "dateTimeTextOfTheDatabase";
        /** L4: legend-engine's {@code max} of two numbers: inside a store query the database's own CASE over the two (an Integer and a Float answer a Float), outside one Pure's, keeping a tie's first argument. */
        public static final String MAX_OF_TWO_AS_THE_DATABASE = PKG + "maxOfTwoAsTheDatabase";
        /** Ruling 7 (the user, 2026-12-05: "the upstream compatibility editions can cut if that's what pure/engine do,
         *  we should not cut timestamps in lite though"): legend-engine's {@code executeInDb}, which sends its text's
         *  values whole and lets the database hold each as it does -- a date-time column H2 declares finer than the
         *  target keeps is the target's finest, and a value of more digits is the database's to round or cut. Lite's
         *  and legend-pure's keep {@code executeInDb}, whose reading refuses what the target cannot hold (S181). */
        public static final String EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS = PKG + "executeInDbAsTheDatabaseHolds";
        /** L4: legend-engine's {@code min} of two numbers: inside a store query the database's own CASE over the two, outside one Pure's. */
        public static final String MIN_OF_TWO_AS_THE_DATABASE = PKG + "minOfTwoAsTheDatabase";
        /** L4: legend-engine's {@code rem}: no zero check inside a store query, Pure's raise outside one. */
        public static final String REM_AS_THE_DATABASE = PKG + "remAsTheDatabase";
        /** L4: lite's {@code quotient} at legend-engine's meaning: no zero check inside a store query. */
        public static final String QUOTIENT_AS_THE_DATABASE = PKG + "quotientAsTheDatabase";
        /** L4: legend-engine's {@code sqrt}: the database's own answer for a negative number inside a store query, Pure's raise outside one. */
        public static final String SQRT_AS_THE_DATABASE = PKG + "sqrtAsTheDatabase";
        /** L4: legend-engine's {@code asin}: the database's own answer outside the domain inside a store query. */
        public static final String ASIN_AS_THE_DATABASE = PKG + "asinAsTheDatabase";
        /** L4: legend-engine's {@code acos}: the database's own answer outside the domain inside a store query. */
        public static final String ACOS_AS_THE_DATABASE = PKG + "acosAsTheDatabase";
        /** L4: legend-engine's {@code bitShiftLeft}: the database's own shift inside a store query, Pure's bound outside one. */
        public static final String BIT_SHIFT_LEFT_AS_THE_DATABASE = PKG + "bitShiftLeftAsTheDatabase";
        /** L4: legend-engine's {@code bitShiftRight}: the database's own shift inside a store query, Pure's bound outside one. */
        public static final String BIT_SHIFT_RIGHT_AS_THE_DATABASE = PKG + "bitShiftRightAsTheDatabase";
        /** L4: legend-engine's three-argument {@code range}: no zero-step check inside a store query. */
        public static final String RANGE_AS_THE_DATABASE = PKG + "rangeAsTheDatabase";
        /** L4: legend-engine's {@code toOne} of a value that may be empty: no check inside a store query, Pure's raise outside one. */
        public static final String TO_ONE_AS_THE_DATABASE = PKG + "toOneAsTheDatabase";
        /** L4: legend-engine's {@code slice} of a list: the database's own slice of inverted bounds inside a store query, Pure's raise outside one. */
        public static final String SLICE_AS_THE_DATABASE = PKG + "sliceAsTheDatabase";
        /** L4: {@code max} keeping the element its Pure body keeps of a tie of value: the last written of a list, the first of two arguments. */
        public static final String MAX_KEEPING_TIES = PKG + "maxKeepingTies";
        /** L4: A number's {@code min} as its Pure body's left fold: the last written of a tie of value in a list, the first of two arguments. */
        public static final String MIN_AS_A_FOLD = PKG + "minAsAFold";
        /** L4: The generic {@code min} as an end of its stable sort: the first written of a tie of value. */
        public static final String MIN_AS_A_SORT = PKG + "minAsASort";
        /** L4: {@code greatest} as an end of a stable sort: the last written of a tie of value. */
        public static final String GREATEST_KEEPING_TIES = PKG + "greatestKeepingTies";
        /** L4: {@code least} as an end of a stable sort: the first written of a tie of value. */
        public static final String LEAST_KEEPING_TIES = PKG + "leastKeepingTies";
        /** L4: A TDS cell's text, {@code word} where the cell is empty. */
        public static final String CELL_TEXT_WRITING_EMPTY = PKG + "cellTextWritingEmpty";
        /** L4: {@code makeString} with an empty element's text written as {@code word}, so that the join skips none. */
        public static final String MAKE_STRING_WRITING_EMPTY = PKG + "makeStringWritingEmpty";
        /** L4: {@code parseJSON} as legend-pure's parser reads a text (json-simple 1.1.1): two objects with no comma
         *  between them, {@code }{}, read as two elements, {@code },{}. */
        public static final String PARSE_JSON_LENIENTLY = PKG + "parseJsonLeniently";
        /** The one-edition program's census C11 (2026-12-03): a DateTime's text as legend-pure prints it, which
         *  legend-pure's edition, and legend-engine's outside a store query, write for {@code toString} of a DateTime: a
         *  written DateTime its written text and {@code +0000} (legend-pure keeps a literal's written precision, which
         *  no timestamp carries), any other lite's own text (the user's "go with lite in the middle", 2026-11-26). */
        public static final String DATE_TIME_TEXT_AS_PURE = PKG + "dateTimeTextAsPure";
        /** C11: {@code format} as legend-pure prints a written DateTime in a {@code %s} or bare {@code %t} slot
         *  ({@link #DATE_TIME_TEXT_AS_PURE}'s text), which legend-pure's and legend-engine's editions write for
         *  {@code format}. */
        public static final String FORMAT_AS_PURE = PKG + "formatAsPure";

        private Lite() {
        }
    }

    /** The compatibility doors' comparisons by name (step 6B, slice 7, 2026-11-28; see {@link Lite#EQUAL_AS_WRITTEN}):
     *  the catalogue's named set for them (NativeCatalogGovernanceTest), each the compiler's own. */
    public static final java.util.Set<String> DOORS_COMPARISONS = java.util.Set.of(
            Lite.EQUAL_AS_WRITTEN, Lite.EQUAL_AS_WRITTEN_IN_PLACE, Lite.EQ_AS_WRITTEN, Lite.CONTAINS_AS_WRITTEN,
            Lite.CONTAINS_AS_WRITTEN_IN_PLACE, Lite.IN_AS_WRITTEN, Lite.IN_AS_WRITTEN_IN_PLACE,
            Lite.TDS_CONTAINS_AS_WRITTEN, Lite.TDS_CONTAINS_AS_WRITTEN_IN_PLACE,
            Lite.IN_RELATION_AS_WRITTEN, Lite.IN_RELATION_AS_WRITTEN_IN_PLACE,
            Lite.INDEX_OF_AS_WRITTEN, Lite.REMOVE_DUPLICATES_AS_WRITTEN,
            Lite.LESS_THAN_AS_WRITTEN, Lite.LESS_THAN_EQUAL_AS_WRITTEN, Lite.GREATER_THAN_AS_WRITTEN,
            Lite.GREATER_THAN_EQUAL_AS_WRITTEN);

    /** The one-edition proof's functions (2026-12-02): the core's functions the type-checker writes for an edition's
     *  meaning, each named by what it does, and the plain ones the planner settles them into; the compiler's own, never
     *  a user's call. The catalogue's named set for them (NativeCatalogGovernanceTest). */
    public static final java.util.Set<String> EDITIONS_FUNCTIONS = java.util.Set.of(
            Lite.SUBSTRING_AS_THE_DATABASE, Lite.DIVIDE_AS_THE_DATABASE, Lite.CAST_AS_THE_DATABASE,
            Lite.TRIM_AS_THE_DATABASE, Lite.SUBSTRING_OF_THE_DATABASE, Lite.TRIM_OF_THE_DATABASE,
            Lite.SORT_KEEPING_TIES,
            // L4 of the one-edition program (2026-12-02): the rest of the doors' tables, as functions
            Lite.SUBSTR_AS_THE_DATABASE,
            Lite.SUBSTR_OF_THE_DATABASE,
            Lite.EQUAL_OF_THE_DATABASE,
            Lite.INDEX_OF_AS_THE_DATABASE,
            Lite.POSITION_OF_THE_DATABASE,
            Lite.ROUND_AS_THE_DATABASE,
            Lite.ROUND_OF_THE_DATABASE,
            Lite.IS_NUMERIC_AS_THE_DATABASE,
            Lite.TEXT_IS_PLAIN_DECIMAL,
            Lite.TEXT_HAS_NO_CASED_LETTER,
            Lite.DATE_DIFF_AS_THE_DATABASE,
            Lite.DATE_DIFF_OF_THE_DATABASE,
            Lite.SPLIT_PART_AS_THE_DATABASE,
            Lite.SPLIT_PART_OF_THE_DATABASE,
            Lite.TO_DECIMAL_AS_THE_DATABASE,
            Lite.BARE_DECIMAL_OF_THE_DATABASE,
            Lite.PARSE_INTEGER_AS_THE_DATABASE,
            Lite.INTEGER_CAST_OF_THE_DATABASE,
            Lite.PARSE_FLOAT_AS_THE_DATABASE,
            Lite.FLOAT_CAST_OF_THE_DATABASE,
            Lite.TO_ONE_OF_EMPTY_AS_THE_DATABASE,
            Lite.FLOAT_TEXT_AS_THE_DATABASE,
            Lite.FLOAT_TEXT_OF_THE_DATABASE,
            Lite.FLOAT_TEXT_OF_THE_DATABASES_DOUBLE,
            Lite.DATE_TIME_TEXT_AS_THE_DATABASE,
            Lite.DATE_TIME_TEXT_OF_THE_DATABASE,
            Lite.MAX_OF_TWO_AS_THE_DATABASE,
            Lite.MIN_OF_TWO_AS_THE_DATABASE,
            Lite.EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS,
            Lite.REM_AS_THE_DATABASE,
            Lite.QUOTIENT_AS_THE_DATABASE,
            Lite.SQRT_AS_THE_DATABASE,
            Lite.ASIN_AS_THE_DATABASE,
            Lite.ACOS_AS_THE_DATABASE,
            Lite.BIT_SHIFT_LEFT_AS_THE_DATABASE,
            Lite.BIT_SHIFT_RIGHT_AS_THE_DATABASE,
            Lite.RANGE_AS_THE_DATABASE,
            Lite.TO_ONE_AS_THE_DATABASE,
            Lite.SLICE_AS_THE_DATABASE,
            Lite.MAX_KEEPING_TIES,
            Lite.MIN_AS_A_FOLD,
            Lite.MIN_AS_A_SORT,
            Lite.GREATEST_KEEPING_TIES,
            Lite.LEAST_KEEPING_TIES,
            Lite.CELL_TEXT_WRITING_EMPTY,
            Lite.MAKE_STRING_WRITING_EMPTY,
            Lite.PARSE_JSON_LENIENTLY,
            Lite.DATE_TIME_TEXT_AS_PURE,
            Lite.FORMAT_AS_PURE);

    /** The functions the type-checker alone writes, and only IN PLACE OF a call the code wrote (an edition's function
     *  for it, {@code compiler.spec.Typer.doorsOwn}), whose readers recognise the call by what its code wrote (the print
     *  door's printed rows and values, a test's asserts over joined cells, the planner's reads of a {@code toOne}): a
     *  call of one always records what its code wrote, {@code compiler.spec.typed.TypedNativeCall.written}, and is
     *  refused without it, so a rewrite that loses the record fails where it loses it, never with a wrong answer (the
     *  merge of 2026-12-03 that deleted {@code builtin.WrittenAs}: the user, "ideally merges into one way of writing",
     *  then "Okay agree with all"). The edge's {@code EditionRowsTest} holds each to an installed edition's row. */
    public static final java.util.Set<String> WRITTEN_IN_PLACE_OF_A_CALL = java.util.Set.of(
            Lite.CELL_TEXT_WRITING_EMPTY, Lite.MAKE_STRING_WRITING_EMPTY, Lite.FLOAT_TEXT_AS_THE_DATABASE,
            Lite.DATE_TIME_TEXT_AS_THE_DATABASE, Lite.TO_ONE_OF_EMPTY_AS_THE_DATABASE, Lite.TO_ONE_AS_THE_DATABASE,
            Lite.MAX_OF_TWO_AS_THE_DATABASE, Lite.MIN_OF_TWO_AS_THE_DATABASE, Lite.PARSE_JSON_LENIENTLY,
            Lite.DATE_TIME_TEXT_AS_PURE, Lite.FORMAT_AS_PURE);

    /** The compiler's own natives, which only the compiler writes (PR #118 fix round, 2026-11-18, N1; the edge
     *  follow-ups' F32): a call born with its record after the name resolver ({@code compiler.spec.Calls}) -- the type
     *  check's raise, a TDS cell's text and an in-body assert's default message. A user's call to any of the three, by
     *  any name, is refused where the user's names are resolved ({@code compiler.NameResolver}). (The legend-engine
     *  door's two substitutes for {@code substring} were among them until 2026-11-26: they were rules the door's table
     *  named from then, and are legend-engine's edition's own functions since L4, 2026-12-02.) */
    public static final java.util.Set<String> COMPILER_OWN = compilerOwn();

    private static java.util.Set<String> compilerOwn() {
        java.util.Set<String> own = new java.util.LinkedHashSet<>(
                List.of(Lite.TYPE_RAISE, Lite.CELL_TEXT, Lite.ASSERT_RAISE));
        own.addAll(DOORS_COMPARISONS);
        own.add(Lite.SUBSTRING_AS_THE_DATABASE);
        own.add(Lite.DIVIDE_AS_THE_DATABASE);
        own.add(Lite.CAST_AS_THE_DATABASE);
        own.add(Lite.TRIM_AS_THE_DATABASE);
        own.add(Lite.SUBSTRING_OF_THE_DATABASE);
        own.add(Lite.TRIM_OF_THE_DATABASE);
        own.add(Lite.SORT_KEEPING_TIES);
        own.add(Lite.SUBSTR_AS_THE_DATABASE);
        own.add(Lite.SUBSTR_OF_THE_DATABASE);
        own.add(Lite.EQUAL_OF_THE_DATABASE);
        own.add(Lite.INDEX_OF_AS_THE_DATABASE);
        own.add(Lite.POSITION_OF_THE_DATABASE);
        own.add(Lite.ROUND_AS_THE_DATABASE);
        own.add(Lite.ROUND_OF_THE_DATABASE);
        own.add(Lite.IS_NUMERIC_AS_THE_DATABASE);
        own.add(Lite.TEXT_IS_PLAIN_DECIMAL);
        own.add(Lite.TEXT_HAS_NO_CASED_LETTER);
        own.add(Lite.DATE_DIFF_AS_THE_DATABASE);
        own.add(Lite.DATE_DIFF_OF_THE_DATABASE);
        own.add(Lite.SPLIT_PART_AS_THE_DATABASE);
        own.add(Lite.SPLIT_PART_OF_THE_DATABASE);
        own.add(Lite.TO_DECIMAL_AS_THE_DATABASE);
        own.add(Lite.BARE_DECIMAL_OF_THE_DATABASE);
        own.add(Lite.PARSE_INTEGER_AS_THE_DATABASE);
        own.add(Lite.INTEGER_CAST_OF_THE_DATABASE);
        own.add(Lite.PARSE_FLOAT_AS_THE_DATABASE);
        own.add(Lite.FLOAT_CAST_OF_THE_DATABASE);
        own.add(Lite.TO_ONE_OF_EMPTY_AS_THE_DATABASE);
        own.add(Lite.FLOAT_TEXT_AS_THE_DATABASE);
        own.add(Lite.FLOAT_TEXT_OF_THE_DATABASE);
        own.add(Lite.FLOAT_TEXT_OF_THE_DATABASES_DOUBLE);
        own.add(Lite.DATE_TIME_TEXT_AS_THE_DATABASE);
        own.add(Lite.DATE_TIME_TEXT_OF_THE_DATABASE);
        own.add(Lite.MAX_OF_TWO_AS_THE_DATABASE);
        own.add(Lite.EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS);
        own.add(Lite.MIN_OF_TWO_AS_THE_DATABASE);
        own.add(Lite.REM_AS_THE_DATABASE);
        own.add(Lite.QUOTIENT_AS_THE_DATABASE);
        own.add(Lite.SQRT_AS_THE_DATABASE);
        own.add(Lite.ASIN_AS_THE_DATABASE);
        own.add(Lite.ACOS_AS_THE_DATABASE);
        own.add(Lite.BIT_SHIFT_LEFT_AS_THE_DATABASE);
        own.add(Lite.BIT_SHIFT_RIGHT_AS_THE_DATABASE);
        own.add(Lite.RANGE_AS_THE_DATABASE);
        own.add(Lite.TO_ONE_AS_THE_DATABASE);
        own.add(Lite.SLICE_AS_THE_DATABASE);
        own.add(Lite.MAX_KEEPING_TIES);
        own.add(Lite.MIN_AS_A_FOLD);
        own.add(Lite.MIN_AS_A_SORT);
        own.add(Lite.GREATEST_KEEPING_TIES);
        own.add(Lite.LEAST_KEEPING_TIES);
        own.add(Lite.CELL_TEXT_WRITING_EMPTY);
        own.add(Lite.MAKE_STRING_WRITING_EMPTY);
        own.add(Lite.PARSE_JSON_LENIENTLY);
        own.add(Lite.DATE_TIME_TEXT_AS_PURE);
        own.add(Lite.FORMAT_AS_PURE);
        return java.util.Collections.unmodifiableSet(own);
    }

    private static String liteLocalName(String fqn) {
        return fqn.substring(Lite.PKG.length());
    }

    /** Bare names of the internal-desugar IR — the governance census
     *  surface, DERIVED from the {@link Lite} constants (single point
     *  of truth). Pinned shrink-only. */
    public static final java.util.Set<String> INTERNAL_DESUGAR =
            java.util.stream.Stream.of(Lite.CAST_AS_DECLARED,
                    Lite.TYPE_AS_DECLARED, Lite.LEGACY_NAVIGATE, Lite.ROUTE,
                    Lite.LEGACY_ASSOC_PREDICATE, Lite.LEGACY_LOCAL_PROPERTY,
                    Lite.OTHERWISE, Lite.JOIN_SLOT, Lite.TDS,
                    Lite.ADJUST_TEMPORAL, Lite.TRUST_ONE, Lite.CELL_TEXT, Lite.TYPE_RAISE, Lite.ASSERT_RAISE,
                    Lite.ASOR_PK_VALUE, Lite.ASOR_DECODE_PK_MAP,
                    Lite.GROUP_BY_OVER_INSTANCES, Lite.GROUP_BY_COMPUTED_KEYS,
                    Lite.TUPLE, Lite.INLINE_VIEW, Lite.RECURSE, Lite.STAGE, Lite.WRITE_INSTANCES,
                    Lite.MERGE_INSTANCES, Lite.DELETE_INSTANCES, Lite.LINK, Lite.UNLINK, Lite.TIME_OF, Lite.AT_TIME,
                    Lite.INSTANT_IN,
                    Lite.LOCAL_IN,
                    Lite.ELEMENT_ID, Lite.IS_KIND, Lite.MIN_BY, Lite.MAX_BY, Lite.DATE_TIME_OF_TEXT, Lite.TIME_OF_TEXT,
                    Lite.QUOTIENT, Lite.SQL_SUBSTRING, Lite.SQL_POSITION, Lite.SQL_TRIM)
                    .map(Pure::liteLocalName)
                    .collect(java.util.stream.Collectors.collectingAndThen(java.util.stream.Collectors.toCollection(java.util.LinkedHashSet::new), java.util.Collections::unmodifiableSet));

    /** Bare names of the engine-vocabulary typing shims (see
     *  {@link Lite}). Pinned shrink-only. */
    public static final java.util.Set<String> ENGINE_VOCAB_SHIMS =
            java.util.stream.Stream.of(Lite.DIVIDE_ROUND,
                    Lite.NOT_EQUAL_ANSI, Lite.IS_NUMERIC, Lite.IS_DISTINCT_FROM,
                    Lite.LESS_THAN_ANY, Lite.LESS_THAN_EQUAL_ANY,
                    Lite.GREATER_THAN_ANY, Lite.GREATER_THAN_EQUAL_ANY,
                    Lite.PARSE_DATE_FORMAT, Lite.CONVERT_DATE_FORMAT,
                    Lite.CONVERT_DATE_TIME_FORMAT, Lite.CONVERT_TIME_ZONE_FORMAT)
                    .map(Pure::liteLocalName)
                    .collect(java.util.stream.Collectors.collectingAndThen(java.util.stream.Collectors.toCollection(java.util.LinkedHashSet::new), java.util.Collections::unmodifiableSet));

    /** Bare names of the user-facing lite product natives (see
     *  {@link Lite#NAVIGATE}, {@link Lite#SOURCE_URL}): these STAY
     *  bare-name resolvable. */
    /** THE to-one-wrapper recognizer — user toOne AND the lite trustOne
     * conformance spelling (one owner; ~60 raw-FQN comparisons and the
     * endsWith("::toOne") suffix-matches routed here — exact FQNs only,
     * a user function named my::customToOne never matches). */
    public static boolean isToOneCall(String qualifiedName) {
        return "meta::pure::functions::multiplicity::toOne".equals(qualifiedName)
                || Lite.TRUST_ONE.equals(qualifiedName)
                // an edition's toOne (L4 of the one-edition program, 2026-12-02): legend-engine's toOne of a value
                // that may be empty, or always is, which writes no check inside a store query -- a toOne still
                || Lite.TO_ONE_AS_THE_DATABASE.equals(qualifiedName)
                || Lite.TO_ONE_OF_EMPTY_AS_THE_DATABASE.equals(qualifiedName);
    }

    public static final java.util.Set<String> LITE_SURFACE =
            java.util.Set.of(liteLocalName(Lite.NAVIGATE),
                    liteLocalName(Lite.SOURCE_URL),
                    liteLocalName(Lite.JOIN_WITH_PREFIX),
                    liteLocalName(Lite.AS_OF_JOIN_WITH_PREFIX),
                    liteLocalName(Lite.DELETE),
                    liteLocalName(Lite.UPDATE),
                    liteLocalName(Lite.MERGE),
                    liteLocalName(Lite.EMA),
                    liteLocalName(Lite.WITHOUT),
                    liteLocalName(Lite.READ),
                    liteLocalName(Lite.HAS_SAME_ELEMENTS));

    /** The same surface by FUNCTION ID: each bare name ({@link #LITE_SURFACE}) and the lite overloads it stands for,
     *  the catalog's generated AT_ groups. EngineHandlers adds them to the engine surface, joined by id like the
     *  engine's own rows. A method, not a field: the AT_ groups are initialized after this point in the class. */
    public static java.util.Map<String, List<com.legend.model.FunctionId>> liteSurfaceFunctions() {
        // eleven names since ema joined them (2026-12-11, register: ema-moving-average): Map.of takes ten
        return java.util.Map.ofEntries(
                java.util.Map.entry(liteLocalName(Lite.NAVIGATE), AT_LEGEND_LITE_NAVIGATE),
                java.util.Map.entry(liteLocalName(Lite.SOURCE_URL), AT_LEGEND_LITE_SOURCE_URL),
                java.util.Map.entry(liteLocalName(Lite.JOIN_WITH_PREFIX), AT_LEGEND_LITE_JOIN_WITH_PREFIX),
                java.util.Map.entry(liteLocalName(Lite.AS_OF_JOIN_WITH_PREFIX), AT_LEGEND_LITE_AS_OF_JOIN_WITH_PREFIX),
                java.util.Map.entry(liteLocalName(Lite.DELETE), AT_LEGEND_LITE_DELETE),
                java.util.Map.entry(liteLocalName(Lite.UPDATE), AT_LEGEND_LITE_UPDATE),
                java.util.Map.entry(liteLocalName(Lite.MERGE), AT_LEGEND_LITE_MERGE),
                java.util.Map.entry(liteLocalName(Lite.EMA), AT_LEGEND_LITE_EMA),
                java.util.Map.entry(liteLocalName(Lite.WITHOUT), AT_LEGEND_LITE_WITHOUT),
                java.util.Map.entry(liteLocalName(Lite.READ), AT_LEGEND_LITE_READ),
                java.util.Map.entry(liteLocalName(Lite.HAS_SAME_ELEMENTS), AT_LEGEND_LITE_HAS_SAME_ELEMENTS));
    }

    /** Every registered native in the lite-internal package — the
     *  governance test's census surface. */
    public static java.util.List<String> liteInternalNatives() {
        return ALL.stream().map(NativeFunctionDefinition::qualifiedName)
                .filter(q -> q.startsWith(Lite.PKG))
                .distinct().sorted().toList();
    }

    /** Snapshot of every Pure native def, in (load-bearing) declaration order. */
    public static List<NativeFunctionDefinition> all() {
        return Collections.unmodifiableList(ALL);
    }

    // ====================================================================
    // Indexed lookup surface — the bootstrap catalog's query API.
    //
    // The catalog is fixed at class-load; the FQN indexes are built once,
    // lazily (the holder idiom guarantees every constant is registered
    // first). Consumers in BOTH phases — NameResolver's prelude (D) and
    // element compilation (F) — read these instead of building private
    // indexes of the same data.
    // ====================================================================

    private static final class Index {
        static final com.legend.base.Sealed.SealedMap<String, ClassDefinition> CLASS_BY_FQN =
                com.legend.base.Sealed.map(new java.util.HashMap<>());
        static final com.legend.base.Sealed.SealedMap<String, EnumDefinition> ENUM_BY_FQN =
                com.legend.base.Sealed.map(new java.util.HashMap<>());
        static final com.legend.base.Sealed.SealedMap<String, List<NativeFunctionDefinition>> FN_BY_FQN =
                com.legend.base.Sealed.map(new java.util.HashMap<>());
        /** bare name -> the USER-RESOLVABLE overloads across packages, in
         *  catalog order — THE LOWERING'S REGISTRATION SURFACE ONLY
         *  (a rule table registers the catalog's generated overload GROUPS, every overload
         *  named X"; untangle 4d registers by id and deletes this). Name
         *  RESOLUTION never reads it (4b.2, 2026-09-25): a bare call is
         *  served by {@code com.legend.compiler.BareNames}, and
         *  {@link Pure#nativeFunctionsAt} refuses a bare name. The lite
         *  partition: lite-internal defs are excluded, LITE_SURFACE names stay. */
        /** The FQNs a USER may name: every non-lite native and the lite product surface. */
        static final com.legend.base.Sealed.SealedSet<String> USER_RESOLVABLE_FQNS =
                com.legend.base.Sealed.set(new java.util.LinkedHashSet<>());
        /** engine signature id -> the one overload that declares it (a function's
         *  element name upstream IS its id; the id is generated from the
         *  declaration, SignatureMangle.mangle) */
        static final com.legend.base.Sealed.SealedMap<String, NativeFunctionDefinition> FN_BY_ID =
                com.legend.base.Sealed.map(new java.util.HashMap<>());

        static {
            for (ClassDefinition cd : ALL_CLASSES) {
                CLASS_BY_FQN.put(cd.qualifiedName(), cd);
            }
            for (EnumDefinition ed : ALL_ENUMS) {
                ENUM_BY_FQN.put(ed.qualifiedName(), ed);
            }
            for (NativeFunctionDefinition nfd : ALL) {
                FN_BY_FQN.computeIfAbsent(nfd.qualifiedName(), k -> com.legend.base.Sealed.list(new ArrayList<>())).add(nfd);
                FN_BY_ID.put(com.legend.model.SignatureMangle.mangle(nfd), nfd);
                String bare = nfd.qualifiedName().contains("::")
                        ? nfd.qualifiedName().substring(nfd.qualifiedName().lastIndexOf("::") + 2)
                        : nfd.qualifiedName();
                boolean userResolvable = !nfd.qualifiedName().startsWith(Lite.PKG)
                        || LITE_SURFACE.contains(bare);
                if (userResolvable) {
                    USER_RESOLVABLE_FQNS.add(nfd.qualifiedName());
                }
            }
            // the index is a constant of the process from here on (2026-11-09, base.Sealed)
            for (List<NativeFunctionDefinition> overloads : FN_BY_FQN.values()) {
                ((com.legend.base.Sealed.Seal) overloads).seal();
            }
            CLASS_BY_FQN.seal();
            ENUM_BY_FQN.seal();
            FN_BY_FQN.seal();
            USER_RESOLVABLE_FQNS.seal();
            FN_BY_ID.seal();
        }
    }

    /** The catalog overload whose engine signature id is exactly {@code qualifiedId}, if any. */
    public static @com.legend.base.Nullable NativeFunctionDefinition nativeFunctionById(String qualifiedId) {
        return Index.FN_BY_ID.get(qualifiedId);
    }

    /** The native class registered at {@code fqn}, if any. */
    public static java.util.Optional<ClassDefinition> findNativeClass(String fqn) {
        return java.util.Optional.ofNullable(Index.CLASS_BY_FQN.get(fqn));
    }

    /** The native catalog's DIRECT subclass index (super FQN &rarr; the
     * native classes declaring it), built once: "the subclasses of X" is a
     * walk of X's subtree, never a scan of the catalog. */
    private static final class SubclassIndex {
        static final java.util.Map<String, List<String>> DIRECT = build();

        private static java.util.Map<String, List<String>> build() {
            java.util.Map<String, List<String>> out = new java.util.HashMap<>();
            for (ClassDefinition cd : ALL_CLASSES) {
                for (com.legend.protocol.TypeExpression sup : cd.superClasses()) {
                    if (sup instanceof com.legend.protocol.TypeExpression.NameRef nr) {
                        out.computeIfAbsent(nr.name(), k -> new ArrayList<>())
                                .add(cd.qualifiedName());
                    }
                }
            }
            // IMMUTABLE (Invariant 3: static collection state)
            java.util.Map<String, List<String>> frozen = new java.util.HashMap<>();
            out.forEach((k, v) -> frozen.put(k, List.copyOf(v)));
            return java.util.Collections.unmodifiableMap(new java.util.LinkedHashMap<>(frozen));
        }
    }

    /** The native classes that DIRECTLY extend {@code fqn} (declaration
     * order; empty when none). */
    public static List<String> directNativeSubclasses(String fqn) {
        List<String> subs = SubclassIndex.DIRECT.get(fqn);
        return subs == null ? List.of() : subs;
    }

    /** The native enumeration registered at {@code fqn}, if any. */
    public static java.util.Optional<EnumDefinition> findNativeEnum(String fqn) {
        return java.util.Optional.ofNullable(Index.ENUM_BY_FQN.get(fqn));
    }

    /** Every native overload registered at {@code fqn} (empty when none). */
    /**
     * Whether {@code signatureKey} identifies one of the native overloads
     * registered at {@code name} — the parser-node-free membership test for
     * identity-keyed consumers (AUDIT_2026_07 §1c).
     */
    /** The catalog natives a user may name — every non-lite native and the
     *  lite product surface: the resolver's function universe (untangle 4b.1). */
    public static java.util.Set<String> userResolvableFunctionFqns() {
        return java.util.Collections.unmodifiableSet(Index.USER_RESOLVABLE_FQNS);
    }

    /** Whether the native {@code name} names is declared VARIADIC — every
     *  overload takes ONE collection parameter ({@code plus(Number[*])} & co.,
     *  upstream's arithmetic): its infix spelling {@code a + b} is the parser's
     *  n-ary carrier, one collection argument. Read off the registered
     *  signatures, never a name set. */
    public static boolean isVariadicRun(List<String> fqns) {
        List<NativeFunctionDefinition> overloads = new ArrayList<>();
        for (String fqn : fqns) {
            overloads.addAll(nativeFunctionsAt(fqn));
        }
        if (overloads.isEmpty()) {
            return false;
        }
        for (NativeFunctionDefinition d : overloads) {
            if (d.parameters().size() != 1
                    || !(d.parameters().get(0).multiplicity()
                            instanceof com.legend.protocol.Multiplicity.Concrete c
                            && c.upperBound() == null)) {
                return false;
            }
        }
        return true;
    }

    /** The catalog's overloads at an exact FQN — a DECLARATION lookup. A bare
     *  name is refused: resolution asks {@code com.legend.compiler.BareNames}
     *  (untangle 4b.2), registration names the AT_… overload groups (step 2). */
    public static List<NativeFunctionDefinition> nativeFunctionsAt(String fqn) {
        if (!fqn.contains("::")) {
            throw new IllegalArgumentException("'" + fqn + "' is a bare name, not a declaration:"
                    + " resolution goes through BareNames, registration through the AT_ overload groups");
        }
        return Index.FN_BY_FQN.getOrDefault(fqn, List.of());
    }

    /** All native class FQNs — the resolver's prelude / known-FQN universe. */
    public static java.util.Set<String> nativeClassFqns() {
        return Collections.unmodifiableSet(Index.CLASS_BY_FQN.keySet());
    }

    /** All native enumeration FQNs — the resolver's prelude / known-FQN universe. */
    public static java.util.Set<String> nativeEnumFqns() {
        return Collections.unmodifiableSet(Index.ENUM_BY_FQN.keySet());
    }

    /**
     * Parse a Pure native signature through {@link ModelFromText} and stash
     * the resulting record. Class-load fails if the signature is malformed
     * or if {@code ElementParser} refuses any grammar form &mdash; that is
     * the comprehensive parse-coverage guarantee.
     */
    private static NativeFunctionDefinition signature(String pureSignature) {
        var parsed = ModelFromText.parse(pureSignature,
                com.legend.parser.GrammarLevel.LEGEND_PLATFORM);
        if (parsed.elements().size() != 1) {
            throw new IllegalStateException(
                    "expected exactly one element parsed from: " + pureSignature
                            + " (got " + parsed.elements().size() + ")");
        }
        var el = parsed.elements().get(0);
        if (!(el instanceof NativeFunctionDefinition def)) {
            throw new IllegalStateException(
                    "expected NativeFunctionDefinition but got " + el.getClass().getSimpleName()
                            + " from: " + pureSignature);
        }
        ALL.add(def);
        return def;
    }

    // real graphFetch.pure:126-171 — the alloyConfig ctor family (every
    // overload constructs an AlloySerializationConfig; the envelope reads
    // the CALL structurally by arity)
    public static final NativeFunctionDefinition ALLOY_CONFIG__4 = signature("native function meta::pure::graphFetch::execution::alloyConfig(includeType:meta::pure::metamodel::type::Boolean[1], includeEnumType:meta::pure::metamodel::type::Boolean[1], removePropertiesWithNullValues:meta::pure::metamodel::type::Boolean[1], removePropertiesWithEmptySets:meta::pure::metamodel::type::Boolean[1]):meta::pure::graphFetch::execution::AlloySerializationConfig[1];");
    public static final NativeFunctionDefinition ALLOY_CONFIG__5 = signature("native function meta::pure::graphFetch::execution::alloyConfig(includeType:meta::pure::metamodel::type::Boolean[1], includeEnumType:meta::pure::metamodel::type::Boolean[1], removePropertiesWithNullValues:meta::pure::metamodel::type::Boolean[1], removePropertiesWithEmptySets:meta::pure::metamodel::type::Boolean[1], includeObjectReference:meta::pure::metamodel::type::Boolean[1]):meta::pure::graphFetch::execution::AlloySerializationConfig[1];");
    public static final NativeFunctionDefinition ALLOY_CONFIG__6 = signature("native function meta::pure::graphFetch::execution::alloyConfig(includeType:meta::pure::metamodel::type::Boolean[1], includeEnumType:meta::pure::metamodel::type::Boolean[1], removePropertiesWithNullValues:meta::pure::metamodel::type::Boolean[1], removePropertiesWithEmptySets:meta::pure::metamodel::type::Boolean[1], typeString:meta::pure::metamodel::type::String[1], fullyQualifiedTypePath:meta::pure::metamodel::type::Boolean[1]):meta::pure::graphFetch::execution::AlloySerializationConfig[1];");
    public static final NativeFunctionDefinition ALLOY_CONFIG__7 = signature("native function meta::pure::graphFetch::execution::alloyConfig(includeType:meta::pure::metamodel::type::Boolean[1], includeEnumType:meta::pure::metamodel::type::Boolean[1], removePropertiesWithNullValues:meta::pure::metamodel::type::Boolean[1], removePropertiesWithEmptySets:meta::pure::metamodel::type::Boolean[1], typeString:meta::pure::metamodel::type::String[1], fullyQualifiedTypePath:meta::pure::metamodel::type::Boolean[1], includeObjectReference:meta::pure::metamodel::type::Boolean[1]):meta::pure::graphFetch::execution::AlloySerializationConfig[1];");
    public static final NativeFunctionDefinition ALLOY_CONFIG__8 = signature("native function meta::pure::graphFetch::execution::alloyConfig(includeType:meta::pure::metamodel::type::Boolean[1], includeEnumType:meta::pure::metamodel::type::Boolean[1], dateTimeFormat:meta::pure::metamodel::type::String[1], removePropertiesWithNullValues:meta::pure::metamodel::type::Boolean[1], removePropertiesWithEmptySets:meta::pure::metamodel::type::Boolean[1], typeString:meta::pure::metamodel::type::String[1], fullyQualifiedTypePath:meta::pure::metamodel::type::Boolean[1], includeObjectReference:meta::pure::metamodel::type::Boolean[1]):meta::pure::graphFetch::execution::AlloySerializationConfig[1];");
    public static final NativeFunctionDefinition ABS__NUMBER_1 = signature("native function meta::pure::functions::math::abs(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Number[1];");
    public static final NativeFunctionDefinition ACOS__NUMBER_1 = signature("native function meta::pure::functions::math::acos(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition ADD__T_MANY__INTEGER_1__T_1 = signature("native function meta::pure::functions::collection::add<T>(set:T[*], offset:meta::pure::metamodel::type::Integer[1], val:T[1]):T[1..*];");
    public static final NativeFunctionDefinition ADD__T_MANY__T_1 = signature("native function meta::pure::functions::collection::add<T>(set:T[*], val:T[1]):T[1..*];");

    // CALENDAR-AGGREGATION natives (engine calendarFunctions.pure —
    // 32 fns, one shape; lowered as CASE-conditioned aggregates over
    // the LegendCalendarSchema calendar table, task G1):
    public static final NativeFunctionDefinition CAL_ANNUALIZED = signature("native function meta::pure::functions::date::calendar::annualized(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_CME = signature("native function meta::pure::functions::date::calendar::cme(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_CW = signature("native function meta::pure::functions::date::calendar::cw(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_CW_FM = signature("native function meta::pure::functions::date::calendar::cw_fm(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_C_Y_MINUS2 = signature("native function meta::pure::functions::date::calendar::CYMinus2(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_C_Y_MINUS3 = signature("native function meta::pure::functions::date::calendar::CYMinus3(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_MTD = signature("native function meta::pure::functions::date::calendar::mtd(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_P12WA = signature("native function meta::pure::functions::date::calendar::p12wa(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_P12WTD = signature("native function meta::pure::functions::date::calendar::p12wtd(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_P4WA = signature("native function meta::pure::functions::date::calendar::p4wa(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_P4WTD = signature("native function meta::pure::functions::date::calendar::p4wtd(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_P52WTD = signature("native function meta::pure::functions::date::calendar::p52wtd(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_P52WA = signature("native function meta::pure::functions::date::calendar::p52wa(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_P12MTD = signature("native function meta::pure::functions::date::calendar::p12mtd(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_PMA = signature("native function meta::pure::functions::date::calendar::pma(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_PMTD = signature("native function meta::pure::functions::date::calendar::pmtd(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_PQTD = signature("native function meta::pure::functions::date::calendar::pqtd(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_PRIOR_DAY = signature("native function meta::pure::functions::date::calendar::priorDay(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_PRIOR_YEAR = signature("native function meta::pure::functions::date::calendar::priorYear(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_PW = signature("native function meta::pure::functions::date::calendar::pw(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_PW_FM = signature("native function meta::pure::functions::date::calendar::pw_fm(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_PWA = signature("native function meta::pure::functions::date::calendar::pwa(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_PWTD = signature("native function meta::pure::functions::date::calendar::pwtd(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_PYMTD = signature("native function meta::pure::functions::date::calendar::pymtd(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_PYQTD = signature("native function meta::pure::functions::date::calendar::pyqtd(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_PYTD = signature("native function meta::pure::functions::date::calendar::pytd(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_PYWA = signature("native function meta::pure::functions::date::calendar::pywa(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_PYWTD = signature("native function meta::pure::functions::date::calendar::pywtd(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_QTD = signature("native function meta::pure::functions::date::calendar::qtd(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_REPORT_END_DAY = signature("native function meta::pure::functions::date::calendar::reportEndDay(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_WTD = signature("native function meta::pure::functions::date::calendar::wtd(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CAL_YTD = signature("native function meta::pure::functions::date::calendar::ytd(inputDate:meta::pure::metamodel::type::Date[0..1], calendarType:meta::pure::metamodel::type::String[1], endDate:meta::pure::metamodel::type::Date[1], inputValue:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Number[0..1];");
    /** date::add(date, duration) — dateExtension.pure: {@code $date->adjust($duration.number, $duration.unit)}
     *  (the StrictDate / DateTime overloads keep their input type). A kind-1 native: the SQL rule is
     *  adjust's over the Duration value's fields (DateShifts). */
    public static final NativeFunctionDefinition ADD__DATE_1__DURATION_1 = signature("native function meta::pure::functions::date::add(date:meta::pure::metamodel::type::Date[1], duration:meta::pure::functions::date::Duration[1]):meta::pure::metamodel::type::Date[1];");
    public static final NativeFunctionDefinition ADD__STRICTDATE_1__DURATION_1 = signature("native function meta::pure::functions::date::add(date:meta::pure::metamodel::type::StrictDate[1], duration:meta::pure::functions::date::Duration[1]):meta::pure::metamodel::type::StrictDate[1];");
    public static final NativeFunctionDefinition ADD__DATETIME_1__DURATION_1 = signature("native function meta::pure::functions::date::add(date:meta::pure::metamodel::type::DateTime[1], duration:meta::pure::functions::date::Duration[1]):meta::pure::metamodel::type::DateTime[1];");
    public static final NativeFunctionDefinition ADJUST__DATE_1__INTEGER_1__DURATION_UNIT_1 = signature("native function meta::pure::functions::date::adjust(date:meta::pure::metamodel::type::Date[1], number:meta::pure::metamodel::type::Integer[1], unit:meta::pure::functions::date::DurationUnit[1]):meta::pure::metamodel::type::Date[1];");
    // adjustTemporal: identical shape to adjust — the internal legacy-print
    // channel marker (Pure.Lite.ADJUST_TEMPORAL javadoc has the two-channel
    // engine evidence).
    public static final NativeFunctionDefinition ADJUST_TEMPORAL__DATE_1__INTEGER_1__DURATION_UNIT_1 = signature("native function meta::legend::lite::adjustTemporal(d:meta::pure::metamodel::type::Date[1], amount:meta::pure::metamodel::type::Integer[1], unit:meta::pure::functions::date::DurationUnit[1]):meta::pure::metamodel::type::Date[1];");
    /** The SQL-lane to-one conformance wrap (see {@link Lite#TRUST_ONE}):
     * types like toOne, lowers as IDENTITY — no runtime guard; the
     * checked semantics belong to USER toOne alone. */
    public static final NativeFunctionDefinition TRUST_ONE__T_MANY = signature("native function meta::legend::lite::trustOne<T>(values:T[*]):T[1];");
    /** A TDS cell's text (see {@link Lite#CELL_TEXT}): the text, empty where the cell is; the edge's TDSNull. */
    public static final NativeFunctionDefinition CELL_TEXT__STRING_0_1 = signature("native function meta::legend::lite::cellText(text:meta::pure::metamodel::type::String[0..1]):meta::pure::metamodel::type::String[1];");
    /** An in-body assert's failure with no message of its caller's (see {@link Lite#ASSERT_RAISE}): its kind's name. */
    public static final NativeFunctionDefinition ASSERT_RAISE__STRING_1 = signature("native function meta::legend::lite::assertRaise(kind:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    /** A run-time type check's failure (see {@link Lite#TYPE_RAISE}): its kind's name and the two types' paths. */
    public static final NativeFunctionDefinition TYPE_RAISE__STRING_1__STRING_1__STRING_1 = signature("native function meta::legend::lite::typeRaise(kind:meta::pure::metamodel::type::String[1], from:meta::pure::metamodel::type::String[1], to:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    // the compatibility doors' comparisons (Lite.EQUAL_AS_WRITTEN and its ten siblings; step 6B, slice 7, 2026-11-28): one
    // beside each overload of lite's equality, identity, memberships, position and de-duplication, the same signature;
    // and ONE function for each ordering, typed Any as the mapping language's own orderings are (LESS_THAN_ANY): its rule
    // reads the operands as they are typed, never the callee's declared parameters
    public static final NativeFunctionDefinition EQUAL_AS_WRITTEN__ANY_MANY__ANY_MANY = signature("native function meta::legend::lite::equalAsWritten(left:meta::pure::metamodel::type::Any[*], right:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition EQUAL_AS_WRITTEN_IN_PLACE__ANY_MANY__ANY_MANY = signature("native function meta::legend::lite::equalAsWrittenInPlace(left:meta::pure::metamodel::type::Any[*], right:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition EQ_AS_WRITTEN__ANY_1__ANY_1 = signature("native function meta::legend::lite::eqAsWritten(left:meta::pure::metamodel::type::Any[1], right:meta::pure::metamodel::type::Any[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition CONTAINS_AS_WRITTEN__ANY_MANY__ANY_1 = signature("native function meta::legend::lite::containsAsWritten(collection:meta::pure::metamodel::type::Any[*], value:meta::pure::metamodel::type::Any[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition CONTAINS_AS_WRITTEN__Z_MANY__Z_1__FUNCTION_1 = signature("native function meta::legend::lite::containsAsWritten<Z>(collection:Z[*], value:Z[1], comparator:meta::pure::metamodel::function::Function<{Z[1],Z[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition IN_AS_WRITTEN__ANY_1__ANY_MANY = signature("native function meta::legend::lite::inAsWritten(value:meta::pure::metamodel::type::Any[1], collection:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition IN_AS_WRITTEN__ANY_0_1__ANY_MANY = signature("native function meta::legend::lite::inAsWritten(value:meta::pure::metamodel::type::Any[0..1], collection:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition CONTAINS_AS_WRITTEN_IN_PLACE__ANY_MANY__ANY_1 = signature("native function meta::legend::lite::containsAsWrittenInPlace(collection:meta::pure::metamodel::type::Any[*], value:meta::pure::metamodel::type::Any[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition CONTAINS_AS_WRITTEN_IN_PLACE__Z_MANY__Z_1__FUNCTION_1 = signature("native function meta::legend::lite::containsAsWrittenInPlace<Z>(collection:Z[*], value:Z[1], comparator:meta::pure::metamodel::function::Function<{Z[1],Z[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition IN_AS_WRITTEN_IN_PLACE__ANY_1__ANY_MANY = signature("native function meta::legend::lite::inAsWrittenInPlace(value:meta::pure::metamodel::type::Any[1], collection:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition IN_AS_WRITTEN_IN_PLACE__ANY_0_1__ANY_MANY = signature("native function meta::legend::lite::inAsWrittenInPlace(value:meta::pure::metamodel::type::Any[0..1], collection:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition TDS_CONTAINS_AS_WRITTEN__T_1__FUNCTION_MANY__TDS_1 = signature("native function meta::legend::lite::tdsContainsAsWritten<T>(object:T[1], functions:meta::pure::metamodel::function::Function<{T[1]->meta::pure::metamodel::type::Any[0..1]}>[*], tds:meta::pure::tds::TabularDataSet[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition TDS_CONTAINS_AS_WRITTEN__T_1__FUNCTION_MANY__STRING_MANY__TDS_1__FUNCTION_1 = signature("native function meta::legend::lite::tdsContainsAsWritten<T>(object:T[1], functions:meta::pure::metamodel::function::Function<{T[1]->meta::pure::metamodel::type::Any[0..1]}>[*], ids:meta::pure::metamodel::type::String[*], tds:meta::pure::tds::TabularDataSet[1], crossOperation:meta::pure::metamodel::function::Function<{meta::pure::tds::TDSRow[1],meta::pure::tds::TDSRow[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition TDS_CONTAINS_AS_WRITTEN_IN_PLACE__T_1__FUNCTION_MANY__TDS_1 = signature("native function meta::legend::lite::tdsContainsAsWrittenInPlace<T>(object:T[1], functions:meta::pure::metamodel::function::Function<{T[1]->meta::pure::metamodel::type::Any[0..1]}>[*], tds:meta::pure::tds::TabularDataSet[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition TDS_CONTAINS_AS_WRITTEN_IN_PLACE__T_1__FUNCTION_MANY__STRING_MANY__TDS_1__FUNCTION_1 = signature("native function meta::legend::lite::tdsContainsAsWrittenInPlace<T>(object:T[1], functions:meta::pure::metamodel::function::Function<{T[1]->meta::pure::metamodel::type::Any[0..1]}>[*], ids:meta::pure::metamodel::type::String[*], tds:meta::pure::tds::TabularDataSet[1], crossOperation:meta::pure::metamodel::function::Function<{meta::pure::tds::TDSRow[1],meta::pure::tds::TDSRow[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition IN_RELATION_AS_WRITTEN__U_0_1__RELATION_1 = signature("native function meta::legend::lite::inRelationAsWritten<U,Z>(value:U[0..1], rel:meta::pure::metamodel::relation::Relation<Z=(?:U)>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition IN_RELATION_AS_WRITTEN_IN_PLACE__U_0_1__RELATION_1 = signature("native function meta::legend::lite::inRelationAsWrittenInPlace<U,Z>(value:U[0..1], rel:meta::pure::metamodel::relation::Relation<Z=(?:U)>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition INDEX_OF_AS_WRITTEN__T_MANY__T_1 = signature("native function meta::legend::lite::indexOfAsWritten<T>(set:T[*], value:T[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition REMOVE_DUPLICATES_AS_WRITTEN__T_MANY = signature("native function meta::legend::lite::removeDuplicatesAsWritten<T>(col:T[*]):T[*];");
    public static final NativeFunctionDefinition REMOVE_DUPLICATES_AS_WRITTEN__T_MANY__FUNCTION_0_1__FUNCTION_0_1 = signature("native function meta::legend::lite::removeDuplicatesAsWritten<T,V>(col:T[*], key:meta::pure::metamodel::function::Function<{T[1]->V[1]}>[0..1], eql:meta::pure::metamodel::function::Function<{V[1],V[1]->meta::pure::metamodel::type::Boolean[1]}>[0..1]):T[*];");
    public static final NativeFunctionDefinition REMOVE_DUPLICATES_AS_WRITTEN__T_MANY__FUNCTION_1 = signature("native function meta::legend::lite::removeDuplicatesAsWritten<T>(col:T[*], eql:meta::pure::metamodel::function::Function<{T[1],T[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):T[*];");
    public static final NativeFunctionDefinition LESS_THAN_AS_WRITTEN__ANY_0_1__ANY_0_1 = signature("native function meta::legend::lite::lessThanAsWritten(left:meta::pure::metamodel::type::Any[0..1], right:meta::pure::metamodel::type::Any[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN_EQUAL_AS_WRITTEN__ANY_0_1__ANY_0_1 = signature("native function meta::legend::lite::lessThanEqualAsWritten(left:meta::pure::metamodel::type::Any[0..1], right:meta::pure::metamodel::type::Any[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN_AS_WRITTEN__ANY_0_1__ANY_0_1 = signature("native function meta::legend::lite::greaterThanAsWritten(left:meta::pure::metamodel::type::Any[0..1], right:meta::pure::metamodel::type::Any[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN_EQUAL_AS_WRITTEN__ANY_0_1__ANY_0_1 = signature("native function meta::legend::lite::greaterThanEqualAsWritten(left:meta::pure::metamodel::type::Any[0..1], right:meta::pure::metamodel::type::Any[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition SUBSTRING_OF_THE_DATABASE__STRING_1__INTEGER_1 = signature("native function meta::legend::lite::substringOfTheDatabase(str:meta::pure::metamodel::type::String[1], start:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition SUBSTRING_OF_THE_DATABASE__STRING_1__INTEGER_1__INTEGER_1 = signature("native function meta::legend::lite::substringOfTheDatabase(str:meta::pure::metamodel::type::String[1], start:meta::pure::metamodel::type::Integer[1], end:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition SORT_KEEPING_TIES__T_m = signature("native function meta::legend::lite::sortKeepingTies<T|m>(col:T[m]):T[m];");
    public static final NativeFunctionDefinition TRIM_OF_THE_DATABASE__STRING_1 = signature("native function meta::legend::lite::trimOfTheDatabase(str:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition TRIM_AS_THE_DATABASE__STRING_1 = signature("native function meta::legend::lite::trimAsTheDatabase(str:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition SUBSTR_AS_THE_DATABASE__STRING_1__INTEGER_1 = signature("native function meta::legend::lite::substrAsTheDatabase(str:meta::pure::metamodel::type::String[1], start:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition SUBSTR_AS_THE_DATABASE__STRING_1__INTEGER_1__INTEGER_1 = signature("native function meta::legend::lite::substrAsTheDatabase(str:meta::pure::metamodel::type::String[1], start:meta::pure::metamodel::type::Integer[1], end:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition SUBSTR_OF_THE_DATABASE__STRING_1__INTEGER_1 = signature("native function meta::legend::lite::substrOfTheDatabase(str:meta::pure::metamodel::type::String[1], start:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition SUBSTR_OF_THE_DATABASE__STRING_1__INTEGER_1__INTEGER_1 = signature("native function meta::legend::lite::substrOfTheDatabase(str:meta::pure::metamodel::type::String[1], start:meta::pure::metamodel::type::Integer[1], end:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition EQUAL_OF_THE_DATABASE__ANY_MANY__ANY_MANY = signature("native function meta::legend::lite::equalOfTheDatabase(left:meta::pure::metamodel::type::Any[*], right:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition INDEX_OF_AS_THE_DATABASE__STRING_1__STRING_1 = signature("native function meta::legend::lite::indexOfAsTheDatabase(str:meta::pure::metamodel::type::String[1], toFind:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition POSITION_OF_THE_DATABASE__STRING_1__STRING_1 = signature("native function meta::legend::lite::positionOfTheDatabase(str:meta::pure::metamodel::type::String[1], toFind:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition ROUND_AS_THE_DATABASE__DECIMAL_1__INTEGER_1 = signature("native function meta::legend::lite::roundAsTheDatabase(decimal:meta::pure::metamodel::type::Decimal[1], scale:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Decimal[1];");
    public static final NativeFunctionDefinition ROUND_AS_THE_DATABASE__FLOAT_1__INTEGER_1 = signature("native function meta::legend::lite::roundAsTheDatabase(float:meta::pure::metamodel::type::Float[1], scale:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition ROUND_AS_THE_DATABASE__NUMBER_1 = signature("native function meta::legend::lite::roundAsTheDatabase(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition ROUND_OF_THE_DATABASE__DECIMAL_1__INTEGER_1 = signature("native function meta::legend::lite::roundOfTheDatabase(decimal:meta::pure::metamodel::type::Decimal[1], scale:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Decimal[1];");
    public static final NativeFunctionDefinition ROUND_OF_THE_DATABASE__FLOAT_1__INTEGER_1 = signature("native function meta::legend::lite::roundOfTheDatabase(float:meta::pure::metamodel::type::Float[1], scale:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition ROUND_OF_THE_DATABASE__NUMBER_1 = signature("native function meta::legend::lite::roundOfTheDatabase(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition IS_NUMERIC_AS_THE_DATABASE__STRING_0_1 = signature("native function meta::legend::lite::isNumericAsTheDatabase(str:meta::pure::metamodel::type::String[0..1]):meta::pure::metamodel::type::Boolean[0..1];");
    public static final NativeFunctionDefinition TEXT_IS_PLAIN_DECIMAL__STRING_0_1 = signature("native function meta::legend::lite::textIsPlainDecimal(str:meta::pure::metamodel::type::String[0..1]):meta::pure::metamodel::type::Boolean[0..1];");
    public static final NativeFunctionDefinition TEXT_HAS_NO_CASED_LETTER__STRING_0_1 = signature("native function meta::legend::lite::textHasNoCasedLetter(str:meta::pure::metamodel::type::String[0..1]):meta::pure::metamodel::type::Boolean[0..1];");
    public static final NativeFunctionDefinition DATE_DIFF_AS_THE_DATABASE__DATE_1__DATE_1__DURATION_UNIT_1 = signature("native function meta::legend::lite::dateDiffAsTheDatabase(d1:meta::pure::metamodel::type::Date[1], d2:meta::pure::metamodel::type::Date[1], du:meta::pure::functions::date::DurationUnit[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition DATE_DIFF_AS_THE_DATABASE__DATE_0_1__DATE_0_1__DURATION_UNIT_1 = signature("native function meta::legend::lite::dateDiffAsTheDatabase(d1:meta::pure::metamodel::type::Date[0..1], d2:meta::pure::metamodel::type::Date[0..1], du:meta::pure::functions::date::DurationUnit[1]):meta::pure::metamodel::type::Integer[0..1];");
    public static final NativeFunctionDefinition DATE_DIFF_OF_THE_DATABASE__DATE_1__DATE_1__DURATION_UNIT_1 = signature("native function meta::legend::lite::dateDiffOfTheDatabase(d1:meta::pure::metamodel::type::Date[1], d2:meta::pure::metamodel::type::Date[1], du:meta::pure::functions::date::DurationUnit[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition DATE_DIFF_OF_THE_DATABASE__DATE_0_1__DATE_0_1__DURATION_UNIT_1 = signature("native function meta::legend::lite::dateDiffOfTheDatabase(d1:meta::pure::metamodel::type::Date[0..1], d2:meta::pure::metamodel::type::Date[0..1], du:meta::pure::functions::date::DurationUnit[1]):meta::pure::metamodel::type::Integer[0..1];");
    public static final NativeFunctionDefinition SPLIT_PART_AS_THE_DATABASE__STRING_0_1__STRING_1__INTEGER_1 = signature("native function meta::legend::lite::splitPartAsTheDatabase(str:meta::pure::metamodel::type::String[0..1], token:meta::pure::metamodel::type::String[1], part:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[0..1];");
    public static final NativeFunctionDefinition SPLIT_PART_OF_THE_DATABASE__STRING_0_1__STRING_1__INTEGER_1 = signature("native function meta::legend::lite::splitPartOfTheDatabase(str:meta::pure::metamodel::type::String[0..1], token:meta::pure::metamodel::type::String[1], part:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[0..1];");
    public static final NativeFunctionDefinition TO_DECIMAL_AS_THE_DATABASE__NUMBER_1 = signature("native function meta::legend::lite::toDecimalAsTheDatabase(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Decimal[1];");
    public static final NativeFunctionDefinition BARE_DECIMAL_OF_THE_DATABASE__NUMBER_1 = signature("native function meta::legend::lite::bareDecimalOfTheDatabase(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Decimal[1];");
    public static final NativeFunctionDefinition PARSE_INTEGER_AS_THE_DATABASE__STRING_1 = signature("native function meta::legend::lite::parseIntegerAsTheDatabase(string:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition INTEGER_CAST_OF_THE_DATABASE__STRING_1 = signature("native function meta::legend::lite::integerCastOfTheDatabase(string:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition PARSE_FLOAT_AS_THE_DATABASE__STRING_1 = signature("native function meta::legend::lite::parseFloatAsTheDatabase(string:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition FLOAT_CAST_OF_THE_DATABASE__STRING_1 = signature("native function meta::legend::lite::floatCastOfTheDatabase(string:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition TO_ONE_OF_EMPTY_AS_THE_DATABASE__T_MANY = signature("native function meta::legend::lite::toOneOfEmptyAsTheDatabase<T>(values:T[*]):T[1];");
    public static final NativeFunctionDefinition FLOAT_TEXT_AS_THE_DATABASE__FLOAT_1 = signature("native function meta::legend::lite::floatTextAsTheDatabase(value:meta::pure::metamodel::type::Float[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition FLOAT_TEXT_OF_THE_DATABASE__FLOAT_1 = signature("native function meta::legend::lite::floatTextOfTheDatabase(value:meta::pure::metamodel::type::Float[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition FLOAT_TEXT_OF_THE_DATABASES_DOUBLE__FLOAT_1 = signature("native function meta::legend::lite::floatTextOfTheDatabasesDouble(value:meta::pure::metamodel::type::Float[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition DATE_TIME_TEXT_AS_THE_DATABASE__DATE_TIME_1 = signature("native function meta::legend::lite::dateTimeTextAsTheDatabase(value:meta::pure::metamodel::type::DateTime[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition DATE_TIME_TEXT_OF_THE_DATABASE__DATE_TIME_1 = signature("native function meta::legend::lite::dateTimeTextOfTheDatabase(value:meta::pure::metamodel::type::DateTime[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS__STRING_1__CONN_1__INTEGER_1__INTEGER_1 = signature("native function meta::legend::lite::executeInDbAsTheDatabaseHolds(sql:meta::pure::metamodel::type::String[1], databaseConnection:meta::external::store::relational::runtime::DatabaseConnection[1], timeOutInSeconds:meta::pure::metamodel::type::Integer[1], fetchSize:meta::pure::metamodel::type::Integer[1]):meta::relational::metamodel::execute::ResultSet[1];");
    public static final NativeFunctionDefinition EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS__STRING_1__CONN_1 = signature("native function meta::legend::lite::executeInDbAsTheDatabaseHolds(sql:meta::pure::metamodel::type::String[1], databaseConnection:meta::external::store::relational::runtime::DatabaseConnection[1]):meta::relational::metamodel::execute::ResultSet[1];");
    public static final NativeFunctionDefinition EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS__STRING_1__CONNECTION_STORE_1 = signature("native function meta::legend::lite::executeInDbAsTheDatabaseHolds(sql:meta::pure::metamodel::type::String[1], connectionStore:meta::core::runtime::ConnectionStore[1]):meta::relational::metamodel::execute::ResultSet[1];");
    public static final NativeFunctionDefinition MAX_OF_TWO_AS_THE_DATABASE__NUMBER_1__NUMBER_1 = signature("native function meta::legend::lite::maxOfTwoAsTheDatabase(left:meta::pure::metamodel::type::Number[1], right:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Number[1];");
    public static final NativeFunctionDefinition MIN_OF_TWO_AS_THE_DATABASE__NUMBER_1__NUMBER_1 = signature("native function meta::legend::lite::minOfTwoAsTheDatabase(left:meta::pure::metamodel::type::Number[1], right:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Number[1];");
    public static final NativeFunctionDefinition REM_AS_THE_DATABASE__NUMBER_1__NUMBER_1 = signature("native function meta::legend::lite::remAsTheDatabase(dividend:meta::pure::metamodel::type::Number[1], divisor:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Number[1];");
    public static final NativeFunctionDefinition QUOTIENT_AS_THE_DATABASE__INTEGER_1__INTEGER_1 = signature("native function meta::legend::lite::quotientAsTheDatabase(dividend:meta::pure::metamodel::type::Integer[1], divisor:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition SQRT_AS_THE_DATABASE__NUMBER_1 = signature("native function meta::legend::lite::sqrtAsTheDatabase(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition ASIN_AS_THE_DATABASE__NUMBER_1 = signature("native function meta::legend::lite::asinAsTheDatabase(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition ACOS_AS_THE_DATABASE__NUMBER_1 = signature("native function meta::legend::lite::acosAsTheDatabase(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition BIT_SHIFT_LEFT_AS_THE_DATABASE__INTEGER_1__INTEGER_1 = signature("native function meta::legend::lite::bitShiftLeftAsTheDatabase(arg:meta::pure::metamodel::type::Integer[1], n:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition BIT_SHIFT_RIGHT_AS_THE_DATABASE__INTEGER_1__INTEGER_1 = signature("native function meta::legend::lite::bitShiftRightAsTheDatabase(arg:meta::pure::metamodel::type::Integer[1], n:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition RANGE_AS_THE_DATABASE__INTEGER_1__INTEGER_1__INTEGER_1 = signature("native function meta::legend::lite::rangeAsTheDatabase(start:meta::pure::metamodel::type::Integer[1], stop:meta::pure::metamodel::type::Integer[1], step:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Integer[*];");
    public static final NativeFunctionDefinition TO_ONE_AS_THE_DATABASE__T_MANY = signature("native function meta::legend::lite::toOneAsTheDatabase<T>(values:T[*]):T[1];");
    public static final NativeFunctionDefinition TO_ONE_AS_THE_DATABASE__T_MANY__STRING_1 = signature("native function meta::legend::lite::toOneAsTheDatabase<T>(values:T[*], message:meta::pure::metamodel::type::String[1]):T[1];");
    public static final NativeFunctionDefinition SLICE_AS_THE_DATABASE__T_MANY__INTEGER_1__INTEGER_1 = signature("native function meta::legend::lite::sliceAsTheDatabase<T>(set:T[*], start:meta::pure::metamodel::type::Integer[1], end:meta::pure::metamodel::type::Integer[1]):T[*];");
    public static final NativeFunctionDefinition MAX_KEEPING_TIES__T_MANY = signature("native function meta::legend::lite::maxKeepingTies<T>(values:T[*]):T[0..1];");
    public static final NativeFunctionDefinition MAX_KEEPING_TIES__T_1_MANY = signature("native function meta::legend::lite::maxKeepingTies<T>(values:T[1..*]):T[1];");
    public static final NativeFunctionDefinition MAX_KEEPING_TIES__T_1__T_1 = signature("native function meta::legend::lite::maxKeepingTies<T>(left:T[1], right:T[1]):T[1];");
    public static final NativeFunctionDefinition MAX_KEEPING_TIES__T_1_MANY__FUNCTION_1 = signature("native function meta::legend::lite::maxKeepingTies<T>(col:T[1..*], comp:meta::pure::metamodel::function::Function<{T[1],T[1]->meta::pure::metamodel::type::Integer[1]}>[1]):T[1];");
    public static final NativeFunctionDefinition MIN_AS_A_FOLD__T_MANY = signature("native function meta::legend::lite::minAsAFold<T>(values:T[*]):T[0..1];");
    public static final NativeFunctionDefinition MIN_AS_A_FOLD__T_1_MANY = signature("native function meta::legend::lite::minAsAFold<T>(values:T[1..*]):T[1];");
    public static final NativeFunctionDefinition MIN_AS_A_FOLD__T_1__T_1 = signature("native function meta::legend::lite::minAsAFold<T>(left:T[1], right:T[1]):T[1];");
    public static final NativeFunctionDefinition MIN_AS_A_SORT__T_MANY = signature("native function meta::legend::lite::minAsASort<T>(values:T[*]):T[0..1];");
    public static final NativeFunctionDefinition MIN_AS_A_SORT__T_1_MANY = signature("native function meta::legend::lite::minAsASort<T>(values:T[1..*]):T[1];");
    public static final NativeFunctionDefinition MIN_AS_A_SORT__T_1_MANY__FUNCTION_1 = signature("native function meta::legend::lite::minAsASort<T>(col:T[1..*], comp:meta::pure::metamodel::function::Function<{T[1],T[1]->meta::pure::metamodel::type::Integer[1]}>[1]):T[1];");
    public static final NativeFunctionDefinition GREATEST_KEEPING_TIES__T_MANY = signature("native function meta::legend::lite::greatestKeepingTies<T>(values:T[*]):T[0..1];");
    public static final NativeFunctionDefinition GREATEST_KEEPING_TIES__T_1_MANY = signature("native function meta::legend::lite::greatestKeepingTies<T>(values:T[1..*]):T[1];");
    public static final NativeFunctionDefinition LEAST_KEEPING_TIES__T_MANY = signature("native function meta::legend::lite::leastKeepingTies<T>(values:T[*]):T[0..1];");
    public static final NativeFunctionDefinition LEAST_KEEPING_TIES__T_1_MANY = signature("native function meta::legend::lite::leastKeepingTies<T>(values:T[1..*]):T[1];");
    public static final NativeFunctionDefinition CELL_TEXT_WRITING_EMPTY__STRING_0_1__STRING_1 = signature("native function meta::legend::lite::cellTextWritingEmpty(text:meta::pure::metamodel::type::String[0..1], word:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition PARSE_JSON_LENIENTLY__STRING_1 = signature("native function meta::legend::lite::parseJsonLeniently(string:meta::pure::metamodel::type::String[1]):meta::json::JSONElement[1];");
    public static final NativeFunctionDefinition DATE_TIME_TEXT_AS_PURE__DATE_TIME_1 = signature("native function meta::legend::lite::dateTimeTextAsPure(value:meta::pure::metamodel::type::DateTime[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition FORMAT_AS_PURE__STRING_1__ANY_MANY = signature("native function meta::legend::lite::formatAsPure(format:meta::pure::metamodel::type::String[1], args:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition MAKE_STRING_WRITING_EMPTY__ANY_MANY__STRING_1 = signature("native function meta::legend::lite::makeStringWritingEmpty(any:meta::pure::metamodel::type::Any[*], word:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition MAKE_STRING_WRITING_EMPTY__ANY_MANY__STRING_1__STRING_1 = signature("native function meta::legend::lite::makeStringWritingEmpty(any:meta::pure::metamodel::type::Any[*], separator:meta::pure::metamodel::type::String[1], word:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition MAKE_STRING_WRITING_EMPTY__ANY_MANY__STRING_1__STRING_1__STRING_1__STRING_1 = signature("native function meta::legend::lite::makeStringWritingEmpty(any:meta::pure::metamodel::type::Any[*], prefix:meta::pure::metamodel::type::String[1], separator:meta::pure::metamodel::type::String[1], suffix:meta::pure::metamodel::type::String[1], word:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition CAST_AS_THE_DATABASE__ANY_MANY = signature("native function meta::legend::lite::castAsTheDatabase(source:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Any[*];");
    public static final NativeFunctionDefinition DIVIDE_AS_THE_DATABASE__NUMBER_1__NUMBER_1 = signature("native function meta::legend::lite::divideAsTheDatabase(left:meta::pure::metamodel::type::Number[1], right:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition DIVIDE_AS_THE_DATABASE__DECIMAL_1__DECIMAL_1__INTEGER_1 = signature("native function meta::legend::lite::divideAsTheDatabase(left:meta::pure::metamodel::type::Decimal[1], right:meta::pure::metamodel::type::Decimal[1], scale:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Decimal[1];");
    public static final NativeFunctionDefinition SUBSTRING_AS_THE_DATABASE__STRING_1__INTEGER_1 = signature("native function meta::legend::lite::substringAsTheDatabase(str:meta::pure::metamodel::type::String[1], start:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition SUBSTRING_AS_THE_DATABASE__STRING_1__INTEGER_1__INTEGER_1 = signature("native function meta::legend::lite::substringAsTheDatabase(str:meta::pure::metamodel::type::String[1], start:meta::pure::metamodel::type::Integer[1], end:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[1];");
    /** The engine id of every overload of the compiler's own natives ({@link #COMPILER_OWN}), each to its function's
     *  name -- a lookup table only, beside the declarations it is read off ({@code SignatureMangle.mangle}): the name
     *  resolver refuses a call or a reference by a signature id by it, never by cutting the user's name
     *  (IdentityGuardrailTest; an id no overload spells is no function at all, refused as unknown). */
    public static final java.util.Map<String, String> COMPILER_OWN_IDS = compilerOwnIds();

    private static java.util.Map<String, String> compilerOwnIds() {
        java.util.Map<String, String> ids = new java.util.LinkedHashMap<>();
        for (NativeFunctionDefinition own : List.of(TYPE_RAISE__STRING_1__STRING_1__STRING_1, CELL_TEXT__STRING_0_1,
                ASSERT_RAISE__STRING_1,
                SUBSTRING_AS_THE_DATABASE__STRING_1__INTEGER_1, SUBSTRING_AS_THE_DATABASE__STRING_1__INTEGER_1__INTEGER_1,
                DIVIDE_AS_THE_DATABASE__NUMBER_1__NUMBER_1, DIVIDE_AS_THE_DATABASE__DECIMAL_1__DECIMAL_1__INTEGER_1,
                CAST_AS_THE_DATABASE__ANY_MANY, TRIM_AS_THE_DATABASE__STRING_1,
                SUBSTRING_OF_THE_DATABASE__STRING_1__INTEGER_1, SUBSTRING_OF_THE_DATABASE__STRING_1__INTEGER_1__INTEGER_1,
                TRIM_OF_THE_DATABASE__STRING_1, SORT_KEEPING_TIES__T_m,
                // L4 (2026-12-02)
                SUBSTR_AS_THE_DATABASE__STRING_1__INTEGER_1, SUBSTR_AS_THE_DATABASE__STRING_1__INTEGER_1__INTEGER_1,
                SUBSTR_OF_THE_DATABASE__STRING_1__INTEGER_1, SUBSTR_OF_THE_DATABASE__STRING_1__INTEGER_1__INTEGER_1,
                EQUAL_OF_THE_DATABASE__ANY_MANY__ANY_MANY,
                INDEX_OF_AS_THE_DATABASE__STRING_1__STRING_1,
                POSITION_OF_THE_DATABASE__STRING_1__STRING_1,
                ROUND_AS_THE_DATABASE__DECIMAL_1__INTEGER_1, ROUND_AS_THE_DATABASE__FLOAT_1__INTEGER_1, ROUND_AS_THE_DATABASE__NUMBER_1,
                ROUND_OF_THE_DATABASE__DECIMAL_1__INTEGER_1, ROUND_OF_THE_DATABASE__FLOAT_1__INTEGER_1, ROUND_OF_THE_DATABASE__NUMBER_1,
                IS_NUMERIC_AS_THE_DATABASE__STRING_0_1,
                TEXT_IS_PLAIN_DECIMAL__STRING_0_1,
                TEXT_HAS_NO_CASED_LETTER__STRING_0_1,
                DATE_DIFF_AS_THE_DATABASE__DATE_1__DATE_1__DURATION_UNIT_1, DATE_DIFF_AS_THE_DATABASE__DATE_0_1__DATE_0_1__DURATION_UNIT_1,
                DATE_DIFF_OF_THE_DATABASE__DATE_1__DATE_1__DURATION_UNIT_1, DATE_DIFF_OF_THE_DATABASE__DATE_0_1__DATE_0_1__DURATION_UNIT_1,
                SPLIT_PART_AS_THE_DATABASE__STRING_0_1__STRING_1__INTEGER_1,
                SPLIT_PART_OF_THE_DATABASE__STRING_0_1__STRING_1__INTEGER_1,
                TO_DECIMAL_AS_THE_DATABASE__NUMBER_1,
                BARE_DECIMAL_OF_THE_DATABASE__NUMBER_1,
                PARSE_INTEGER_AS_THE_DATABASE__STRING_1,
                INTEGER_CAST_OF_THE_DATABASE__STRING_1,
                PARSE_FLOAT_AS_THE_DATABASE__STRING_1,
                FLOAT_CAST_OF_THE_DATABASE__STRING_1,
                TO_ONE_OF_EMPTY_AS_THE_DATABASE__T_MANY,
                FLOAT_TEXT_AS_THE_DATABASE__FLOAT_1,
                FLOAT_TEXT_OF_THE_DATABASE__FLOAT_1,
                FLOAT_TEXT_OF_THE_DATABASES_DOUBLE__FLOAT_1,
                DATE_TIME_TEXT_AS_THE_DATABASE__DATE_TIME_1,
                DATE_TIME_TEXT_OF_THE_DATABASE__DATE_TIME_1,
                MAX_OF_TWO_AS_THE_DATABASE__NUMBER_1__NUMBER_1,
                MIN_OF_TWO_AS_THE_DATABASE__NUMBER_1__NUMBER_1,
                EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS__STRING_1__CONN_1__INTEGER_1__INTEGER_1,
                EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS__STRING_1__CONN_1,
                EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS__STRING_1__CONNECTION_STORE_1,
                REM_AS_THE_DATABASE__NUMBER_1__NUMBER_1,
                QUOTIENT_AS_THE_DATABASE__INTEGER_1__INTEGER_1,
                SQRT_AS_THE_DATABASE__NUMBER_1,
                ASIN_AS_THE_DATABASE__NUMBER_1,
                ACOS_AS_THE_DATABASE__NUMBER_1,
                BIT_SHIFT_LEFT_AS_THE_DATABASE__INTEGER_1__INTEGER_1,
                BIT_SHIFT_RIGHT_AS_THE_DATABASE__INTEGER_1__INTEGER_1,
                RANGE_AS_THE_DATABASE__INTEGER_1__INTEGER_1__INTEGER_1,
                TO_ONE_AS_THE_DATABASE__T_MANY, TO_ONE_AS_THE_DATABASE__T_MANY__STRING_1,
                SLICE_AS_THE_DATABASE__T_MANY__INTEGER_1__INTEGER_1,
                MAX_KEEPING_TIES__T_MANY, MAX_KEEPING_TIES__T_1_MANY, MAX_KEEPING_TIES__T_1__T_1, MAX_KEEPING_TIES__T_1_MANY__FUNCTION_1,
                MIN_AS_A_FOLD__T_MANY, MIN_AS_A_FOLD__T_1_MANY, MIN_AS_A_FOLD__T_1__T_1,
                MIN_AS_A_SORT__T_MANY, MIN_AS_A_SORT__T_1_MANY, MIN_AS_A_SORT__T_1_MANY__FUNCTION_1,
                GREATEST_KEEPING_TIES__T_MANY, GREATEST_KEEPING_TIES__T_1_MANY,
                LEAST_KEEPING_TIES__T_MANY, LEAST_KEEPING_TIES__T_1_MANY,
                CELL_TEXT_WRITING_EMPTY__STRING_0_1__STRING_1,
                MAKE_STRING_WRITING_EMPTY__ANY_MANY__STRING_1, MAKE_STRING_WRITING_EMPTY__ANY_MANY__STRING_1__STRING_1, MAKE_STRING_WRITING_EMPTY__ANY_MANY__STRING_1__STRING_1__STRING_1__STRING_1,
                PARSE_JSON_LENIENTLY__STRING_1,
                DATE_TIME_TEXT_AS_PURE__DATE_TIME_1, FORMAT_AS_PURE__STRING_1__ANY_MANY,
                // the doors' comparisons, every overload (step 6B, slice 7)
                EQUAL_AS_WRITTEN__ANY_MANY__ANY_MANY, EQUAL_AS_WRITTEN_IN_PLACE__ANY_MANY__ANY_MANY,
                EQ_AS_WRITTEN__ANY_1__ANY_1, CONTAINS_AS_WRITTEN__ANY_MANY__ANY_1,
                CONTAINS_AS_WRITTEN__Z_MANY__Z_1__FUNCTION_1, IN_AS_WRITTEN__ANY_1__ANY_MANY,
                IN_AS_WRITTEN__ANY_0_1__ANY_MANY, CONTAINS_AS_WRITTEN_IN_PLACE__ANY_MANY__ANY_1,
                CONTAINS_AS_WRITTEN_IN_PLACE__Z_MANY__Z_1__FUNCTION_1, IN_AS_WRITTEN_IN_PLACE__ANY_1__ANY_MANY,
                IN_AS_WRITTEN_IN_PLACE__ANY_0_1__ANY_MANY, TDS_CONTAINS_AS_WRITTEN__T_1__FUNCTION_MANY__TDS_1,
                TDS_CONTAINS_AS_WRITTEN__T_1__FUNCTION_MANY__STRING_MANY__TDS_1__FUNCTION_1,
                TDS_CONTAINS_AS_WRITTEN_IN_PLACE__T_1__FUNCTION_MANY__TDS_1,
                TDS_CONTAINS_AS_WRITTEN_IN_PLACE__T_1__FUNCTION_MANY__STRING_MANY__TDS_1__FUNCTION_1,
                IN_RELATION_AS_WRITTEN__U_0_1__RELATION_1, IN_RELATION_AS_WRITTEN_IN_PLACE__U_0_1__RELATION_1,
                INDEX_OF_AS_WRITTEN__T_MANY__T_1,
                REMOVE_DUPLICATES_AS_WRITTEN__T_MANY,
                REMOVE_DUPLICATES_AS_WRITTEN__T_MANY__FUNCTION_0_1__FUNCTION_0_1,
                REMOVE_DUPLICATES_AS_WRITTEN__T_MANY__FUNCTION_1, LESS_THAN_AS_WRITTEN__ANY_0_1__ANY_0_1,
                LESS_THAN_EQUAL_AS_WRITTEN__ANY_0_1__ANY_0_1, GREATER_THAN_AS_WRITTEN__ANY_0_1__ANY_0_1,
                GREATER_THAN_EQUAL_AS_WRITTEN__ANY_0_1__ANY_0_1)) {
            ids.put(com.legend.model.SignatureMangle.mangle(own), own.qualifiedName());
        }
        return java.util.Collections.unmodifiableMap(ids);
    }
    /** A SQL island's inline view (see {@link Lite#INLINE_VIEW}): types as its relation, its windows a boundary. */
    public static final NativeFunctionDefinition INLINE_VIEW__RELATION_1 = signature("native function meta::legend::lite::inlineView<T>(rel:meta::pure::metamodel::relation::Relation<T>[1]):meta::pure::metamodel::relation::Relation<T>[1];");
    /** A recursion over a relation ({@link Lite#RECURSE}): the base's rows and, repeatedly, the step's over the previous
     *  round's, until a round yields none (the Cypher island's unbounded variable-length patterns, 2026-10-17). */
    public static final NativeFunctionDefinition RECURSE__RELATION_1__FUNCTION_1 = signature("native function meta::legend::lite::recurse<T>(base:meta::pure::metamodel::relation::Relation<T>[1], step:meta::pure::metamodel::function::Function<{meta::pure::metamodel::relation::Relation<T>[1]->meta::pure::metamodel::relation::Relation<T>[1]}>[1]):meta::pure::metamodel::relation::Relation<T>[1];");
    /** Rows computed once into a temporary table of the session and read from it after ({@link Lite#STAGE}). */
    public static final NativeFunctionDefinition STAGE__RELATION_1 = signature("native function meta::legend::lite::stage<T>(rows:meta::pure::metamodel::relation::Relation<T>[1]):meta::pure::metamodel::relation::Relation<T>[1];");
    /** The class writes ({@link Lite#WRITE_INSTANCES}, {@link Lite#MERGE_INSTANCES}, {@link Lite#DELETE_INSTANCES},
     *  {@link Lite#LINK}, {@link Lite#UNLINK}; 2026-10-20, the writes design's L2). */
    public static final NativeFunctionDefinition WRITE_INSTANCES__RELATION_1__CLASS_1__COL_SPEC_1 = signature("native function meta::legend::lite::writeInstances<X,T,Z>(rows:meta::pure::metamodel::relation::Relation<X>[1], type:meta::pure::metamodel::type::Class<T>[1], key:meta::pure::metamodel::relation::ColSpec<Z⊆X>[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition MERGE_INSTANCES__RELATION_1__CLASS_1__COL_SPEC_1 = signature("native function meta::legend::lite::mergeInstances<X,T,Z>(rows:meta::pure::metamodel::relation::Relation<X>[1], type:meta::pure::metamodel::type::Class<T>[1], key:meta::pure::metamodel::relation::ColSpec<Z⊆X>[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition DELETE_INSTANCES__RELATION_1__CLASS_1__COL_SPEC_1 = signature("native function meta::legend::lite::deleteInstances<X,T,Z>(rows:meta::pure::metamodel::relation::Relation<X>[1], type:meta::pure::metamodel::type::Class<T>[1], key:meta::pure::metamodel::relation::ColSpec<Z⊆X>[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition LINK__RELATION_1__CLASS_1__COL_SPEC_1__COL_SPEC_1 = signature("native function meta::legend::lite::link<X,T,Z,Y>(pairs:meta::pure::metamodel::relation::Relation<X>[1], type:meta::pure::metamodel::type::Class<T>[1], end:meta::pure::metamodel::relation::ColSpec<Z⊆X>[1], key:meta::pure::metamodel::relation::ColSpec<Y⊆X>[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition UNLINK__RELATION_1__CLASS_1__COL_SPEC_1__COL_SPEC_1 = signature("native function meta::legend::lite::unlink<X,T,Z,Y>(pairs:meta::pure::metamodel::relation::Relation<X>[1], type:meta::pure::metamodel::type::Class<T>[1], end:meta::pure::metamodel::relation::ColSpec<Z⊆X>[1], key:meta::pure::metamodel::relation::ColSpec<Y⊆X>[1]):meta::pure::metamodel::type::Integer[1];");

    /** The store writes ({@link Lite#DELETE}, {@link Lite#UPDATE}, {@link Lite#MERGE}; 2026-10-18, the writes design's
     *  L1): each over a store table's accessor, its value the rows the database affected. */
    public static final NativeFunctionDefinition DELETE__ACCESSOR_1__FUNCTION_1 = signature("native function meta::legend::lite::delete<T>(table:meta::pure::metamodel::relation::RelationElementAccessor<T>[1], where:meta::pure::metamodel::function::Function<{T[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition UPDATE__ACCESSOR_1__FUNCTION_1__FUNC_COL_SPEC_ARRAY_1 = signature("native function meta::legend::lite::update<T,Z>(table:meta::pure::metamodel::relation::RelationElementAccessor<T>[1], where:meta::pure::metamodel::function::Function<{T[1]->meta::pure::metamodel::type::Boolean[1]}>[1], set:meta::pure::metamodel::relation::FuncColSpecArray<{T[1]->meta::pure::metamodel::type::Any[*]}, Z>[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition MERGE__RELATION_1__ACCESSOR_1__COL_SPEC_ARRAY_1 = signature("native function meta::legend::lite::merge<X,T,Z>(rel:meta::pure::metamodel::relation::Relation<X>[1], into:meta::pure::metamodel::relation::RelationElementAccessor<T>[1], keys:meta::pure::metamodel::relation::ColSpecArray<Z⊆T>[1]):meta::pure::metamodel::type::Integer[1];");

    public static final NativeFunctionDefinition AGGREGATE__RELATION_1__AGG_COL_SPEC_1 = signature("native function meta::pure::functions::relation::aggregate<T,K,V,R>(r:meta::pure::metamodel::relation::Relation<T>[1], agg:meta::pure::metamodel::relation::AggColSpec<{T[1]->K[0..1]}, {K[*]->V[0..1]}, R>[1]):meta::pure::metamodel::relation::Relation<R>[1];");
    public static final NativeFunctionDefinition AGGREGATE__RELATION_1__AGG_COL_SPEC_ARRAY_1 = signature("native function meta::pure::functions::relation::aggregate<T,K,V,R>(r:meta::pure::metamodel::relation::Relation<T>[1], agg:meta::pure::metamodel::relation::AggColSpecArray<{T[1]->K[0..1]}, {K[*]->V[0..1]}, R>[1]):meta::pure::metamodel::relation::Relation<R>[1];");
    public static final NativeFunctionDefinition AND__BOOLEAN_1__BOOLEAN_1 = signature("native function meta::pure::functions::boolean::and(first:meta::pure::metamodel::type::Boolean[1], second:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition AND__BOOLEAN_MANY = signature("native function meta::pure::functions::collection::and(vals:meta::pure::metamodel::type::Boolean[*]):meta::pure::metamodel::type::Boolean[1];");
    // the legacy TDS sort keys asc('col') / desc('col') (SortInformation)
    public static final NativeFunctionDefinition ASC__STRING_1 = signature("native function meta::pure::tds::asc(column:meta::pure::metamodel::type::String[1]):meta::pure::tds::SortInformation[1];");
    public static final NativeFunctionDefinition DESC__STRING_1 = signature("native function meta::pure::tds::desc(column:meta::pure::metamodel::type::String[1]):meta::pure::tds::SortInformation[1];");
    public static final NativeFunctionDefinition ASCENDING__COL_SPEC_1 = signature("native function meta::pure::functions::relation::ascending<T>(column:meta::pure::metamodel::relation::ColSpec<T>[1]):meta::pure::functions::relation::SortInfo<T>[1];");
    public static final NativeFunctionDefinition ASCII__STRING_1 = signature("native function meta::pure::functions::string::ascii(source:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition ASIN__NUMBER_1 = signature("native function meta::pure::functions::math::asin(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition AS_OF_JOIN__RELATION_1__RELATION_1__FUNCTION_1 = signature("native function meta::pure::functions::relation::asOfJoin<T,V>(rel1:meta::pure::metamodel::relation::Relation<T>[1], rel2:meta::pure::metamodel::relation::Relation<V>[1], match:meta::pure::metamodel::function::Function<{T[1],V[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):meta::pure::metamodel::relation::Relation<T+V>[1];");
    public static final NativeFunctionDefinition AS_OF_JOIN__RELATION_1__RELATION_1__FUNCTION_1__FUNCTION_1 = signature("native function meta::pure::functions::relation::asOfJoin<T,V>(rel1:meta::pure::metamodel::relation::Relation<T>[1], rel2:meta::pure::metamodel::relation::Relation<V>[1], match:meta::pure::metamodel::function::Function<{T[1],V[1]->meta::pure::metamodel::type::Boolean[1]}>[1], join:meta::pure::metamodel::function::Function<{T[1],V[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):meta::pure::metamodel::relation::Relation<T+V>[1];");
    public static final NativeFunctionDefinition AS_OF_JOIN_WITH_PREFIX__RELATION_1__RELATION_1__FUNCTION_1__FUNCTION_1__STRING_1 = signature("native function meta::legend::lite::asOfJoinWithPrefix<T,V>(rel1:meta::pure::metamodel::relation::Relation<T>[1], rel2:meta::pure::metamodel::relation::Relation<V>[1], match:meta::pure::metamodel::function::Function<{T[1],V[1]->meta::pure::metamodel::type::Boolean[1]}>[1], join:meta::pure::metamodel::function::Function<{T[1],V[1]->meta::pure::metamodel::type::Boolean[1]}>[1], prefix:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::relation::Relation<T+V>[1];");
    public static final NativeFunctionDefinition ATAN2__NUMBER_1__NUMBER_1 = signature("native function meta::pure::functions::math::atan2(number1:meta::pure::metamodel::type::Number[1], number2:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition ATAN__NUMBER_1 = signature("native function meta::pure::functions::math::atan(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition AT__T_MANY__INTEGER_1 = signature("native function meta::pure::functions::collection::at<T>(set:T[*], key:meta::pure::metamodel::type::Integer[1]):T[1];");
    public static final NativeFunctionDefinition AVERAGE__NUMBER_MANY = signature("native function meta::pure::functions::math::average(numbers:meta::pure::metamodel::type::Number[*]):meta::pure::metamodel::type::Float[1];");
    // WINDOW FAMILY — VERIFIED per function 2026-07-08 against real checkouts;
    // now FULLY FAITHFUL: ranking and
    // slice are verbatim (core_functions_relation/relation/functions/
    // {ranking,slice}); the 4-arg colToAgg aggregates below (average,
    // stdDevPopulation — the ONLY aggregate window functions real pure has;
    // everything else windows via the agg-col spelling
    // ~c:{p,w,r|$r.col}:y|$y->sum()) are verbatim core_functions_standard/
    // math/aggregator. The old engine-lite 3-arg row-returning aggregate
    // forms were MADE UP (never in real pure, unlowerable, exercised only by
    // engine-lite-authored tests since rewritten) and are DELETED.
    // over(): verify the ⊆-constrained args + the String[*] overload in 4c.
    public static final NativeFunctionDefinition AVERAGE__RELATION_1__WINDOW_1__T_1__COL_SPEC_1 = signature("native function meta::pure::functions::math::average<T>(partition:meta::pure::metamodel::relation::Relation<T>[1], window:meta::pure::functions::relation::_Window<T>[1], row:T[1], colToAgg:meta::pure::metamodel::relation::ColSpec<(?:meta::pure::metamodel::type::Number)⊆T>[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition BETWEEN__NUMBER = signature("native function meta::pure::functions::boolean::between(value:meta::pure::metamodel::type::Number[0..1], lower:meta::pure::metamodel::type::Number[0..1], upper:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition BETWEEN__STRING = signature("native function meta::pure::functions::boolean::between(value:meta::pure::metamodel::type::String[0..1], lower:meta::pure::metamodel::type::String[0..1], upper:meta::pure::metamodel::type::String[0..1]):meta::pure::metamodel::type::Boolean[1];");
    // 4.145.0: upstream folded its StrictDate and DateTime overloads into ONE
    // over Date (engine core_functions_standard between.pure) — adopted as is
    public static final NativeFunctionDefinition BETWEEN__DATE = signature("native function meta::pure::functions::boolean::between(value:meta::pure::metamodel::type::Date[0..1], lower:meta::pure::metamodel::type::Date[0..1], upper:meta::pure::metamodel::type::Date[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition BIT_AND__INTEGER_1__INTEGER_1 = signature("native function meta::pure::functions::math::bitAnd(arg1:meta::pure::metamodel::type::Integer[1], arg2:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition BIT_OR__INTEGER_1__INTEGER_1 = signature("native function meta::pure::functions::math::bitOr(arg1:meta::pure::metamodel::type::Integer[1], arg2:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition BIT_SHIFT_LEFT__INTEGER_1__INTEGER_1 = signature("native function meta::pure::functions::math::bitShiftLeft(arg:meta::pure::metamodel::type::Integer[1], n:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition BIT_SHIFT_RIGHT__INTEGER_1__INTEGER_1 = signature("native function meta::pure::functions::math::bitShiftRight(arg:meta::pure::metamodel::type::Integer[1], n:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition BIT_XOR__INTEGER_1__INTEGER_1 = signature("native function meta::pure::functions::math::bitXor(arg1:meta::pure::metamodel::type::Integer[1], arg2:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition CAST__ANY_m__T_1 = signature("native function meta::pure::functions::lang::cast<T|m>(source:meta::pure::metamodel::type::Any[m], object:T[1]):T[m];");
    public static final NativeFunctionDefinition SUB_TYPE__ANY_m__T_1 = signature("native function meta::pure::functions::lang::subType<T|m>(source:meta::pure::metamodel::type::Any[m], object:T[1]):T[m];");
    public static final NativeFunctionDefinition CBRT__NUMBER_1 = signature("native function meta::pure::functions::math::cbrt(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition CEILING__NUMBER_1 = signature("native function meta::pure::functions::math::ceiling(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition CHAR__INTEGER_1 = signature("native function meta::pure::functions::string::char(source:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[1];");
    // coalesce: REAL pure is GENERIC (legend-engine core_functions_unclassified/flow/coalesce.pure)
    // — six overloads: 1-3 optional values, ifEmpty either [1] (result [1]) or [0..1] (result [0..1]).
    public static final NativeFunctionDefinition COALESCE__T_0_1__T_1 = signature("native function meta::pure::functions::flow::coalesce<T>(value:T[0..1], ifEmpty:T[1]):T[1];");
    public static final NativeFunctionDefinition COALESCE__T_0_1__T_0_1__T_1 = signature("native function meta::pure::functions::flow::coalesce<T>(value1:T[0..1], value2:T[0..1], ifEmpty:T[1]):T[1];");
    public static final NativeFunctionDefinition COALESCE__T_0_1__T_0_1__T_0_1__T_1 = signature("native function meta::pure::functions::flow::coalesce<T>(value1:T[0..1], value2:T[0..1], value3:T[0..1], ifEmpty:T[1]):T[1];");
    public static final NativeFunctionDefinition COALESCE__T_0_1__T_0_1 = signature("native function meta::pure::functions::flow::coalesce<T>(value:T[0..1], ifEmpty:T[0..1]):T[0..1];");
    public static final NativeFunctionDefinition COALESCE__T_0_1__T_0_1__T_0_1 = signature("native function meta::pure::functions::flow::coalesce<T>(value1:T[0..1], value2:T[0..1], ifEmpty:T[0..1]):T[0..1];");
    public static final NativeFunctionDefinition COALESCE__T_0_1__T_0_1__T_0_1__T_0_1 = signature("native function meta::pure::functions::flow::coalesce<T>(value1:T[0..1], value2:T[0..1], value3:T[0..1], ifEmpty:T[0..1]):T[0..1];");
    public static final NativeFunctionDefinition COMPARE__T_1__T_1 = signature("native function meta::pure::functions::lang::compare<T>(a:T[1], b:T[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition CONCATENATE__T_MANY__T_MANY = signature("native function meta::pure::functions::collection::concatenate<T>(set1:T[*], set2:T[*]):T[*];");
    public static final NativeFunctionDefinition CONCATENATE__RELATION_1__RELATION_1 = signature("native function meta::pure::functions::relation::concatenate<T>(rel1:meta::pure::metamodel::relation::Relation<T>[1], rel2:meta::pure::metamodel::relation::Relation<T>[1]):meta::pure::metamodel::relation::Relation<T>[1];");
    public static final NativeFunctionDefinition CONTAINS__ANY_MANY__ANY_1 = signature("native function meta::pure::functions::collection::contains(collection:meta::pure::metamodel::type::Any[*], value:meta::pure::metamodel::type::Any[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition CONTAINS__STRING_1__STRING_1 = signature("native function meta::pure::functions::string::contains(source:meta::pure::metamodel::type::String[1], val:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition CONTAINS__Z_MANY__Z_1__FUNCTION_1 = signature("native function meta::pure::functions::collection::contains<Z>(collection:Z[*], value:Z[1], comparator:meta::pure::metamodel::function::Function<{Z[1],Z[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition CORR__NUMBER_MANY__NUMBER_MANY = signature("native function meta::pure::functions::math::corr(numbersA:meta::pure::metamodel::type::Number[*], numbersB:meta::pure::metamodel::type::Number[*]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CORR__ROW_MAPPER_MANY = signature("native function meta::pure::functions::math::corr(covarRows:meta::pure::functions::math::mathUtility::RowMapper<meta::pure::metamodel::type::Number, meta::pure::metamodel::type::Number>[*]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition COSH__NUMBER_1 = signature("native function meta::pure::functions::math::cosh(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition COS__NUMBER_1 = signature("native function meta::pure::functions::math::cos(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition COT__NUMBER_1 = signature("native function meta::pure::functions::math::cot(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition COUNT__ANY_MANY = signature("native function meta::pure::functions::collection::count(s:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition COVAR_POPULATION__NUMBER_MANY__NUMBER_MANY = signature("native function meta::pure::functions::math::covarPopulation(numbersA:meta::pure::metamodel::type::Number[*], numbersB:meta::pure::metamodel::type::Number[*]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition COVAR_POPULATION__ROW_MAPPER_MANY = signature("native function meta::pure::functions::math::covarPopulation(covarRows:meta::pure::functions::math::mathUtility::RowMapper<meta::pure::metamodel::type::Number, meta::pure::metamodel::type::Number>[*]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition COVAR_SAMPLE__NUMBER_MANY__NUMBER_MANY = signature("native function meta::pure::functions::math::covarSample(numbersA:meta::pure::metamodel::type::Number[*], numbersB:meta::pure::metamodel::type::Number[*]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition COVAR_SAMPLE__ROW_MAPPER_MANY = signature("native function meta::pure::functions::math::covarSample(covarRows:meta::pure::functions::math::mathUtility::RowMapper<meta::pure::metamodel::type::Number, meta::pure::metamodel::type::Number>[*]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition CUMULATIVE_DISTRIBUTION__RELATION_1__WINDOW_1__T_1 = signature("native function meta::pure::functions::relation::cumulativeDistribution<T>(rel:meta::pure::metamodel::relation::Relation<T>[1], w:meta::pure::functions::relation::_Window<T>[1], row:T[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition CURRENT_USER_ID = signature("native function meta::pure::functions::runtime::currentUserId():meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition DATE_DIFF__DATE_1__DATE_1__DURATION_UNIT_1 = signature("native function meta::pure::functions::date::dateDiff(d1:meta::pure::metamodel::type::Date[1], d2:meta::pure::metamodel::type::Date[1], du:meta::pure::functions::date::DurationUnit[1]):meta::pure::metamodel::type::Integer[1];");

    // REAL engine [0..1] date overloads (core dateExtension.pure,
    // verified against the checkout): optional-date propagation —
    // d:Date[0..1] -> Integer/Date[0..1]. The strict kernel (audit
    // slice 2) demands the registrations exist.
    public static final NativeFunctionDefinition YEAR__DATE_0_1 = signature("native function meta::pure::functions::date::year(d:meta::pure::metamodel::type::Date[0..1]):meta::pure::metamodel::type::Integer[0..1];");
    public static final NativeFunctionDefinition MONTH_NUMBER__DATE_0_1 = signature("native function meta::pure::functions::date::monthNumber(d:meta::pure::metamodel::type::Date[0..1]):meta::pure::metamodel::type::Integer[0..1];");
    public static final NativeFunctionDefinition WEEK_OF_YEAR__DATE_0_1 = signature("native function meta::pure::functions::date::weekOfYear(d:meta::pure::metamodel::type::Date[0..1]):meta::pure::metamodel::type::Integer[0..1];");
    public static final NativeFunctionDefinition DATE_PART__DATE_0_1 = signature("native function meta::pure::functions::date::datePart(d:meta::pure::metamodel::type::Date[0..1]):meta::pure::metamodel::type::Date[0..1];");
    public static final NativeFunctionDefinition DATE_DIFF__DATE_0_1__DATE_0_1 = signature("native function meta::pure::functions::date::dateDiff(d1:meta::pure::metamodel::type::Date[0..1], d2:meta::pure::metamodel::type::Date[0..1], du:meta::pure::functions::date::DurationUnit[1]):meta::pure::metamodel::type::Integer[0..1];");
    public static final NativeFunctionDefinition DATE_PART__DATE_1 = signature("native function meta::pure::functions::date::datePart(d:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Date[1];");
    public static final NativeFunctionDefinition DATE__INTEGER_1 = signature("native function meta::pure::functions::date::date(year:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Date[1];");
    public static final NativeFunctionDefinition DATE__INTEGER_1__INTEGER_1 = signature("native function meta::pure::functions::date::date(year:meta::pure::metamodel::type::Integer[1], month:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Date[1];");
    public static final NativeFunctionDefinition DATE__INTEGER_1__INTEGER_1__INTEGER_1 = signature("native function meta::pure::functions::date::date(year:meta::pure::metamodel::type::Integer[1], month:meta::pure::metamodel::type::Integer[1], day:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::StrictDate[1];");
    public static final NativeFunctionDefinition DATE__INTEGER_1__INTEGER_1__INTEGER_1__INTEGER_1 = signature("native function meta::pure::functions::date::date(year:meta::pure::metamodel::type::Integer[1], month:meta::pure::metamodel::type::Integer[1], day:meta::pure::metamodel::type::Integer[1], hour:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::DateTime[1];");
    public static final NativeFunctionDefinition DATE__INTEGER_1__INTEGER_1__INTEGER_1__INTEGER_1__INTEGER_1 = signature("native function meta::pure::functions::date::date(year:meta::pure::metamodel::type::Integer[1], month:meta::pure::metamodel::type::Integer[1], day:meta::pure::metamodel::type::Integer[1], hour:meta::pure::metamodel::type::Integer[1], minute:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::DateTime[1];");
    public static final NativeFunctionDefinition DATE__INTEGER_1__INTEGER_1__INTEGER_1__INTEGER_1__INTEGER_1__NUMBER_1 = signature("native function meta::pure::functions::date::date(year:meta::pure::metamodel::type::Integer[1], month:meta::pure::metamodel::type::Integer[1], day:meta::pure::metamodel::type::Integer[1], hour:meta::pure::metamodel::type::Integer[1], minute:meta::pure::metamodel::type::Integer[1], second:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::DateTime[1];");
    public static final NativeFunctionDefinition DAY_OF_MONTH__DATE_1 = signature("native function meta::pure::functions::date::dayOfMonth(d:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition DAY_OF_WEEK_NUMBER__DATE_1 = signature("native function meta::pure::functions::date::dayOfWeekNumber(d:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Integer[1];");
    // 2-arg engine overload (dayOfWeekNumber.pure:15-24; the constraint is
    // firstDayMondayOrSundayOnly — ledger cluster 25)
    public static final NativeFunctionDefinition DAY_OF_WEEK_NUMBER__DATE_1__DAY_OF_WEEK_1 = signature("native function meta::pure::functions::date::dayOfWeekNumber(day:meta::pure::metamodel::type::Date[1], firstDay:meta::pure::functions::date::DayOfWeek[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition DAY_OF_WEEK__DATE_1 = signature("native function meta::pure::functions::date::dayOfWeek(d:meta::pure::metamodel::type::Date[1]):meta::pure::functions::date::DayOfWeek[1];");
    // day-of-week anchored shifts (engine pureToSQLQuery dyna pairs; the
    // H2 dialect emission is the semantic source — duckdbExtension has
    // them commented out): mostRecent = latest date <= anchor on the
    // target day (same-day allowed); previous excludes the anchor day.
    public static final NativeFunctionDefinition MOST_RECENT_DAY_OF_WEEK__DAY_1 = signature("native function meta::pure::functions::date::mostRecentDayOfWeek(day:meta::pure::functions::date::DayOfWeek[1]):meta::pure::metamodel::type::Date[1];");
    public static final NativeFunctionDefinition MOST_RECENT_DAY_OF_WEEK__DATE_1__DAY_1 = signature("native function meta::pure::functions::date::mostRecentDayOfWeek(date:meta::pure::metamodel::type::Date[1], day:meta::pure::functions::date::DayOfWeek[1]):meta::pure::metamodel::type::Date[1];");
    public static final NativeFunctionDefinition PREVIOUS_DAY_OF_WEEK__DAY_1 = signature("native function meta::pure::functions::date::previousDayOfWeek(day:meta::pure::functions::date::DayOfWeek[1]):meta::pure::metamodel::type::Date[1];");
    public static final NativeFunctionDefinition PREVIOUS_DAY_OF_WEEK__DATE_1__DAY_1 = signature("native function meta::pure::functions::date::previousDayOfWeek(date:meta::pure::metamodel::type::Date[1], day:meta::pure::functions::date::DayOfWeek[1]):meta::pure::metamodel::type::Date[1];");
    public static final NativeFunctionDefinition FIRST_DAY_OF_WEEK__DATE_1 = signature("native function meta::pure::functions::date::firstDayOfWeek(date:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Date[1];");
    public static final NativeFunctionDefinition DAY_OF_YEAR__DATE_1 = signature("native function meta::pure::functions::date::dayOfYear(d:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition DECODE_BASE64__STRING_1 = signature("native function meta::pure::functions::string::decodeBase64(string:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition DENSE_RANK__RELATION_1__WINDOW_1__T_1 = signature("native function meta::pure::functions::relation::denseRank<T>(rel:meta::pure::metamodel::relation::Relation<T>[1], w:meta::pure::functions::relation::_Window<T>[1], row:T[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition DESCENDING__COL_SPEC_1 = signature("native function meta::pure::functions::relation::descending<T>(column:meta::pure::metamodel::relation::ColSpec<T>[1]):meta::pure::functions::relation::SortInfo<T>[1];");
    public static final NativeFunctionDefinition DISTINCT__RELATION_1 = signature("native function meta::pure::functions::relation::distinct<T>(rel:meta::pure::metamodel::relation::Relation<T>[1]):meta::pure::metamodel::relation::Relation<T>[1];");
    public static final NativeFunctionDefinition DISTINCT__RELATION_1__COL_SPEC_ARRAY_1 = signature("native function meta::pure::functions::relation::distinct<X,T>(rel:meta::pure::metamodel::relation::Relation<T>[1], columns:meta::pure::metamodel::relation::ColSpecArray<X⊆T>[1]):meta::pure::metamodel::relation::Relation<X>[1];");
    public static final NativeFunctionDefinition IS_NUMERIC__STRING_0_1 = signature("native function meta::legend::lite::isNumeric(str:meta::pure::metamodel::type::String[0..1]):meta::pure::metamodel::type::Boolean[0..1];");
    /** A time of day (StrictTime) in SQL — lite's own: legend-pure declares the type and only prints it, legend-engine's
     *  relational lowering refuses it. {@code timeOf} reads a date-time's time of day (a CAST to TIME; its parameter
     *  the abstract Date, as every date native's: an {@code adjust} answers a Date); {@code atTime} is the date-time
     *  at a time of a date (the database's date plus time). The Cypher island's time-of-day leg,
     *  2026-10-16 (docs/CYPHER_STUDY_2026_10_15.md §12.7). */
    /** The identity of a mapped instance as a value (docs/CYPHER_TCK_TO_ZERO_PLAN_2026_10_17.md W2, 2026-10-17): the
     *  class mapping's {@code ~primaryKey} column, else its main table's {@code PRIMARY KEY} column (the engine's
     *  own precedence, ClassSources.pseudoBindings), spelled as text; a class with neither has no identity (a
     *  compile error naming it); a composite key is refused by name until spelled. Never {@code <<equality.Key>>},
     *  which is value equality. Cypher's {@code elementId(n)} and {@code id(n)}; what {@code a = b} on nodes, DISTINCT,
     *  grouping and uniqueness compare. Resolved by the store resolver (StoreResolver.elementIdRead), never lowered
     *  as a call: lite's own, no upstream counterpart. */
    public static final NativeFunctionDefinition ELEMENT_ID__ANY_0_1 = signature("native function meta::legend::lite::elementId(instance:meta::pure::metamodel::type::Any[0..1]):meta::pure::metamodel::type::String[0..1];");
    public static final NativeFunctionDefinition ELEMENT_ID__ANY_MANY = signature("native function meta::legend::lite::elementId(instances:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::String[*];");
    /** Whether a Variant holds a value of a JSON kind ({@link Lite#IS_KIND}: the kind named as Cypher names them,
     *  the lowering's JSON_TYPE test, {@code SqlExpr.JsonKindLit}); null of a null Variant. */
    public static final NativeFunctionDefinition IS_KIND__VARIANT_0_1__STRING_1 = signature("native function meta::legend::lite::isKind(variant:meta::pure::metamodel::variant::Variant[0..1], kind:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[0..1];");
    /** The value at the smallest (largest) text key over {@code rowMapper(value, key)} rows ({@link Lite#MIN_BY},
     *  {@link Lite#MAX_BY}: the lowering's ARG_MIN and ARG_MAX, a text key where Pure's own take a number). */
    public static final NativeFunctionDefinition LITE_MIN_BY__ROW_MAPPER_MANY = signature("native function meta::legend::lite::minBy<T>(colRows:meta::pure::functions::math::mathUtility::RowMapper<T, meta::pure::metamodel::type::String>[*]):T[0..1];");
    /** {@link Lite#EMA}: an ordered window's exponential moving average of its values. */
    public static final NativeFunctionDefinition LITE_EMA__NUMBER_MANY__FLOAT_1 = signature("native function meta::legend::lite::ema(numbers:meta::pure::metamodel::type::Number[*], alpha:meta::pure::metamodel::type::Float[1]):meta::pure::metamodel::type::Float[0..1];");
    public static final NativeFunctionDefinition LITE_MAX_BY__ROW_MAPPER_MANY = signature("native function meta::legend::lite::maxBy<T>(colRows:meta::pure::functions::math::mathUtility::RowMapper<T, meta::pure::metamodel::type::String>[*]):T[0..1];");
    public static final NativeFunctionDefinition TIME_OF__DATE_1 = signature("native function meta::legend::lite::timeOf(d:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::StrictTime[1];");
    public static final NativeFunctionDefinition AT_TIME__DATE_1__STRICT_TIME_1 = signature("native function meta::legend::lite::atTime(d:meta::pure::metamodel::type::Date[1], t:meta::pure::metamodel::type::StrictTime[1]):meta::pure::metamodel::type::DateTime[1];");
    /** A temporal value in text carriage ({@link Lite#DATE_TIME_OF_TEXT}, {@link Lite#TIME_OF_TEXT}): the
     *  date-time or time of day the database's ISO text spells, the text itself the cell (the TEMPORAL_TEXT label,
     *  a cast that never renders), the executor's decode the value; null of a null text. Lite's own, no upstream
     *  counterpart: legend-engine carries a date-time in the database's own type. */
    public static final NativeFunctionDefinition DATE_TIME_OF_TEXT__STRING_0_1 = signature("native function meta::legend::lite::dateTimeOfText(text:meta::pure::metamodel::type::String[0..1]):meta::pure::metamodel::type::DateTime[0..1];");
    public static final NativeFunctionDefinition TIME_OF_TEXT__STRING_0_1 = signature("native function meta::legend::lite::timeOfText(text:meta::pure::metamodel::type::String[0..1]):meta::pure::metamodel::type::StrictTime[0..1];");
    /** A named time zone, read by the database (the Cypher island's zoned date-time leg, 2026-10-16,
     *  docs/CYPHER_STUDY_2026_10_15.md §12.8): {@code instantIn} is the instant a wall time names in a zone,
     *  {@code localIn} the wall time of an instant in a zone — each two of the database's zone conversions (the
     *  convertTimeZone lowering's pair), a Pure DateTime in and out. Upstream knows zones only at formatting and on
     *  the connection; a spelled offset needs neither (the translator spells it as adjust steps). At a DST change the
     *  rule is java.time's ({@code ZonedDateTime.ofLocal}): a repeated wall time names its EARLIER offset's instant, a
     *  missing one is shifted forward by the gap (A6, 2026-11-10). Measured: Trino and Databricks follow it whole; H2 and
     *  ClickHouse read a missing wall time in its later offset; DuckDB reads a repeated one in its later offset. */
    public static final NativeFunctionDefinition QUOTIENT__INTEGER_1__INTEGER_1 = signature("native function meta::legend::lite::quotient(dividend:meta::pure::metamodel::type::Integer[1], divisor:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Integer[1];");
    /** SQL's SUBSTRING and POSITION by name ({@link Lite#SQL_SUBSTRING}, {@link Lite#SQL_POSITION}): A3, PR1. */
    public static final NativeFunctionDefinition SQL_SUBSTRING__STRING_1__INTEGER_1 = signature("native function meta::legend::lite::sqlSubstring(str:meta::pure::metamodel::type::String[1], start:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition SQL_SUBSTRING__STRING_1__INTEGER_1__INTEGER_1 = signature("native function meta::legend::lite::sqlSubstring(str:meta::pure::metamodel::type::String[1], start:meta::pure::metamodel::type::Integer[1], length:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition SQL_POSITION__STRING_1__STRING_1 = signature("native function meta::legend::lite::sqlPosition(str:meta::pure::metamodel::type::String[1], toFind:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Integer[1];");
    /** SQL's TRIM by name ({@link Lite#SQL_TRIM}): B6, 2026-11-30. */
    public static final NativeFunctionDefinition SQL_TRIM__STRING_1 = signature("native function meta::legend::lite::sqlTrim(str:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition INSTANT_IN__DATE_1__STRING_1 = signature("native function meta::legend::lite::instantIn(local:meta::pure::metamodel::type::Date[1], zone:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::DateTime[1];");
    public static final NativeFunctionDefinition LOCAL_IN__DATE_1__STRING_1 = signature("native function meta::legend::lite::localIn(instant:meta::pure::metamodel::type::Date[1], zone:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::DateTime[1];");
    public static final NativeFunctionDefinition CONVERT_TIME_ZONE_FORMAT__DATE_0_1__STRING_1__STRING_1 = signature("native function meta::legend::lite::convertTimeZoneFormat(d:meta::pure::metamodel::type::DateTime[0..1], tz:meta::pure::metamodel::type::String[1], fmt:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[0..1];");

    /** Relational FORMAT dynafunctions (convertDate('MMMyyyy') et al) — lite natives. */
    public static final NativeFunctionDefinition CONVERT_DATE_FORMAT__STRING_0_1__STRING_1 = signature("native function meta::legend::lite::convertDateFormat(str:meta::pure::metamodel::type::String[0..1], fmt:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::StrictDate[0..1];");
    public static final NativeFunctionDefinition CONVERT_DATE_TIME_FORMAT__STRING_0_1__STRING_1 = signature("native function meta::legend::lite::convertDateTimeFormat(str:meta::pure::metamodel::type::String[0..1], fmt:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::DateTime[0..1];");
    public static final NativeFunctionDefinition PARSE_DATE_FORMAT__STRING_0_1__STRING_1 = signature("native function meta::legend::lite::parseDateFormat(str:meta::pure::metamodel::type::String[0..1], fmt:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::DateTime[0..1];");
    public static final NativeFunctionDefinition DIVIDE_ROUND__NUMBER_1__NUMBER_1__INTEGER_1 = signature("native function meta::legend::lite::divideRound(left:meta::pure::metamodel::type::Number[1], right:meta::pure::metamodel::type::Number[1], scale:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition DIVIDE__NUMBER_1__NUMBER_1 = signature("native function meta::pure::functions::math::divide(left:meta::pure::metamodel::type::Number[1], right:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition DIVIDE__DECIMAL_1__DECIMAL_1__INTEGER_1 = signature("native function meta::pure::functions::math::divide(left:meta::pure::metamodel::type::Decimal[1], right:meta::pure::metamodel::type::Decimal[1], scale:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Decimal[1];");
    public static final NativeFunctionDefinition DROP__RELATION_1__INTEGER_1 = signature("native function meta::pure::functions::relation::drop<T>(rel:meta::pure::metamodel::relation::Relation<T>[1], size:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::relation::Relation<T>[1];");
    public static final NativeFunctionDefinition DROP__T_MANY__INTEGER_1 = signature("native function meta::pure::functions::collection::drop<T>(set:T[*], count:meta::pure::metamodel::type::Integer[1]):T[*];");
    public static final NativeFunctionDefinition ENCODE_BASE64__STRING_1 = signature("native function meta::pure::functions::string::encodeBase64(string:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition ENDS_WITH__STRING_1__STRING_1 = signature("native function meta::pure::functions::string::endsWith(source:meta::pure::metamodel::type::String[1], val:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ENDS_WITH__STRING_0_1__STRING_1 = signature("native function meta::pure::functions::string::endsWith(source:meta::pure::metamodel::type::String[0..1], val:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    // VERIFIED vs real legend-pure grammar/functions/boolean/equality/equal.pure:
    // equal(left:Any[*], right:Any[*]):Boolean[1] — collection equality is part
    // of the contract (identity/primitive/collection/model-defined equality).
    public static final NativeFunctionDefinition EQUAL__ANY_MANY__ANY_MANY = signature("native function meta::pure::functions::boolean::equal(left:meta::pure::metamodel::type::Any[*], right:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition EQ__ANY_1__ANY_1 = signature("native function meta::pure::functions::boolean::eq(left:meta::pure::metamodel::type::Any[1], right:meta::pure::metamodel::type::Any[1]):meta::pure::metamodel::type::Boolean[1];");
    // Identity (pointer equality) — real pure essential/boolean/equality/
    // is.pure:23 (<<PCT.platformOnly>>). NO SQL lowering: the assertIs
    // K-arm adjudicates identity in World 1 for statically-identified
    // operands (type refs, folded instance provenance); any other use
    // walls loudly at lowering — a wire carries values, not references.
    // VERBATIM real pure (platform/pure/essential/lang/eval/eval.pure),
    // arities 1-3 (real pure goes to 8; add on demand). Typed via the
    // kernel's FunctionType unification for function VALUES; lambda-literal
    // and colspec sources short-circuit in EvalChecker.
    public static final NativeFunctionDefinition EVAL__FUNCTION_1 = signature("native function meta::pure::functions::lang::eval<V|m>(func:meta::pure::metamodel::function::Function<{->V[m]}>[1]):V[m];");
    public static final NativeFunctionDefinition EVAL__FUNCTION_1__T_n = signature("native function meta::pure::functions::lang::eval<T,V|m,n>(func:meta::pure::metamodel::function::Function<{T[n]->V[m]}>[1], param:T[n]):V[m];");
    public static final NativeFunctionDefinition EVAL__FUNCTION_1__T_n__U_p = signature("native function meta::pure::functions::lang::eval<T,U,V|m,n,p>(func:meta::pure::metamodel::function::Function<{T[n],U[p]->V[m]}>[1], param1:T[n], param2:U[p]):V[m];");
    // legend-pure lang/eval.pure:24 verbatim (batch 54: pureToSQLQuery's
    // extension-dispatch prefix `$f->eval($alias, $selectColumns, $extensions)`)
    public static final NativeFunctionDefinition EVAL__FUNCTION_1__T_n__U_p__W_q = signature("native function meta::pure::functions::lang::eval<T,U,V,W|m,n,p,q>(func:meta::pure::metamodel::function::Function<{T[n],U[p],W[q]->V[m]}>[1], param1:T[n], param2:U[p], param3:W[q]):V[m];");
    // legend-pure lang/eval.pure verbatim, arities 4-6 (batch 57: the
    // post-processor dispatch `$pp->eval($select, $conn, $ctx, $extensions)`)
    public static final NativeFunctionDefinition EVAL__FUNCTION_1__4 = signature("native function meta::pure::functions::lang::eval<T,U,V,W,X|m,n,p,q,r>(func:meta::pure::metamodel::function::Function<{T[n],U[p],W[q],X[r]->V[m]}>[1], param1:T[n], param2:U[p], param3:W[q], param4:X[r]):V[m];");
    public static final NativeFunctionDefinition EVAL__FUNCTION_1__5 = signature("native function meta::pure::functions::lang::eval<T,U,V,W,X,Y|m,n,p,q,r,s>(func:meta::pure::metamodel::function::Function<{T[n],U[p],W[q],X[r],Y[s]->V[m]}>[1], param1:T[n], param2:U[p], param3:W[q], param4:X[r], param5:Y[s]):V[m];");
    public static final NativeFunctionDefinition EVAL__FUNCTION_1__6 = signature("native function meta::pure::functions::lang::eval<T,U,V,W,X,Y,Z|m,n,p,q,r,s,t>(func:meta::pure::metamodel::function::Function<{T[n],U[p],W[q],X[r],Y[s],Z[t]->V[m]}>[1], param1:T[n], param2:U[p], param3:W[q], param4:X[r], param5:Y[s], param6:Z[t]):V[m];");
    public static final NativeFunctionDefinition EXISTS__T_MANY__FUNCTION_1 = signature("native function meta::pure::functions::collection::exists<T>(value:T[*], func:meta::pure::metamodel::function::Function<{T[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition EXP__NUMBER_1 = signature("native function meta::pure::functions::math::exp(exponent:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition EXTEND__RELATION_1__AGG_COL_SPEC_1 = signature("native function meta::pure::functions::relation::extend<T,K,V,R>(r:meta::pure::metamodel::relation::Relation<T>[1], agg:meta::pure::metamodel::relation::AggColSpec<{T[1]->K[0..1]}, {K[*]->V[0..1]}, R>[1]):meta::pure::metamodel::relation::Relation<T+R>[1];");
    public static final NativeFunctionDefinition EXTEND__RELATION_1__AGG_COL_SPEC_ARRAY_1 = signature("native function meta::pure::functions::relation::extend<T,K,V,R>(r:meta::pure::metamodel::relation::Relation<T>[1], agg:meta::pure::metamodel::relation::AggColSpecArray<{T[1]->K[0..1]}, {K[*]->V[0..1]}, R>[1]):meta::pure::metamodel::relation::Relation<T+R>[1];");
    public static final NativeFunctionDefinition EXTEND__RELATION_1__FUNC_COL_SPEC_1 = signature("native function meta::pure::functions::relation::extend<T,Z>(r:meta::pure::metamodel::relation::Relation<T>[1], f:meta::pure::metamodel::relation::FuncColSpec<{T[1]->meta::pure::metamodel::type::Any[0..1]}, Z>[1]):meta::pure::metamodel::relation::Relation<T+Z>[1];");
    public static final NativeFunctionDefinition EXTEND__RELATION_1__FUNC_COL_SPEC_ARRAY_1 = signature("native function meta::pure::functions::relation::extend<T,Z>(r:meta::pure::metamodel::relation::Relation<T>[1], fs:meta::pure::metamodel::relation::FuncColSpecArray<{T[1]->meta::pure::metamodel::type::Any[*]}, Z>[1]):meta::pure::metamodel::relation::Relation<T+Z>[1];");
    public static final NativeFunctionDefinition EXTEND__RELATION_1__WINDOW_1__AGG_COL_SPEC_1 = signature("native function meta::pure::functions::relation::extend<T,K,V,R>(r:meta::pure::metamodel::relation::Relation<T>[1], window:meta::pure::functions::relation::_Window<T>[1], agg:meta::pure::metamodel::relation::AggColSpec<{meta::pure::metamodel::relation::Relation<T>[1],meta::pure::functions::relation::_Window<T>[1],T[1]->K[0..1]}, {K[*]->V[0..1]}, R>[1]):meta::pure::metamodel::relation::Relation<T+R>[1];");
    public static final NativeFunctionDefinition EXTEND__RELATION_1__WINDOW_1__AGG_COL_SPEC_ARRAY_1 = signature("native function meta::pure::functions::relation::extend<T,K,V,R>(r:meta::pure::metamodel::relation::Relation<T>[1], window:meta::pure::functions::relation::_Window<T>[1], agg:meta::pure::metamodel::relation::AggColSpecArray<{meta::pure::metamodel::relation::Relation<T>[1],meta::pure::functions::relation::_Window<T>[1],T[1]->K[0..1]}, {K[*]->V[0..1]}, R>[1]):meta::pure::metamodel::relation::Relation<T+R>[1];");
    public static final NativeFunctionDefinition EXTEND__RELATION_1__WINDOW_1__FUNC_COL_SPEC_1 = signature("native function meta::pure::functions::relation::extend<T,Z,W,R>(r:meta::pure::metamodel::relation::Relation<T>[1], window:meta::pure::functions::relation::_Window<T>[1], f:meta::pure::metamodel::relation::FuncColSpec<{meta::pure::metamodel::relation::Relation<T>[1],meta::pure::functions::relation::_Window<T>[1],T[1]->meta::pure::metamodel::type::Any[0..1]}, R>[1]):meta::pure::metamodel::relation::Relation<T+R>[1];");
    public static final NativeFunctionDefinition EXTEND__RELATION_1__WINDOW_1__FUNC_COL_SPEC_ARRAY_1 = signature("native function meta::pure::functions::relation::extend<T,Z,W,R>(r:meta::pure::metamodel::relation::Relation<T>[1], window:meta::pure::functions::relation::_Window<T>[1], f:meta::pure::metamodel::relation::FuncColSpecArray<{meta::pure::metamodel::relation::Relation<T>[1],meta::pure::functions::relation::_Window<T>[1],T[1]->meta::pure::metamodel::type::Any[*]}, R>[1]):meta::pure::metamodel::relation::Relation<T+R>[1];");
    public static final NativeFunctionDefinition FILTER__RELATION_1__FUNCTION_1 = signature("native function meta::pure::functions::relation::filter<T>(rel:meta::pure::metamodel::relation::Relation<T>[1], f:meta::pure::metamodel::function::Function<{T[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):meta::pure::metamodel::relation::Relation<T>[1];");
    // the TDS-era FQN spelling (real tds.pure filter over TabularDataSet;
    // the corpus's tableToTDS chains call it FULLY QUALIFIED)
    public static final NativeFunctionDefinition TDS_FILTER__TDS_1__FUNCTION_1 = signature("native function meta::pure::tds::filter(tds:meta::pure::tds::TabularDataSet[1], f:meta::pure::metamodel::function::Function<{meta::pure::tds::TDSRow[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):meta::pure::tds::TabularDataSet[1];");
    public static final NativeFunctionDefinition FILTER__T_MANY__FUNCTION_1 = signature("native function meta::pure::functions::collection::filter<T>(value:T[*], func:meta::pure::metamodel::function::Function<{T[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):T[*];");
    public static final NativeFunctionDefinition FIND__T_MANY__FUNCTION_1 = signature("native function meta::pure::functions::collection::find<T>(value:T[*], func:meta::pure::metamodel::function::Function<{T[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):T[0..1];");
    public static final NativeFunctionDefinition FIRST_DAY_OF_MONTH__DATE_1 = signature("native function meta::pure::functions::date::firstDayOfMonth(date:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Date[1];");
    public static final NativeFunctionDefinition FIRST_DAY_OF_QUARTER__DATE_1 = signature("native function meta::pure::functions::date::firstDayOfQuarter(date:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::StrictDate[1];");
    public static final NativeFunctionDefinition FIRST_DAY_OF_YEAR__DATE_1 = signature("native function meta::pure::functions::date::firstDayOfYear(date:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Date[1];");
    /** Pure-code composition in real pure (dateExtension.pure:482 — today()->firstDayOfYear()); platform-native here, composed BY EMISSION. */
    /** Real pure platform/pure/grammar/functions/lang/enum/extractEnumValue.pure:25; the TYPER constant-folds literal calls to the enum value (special form). */
    public static final NativeFunctionDefinition EXTRACT_ENUM_VALUE = signature("native function meta::pure::functions::lang::extractEnumValue<T>(enum:meta::pure::metamodel::type::Enumeration<T>[1], value:meta::pure::metamodel::type::String[1]):T[1];");
    // Real legend-pure platform/pure/essential/meta/type/enum/
    // enumValues.pure:18 (PCT.platformOnly).
    public static final NativeFunctionDefinition ENUM_VALUES = signature("native function meta::pure::functions::meta::enumValues<T>(enum:meta::pure::metamodel::type::Enumeration<T>[1]):T[*];");
    public static final NativeFunctionDefinition FIRST_DAY_OF_THIS_YEAR = signature("native function meta::pure::functions::date::firstDayOfThisYear():meta::pure::metamodel::type::Date[1];");
    /** Real pure dateExtension.pure:472. */
    public static final NativeFunctionDefinition FIRST_DAY_OF_THIS_MONTH = signature("native function meta::pure::functions::date::firstDayOfThisMonth():meta::pure::metamodel::type::Date[1];");
    /** Real pure dateExtension.pure:187 — StrictDate[1]. */
    public static final NativeFunctionDefinition FIRST_DAY_OF_THIS_QUARTER = signature("native function meta::pure::functions::date::firstDayOfThisQuarter():meta::pure::metamodel::type::StrictDate[1];");
    public static final NativeFunctionDefinition FIRST_HOUR_OF_DAY__DATE_1 = signature("native function meta::pure::functions::date::firstHourOfDay(date:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::DateTime[1];");
    public static final NativeFunctionDefinition FIRST_MILLISECOND_OF_SECOND__DATE_1 = signature("native function meta::pure::functions::date::firstMillisecondOfSecond(date:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::DateTime[1];");
    public static final NativeFunctionDefinition FIRST_MINUTE_OF_HOUR__DATE_1 = signature("native function meta::pure::functions::date::firstMinuteOfHour(date:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::DateTime[1];");
    public static final NativeFunctionDefinition FIRST_SECOND_OF_MINUTE__DATE_1 = signature("native function meta::pure::functions::date::firstSecondOfMinute(date:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::DateTime[1];");
    // Param names w:Relation, f:_Window are VERBATIM real pure
    // (core_functions_relation/relation/functions/slice/first.pure) — kept
    // faithful even though they read swapped.
    public static final NativeFunctionDefinition FIRST__RELATION_1__WINDOW_1__T_1 = signature("native function meta::pure::functions::relation::first<T>(w:meta::pure::metamodel::relation::Relation<T>[1], f:meta::pure::functions::relation::_Window<T>[1], r:T[1]):T[0..1];");
    /** tds::extensions::firstNotNull — pureToSQLQuery.pure: {@code $set->filter(v | $v != TDSNull)->first()}.
     *  A kind-1 native: list-filter-not-null then first (Scalars). */
    public static final NativeFunctionDefinition FIRST_NOT_NULL__T_MANY = signature("native function meta::pure::tds::extensions::firstNotNull<T>(set:T[*]):T[0..1];");
    public static final NativeFunctionDefinition FIRST__T_MANY = signature("native function meta::pure::functions::collection::first<T>(set:T[*]):T[0..1];");
    public static final NativeFunctionDefinition FLATTEN__T_MANY__COL_SPEC_1 = signature("native function meta::pure::functions::relation::variant::flatten<T,Z>(valueToFlatten:T[*], columnWithFlattenedValue:meta::pure::metamodel::relation::ColSpec<Z=(?:T)>[1]):meta::pure::metamodel::relation::Relation<Z>[1];");
    public static final NativeFunctionDefinition FLOOR__NUMBER_1 = signature("native function meta::pure::functions::math::floor(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition FOLD__T_MANY__FUNCTION_1__V_m = signature("native function meta::pure::functions::collection::fold<T,V|m>(value:T[*], func:meta::pure::metamodel::function::Function<{T[1],V[m]->V[m]}>[1], accumulator:V[m]):V[m];");
    public static final NativeFunctionDefinition FORMAT__STRING_1__ANY_MANY = signature("native function meta::pure::functions::string::format(format:meta::pure::metamodel::type::String[1], args:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition FOR_ALL__T_MANY__FUNCTION_1 = signature("native function meta::pure::functions::collection::forAll<T>(value:T[*], func:meta::pure::metamodel::function::Function<{T[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition FROM_EPOCH_VALUE__INTEGER_1 = signature("native function meta::pure::functions::date::fromEpochValue(secondsSinceEpoch:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::DateTime[1];");
    public static final NativeFunctionDefinition FROM_EPOCH_VALUE__INTEGER_1__DURATION_UNIT_1 = signature("native function meta::pure::functions::date::fromEpochValue(value:meta::pure::metamodel::type::Integer[1], unit:meta::pure::functions::date::DurationUnit[1]):meta::pure::metamodel::type::DateTime[1];");
    public static final NativeFunctionDefinition FROM__T_m__PACKAGEABLE_RUNTIME_1 = signature("native function meta::pure::mapping::from<T|m>(t:T[m], packageableRuntime:meta::pure::runtime::PackageableRuntime[1]):T[m];");
    // REAL pure is multiplicity-preserving (mappingExtension.pure:297
    // from<T|m>(t:T[m], m:Mapping[1], r:PackageableRuntime[1]):T[m]) —
    // the erased T[*] form broke toString(serialize(...)->from(...))
    public static final NativeFunctionDefinition FROM__T_m__MAPPING_1__PACKAGEABLE_RUNTIME_1 = signature("native function meta::pure::mapping::from<T|m>(t:T[m], m:meta::pure::mapping::Mapping[1], packageableRuntime:meta::pure::runtime::PackageableRuntime[1]):T[m];");
    // engine Handlers.java:2223 withChainedMappings_T_m__Mapping_MANY__T_m_
    // — identity on the stream, tagging CHAINED mappings (the M2M2R
    // query-side chain channel; FromChecker absorbs it into
    // TypedFrom.chainMappings)
    public static final NativeFunctionDefinition WITH_CHAINED_MAPPINGS = signature("native function meta::pure::mapping::withChainedMappings<T|m>(t:T[m], m:meta::pure::mapping::Mapping[*]):T[m];");
    // Real core/pure/mapping/mappingExtension.pure:386 (a
    // functionType.NotImplementedFunction routing marker, the from()
    // sibling — testFrom's withMapping spelling).
    public static final NativeFunctionDefinition WITH_MAPPING = signature("native function meta::pure::mapping::withMapping<T|m>(t:T[m], m:meta::pure::mapping::Mapping[1]):T[m];");
    public static final NativeFunctionDefinition GENERATE_GUID = signature("native function meta::pure::functions::string::generation::generateGuid():meta::pure::metamodel::type::String[1];");
    // real legend-pure platform/pure/essential/meta/type/genericType.pure
    public static final NativeFunctionDefinition GENERIC_TYPE__ANY_MANY = signature("native function meta::pure::functions::meta::genericType(any:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::generics::GenericType[1];");
    // deactivate.pure:19 verbatim (leg 3b): the CoreFn.DEACTIVATE
    // checker folds it at TYPE time — never lowered
    public static final NativeFunctionDefinition DEACTIVATE__ANY_MANY = signature("native function meta::pure::functions::meta::deactivate(var:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::valuespecification::ValueSpecification[1];");
    // real legend-pure platform/pure/essential/meta/instance/getHiddenPayload.pure
    // (compile surface only — reachable solely behind the elementOverride
    // guard, which our execution answers empty)
    public static final NativeFunctionDefinition GET_ALL__CLASS_1 = signature("native function meta::pure::functions::collection::getAll<T>(type:meta::pure::metamodel::type::Class<T>[1]):T[*];");
    public static final NativeFunctionDefinition GET_ALL__CLASS_1__DATE_1 = signature("native function meta::pure::functions::collection::getAll<T>(type:meta::pure::metamodel::type::Class<T>[1], milestoningDate:meta::pure::metamodel::type::Date[1]):T[*];");
    public static final NativeFunctionDefinition GET_ALL__CLASS_1__DATE_1__DATE_1 = signature("native function meta::pure::functions::collection::getAll<T>(type:meta::pure::metamodel::type::Class<T>[1], processingDate:meta::pure::metamodel::type::Date[1], businessDate:meta::pure::metamodel::type::Date[1]):T[*];");
    // engine collectionExtension.pure:230 (fail-stub upstream; the
    // relational router lowers it — the per-date extent form)
    public static final NativeFunctionDefinition GET_ALL_FOR_EACH_DATE__CLASS_1__DATE_MANY = signature("native function meta::pure::functions::collection::getAllForEachDate<T>(type:meta::pure::metamodel::type::Class<T>[1], dates:meta::pure::metamodel::type::Date[*]):T[*];");
    public static final NativeFunctionDefinition GET_ALL_VERSIONS__CLASS_1 = signature("native function meta::pure::functions::collection::getAllVersions<T>(type:meta::pure::metamodel::type::Class<T>[1]):T[*];");
    public static final NativeFunctionDefinition GET_ALL_VERSIONS_IN_RANGE__CLASS_1__DATE_1__DATE_1 = signature("native function meta::pure::functions::collection::getAllVersionsInRange<T>(type:meta::pure::metamodel::type::Class<T>[1], start:meta::pure::metamodel::type::Date[1], end:meta::pure::metamodel::type::Date[1]):T[*];");
    /** REAL engine spelling (core_functions_variant navigation/get.pure:
     * 26/36, verified against the checkout): the SOURCE is [0..1] BY
     * DESIGN — that is how nested get chains compose ([0..1] out feeds
     * [0..1] in) — and the key is String OR Integer, two overloads. The
     * old (Variant[1], Any[1]) registration was a lie the lenient
     * unifyMult masked; the strict lower-bound flip exposed it
     * (multiplicity audit slice 2). */
    public static final NativeFunctionDefinition GET__VARIANT_0_1__STRING_1 = signature("native function meta::pure::functions::variant::navigation::get(variant:meta::pure::metamodel::variant::Variant[0..1], key:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::variant::Variant[0..1];");
    public static final NativeFunctionDefinition GET__VARIANT_0_1__INTEGER_1 = signature("native function meta::pure::functions::variant::navigation::get(variant:meta::pure::metamodel::variant::Variant[0..1], index:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::variant::Variant[0..1];");
    public static final NativeFunctionDefinition GRAPH_FETCH__T_MANY__ROOT_GRAPH_FETCH_TREE_1 = signature("native function meta::pure::graphFetch::execution::graphFetch<T>(collection:T[*], graphFetchTree:meta::pure::graphFetch::RootGraphFetchTree<T>[1]):T[*];");
    public static final NativeFunctionDefinition GRAPH_FETCH__T_MANY__ROOT_GRAPH_FETCH_TREE_1__INTEGER_1 = signature("native function meta::pure::graphFetch::execution::graphFetch<T>(collection:T[*], graphFetchTree:meta::pure::graphFetch::RootGraphFetchTree<T>[1], batchSize:meta::pure::metamodel::type::Integer[1]):T[*];");
    // real graphFetch.pure:32/:38 — the CHECKED projection (per-object
    // constraint defects ride the envelope)
    public static final NativeFunctionDefinition GRAPH_FETCH_CHECKED__T_MANY__ROOT_GRAPH_FETCH_TREE_1 = signature("native function meta::pure::graphFetch::execution::graphFetchChecked<T>(collection:T[*], graphFetchTree:meta::pure::graphFetch::RootGraphFetchTree<T>[1]):meta::pure::dataQuality::Checked<T>[*];");
    public static final NativeFunctionDefinition GRAPH_FETCH_CHECKED__T_MANY__ROOT_GRAPH_FETCH_TREE_1__INTEGER_1 = signature("native function meta::pure::graphFetch::execution::graphFetchChecked<T>(collection:T[*], graphFetchTree:meta::pure::graphFetch::RootGraphFetchTree<T>[1], batchSize:meta::pure::metamodel::type::Integer[1]):meta::pure::dataQuality::Checked<T>[*];");
    public static final NativeFunctionDefinition GREATER_THAN_EQUAL__DATE_0_1__DATE_0_1 = signature("native function meta::pure::functions::boolean::greaterThanEqual(left:meta::pure::metamodel::type::Date[0..1], right:meta::pure::metamodel::type::Date[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN_EQUAL__DATE_0_1__DATE_1 = signature("native function meta::pure::functions::boolean::greaterThanEqual(left:meta::pure::metamodel::type::Date[0..1], right:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN_EQUAL__DATE_1__DATE_0_1 = signature("native function meta::pure::functions::boolean::greaterThanEqual(left:meta::pure::metamodel::type::Date[1], right:meta::pure::metamodel::type::Date[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN_EQUAL__DATE_1__DATE_1 = signature("native function meta::pure::functions::boolean::greaterThanEqual(left:meta::pure::metamodel::type::Date[1], right:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN_EQUAL__NUMBER_0_1__NUMBER_0_1 = signature("native function meta::pure::functions::boolean::greaterThanEqual(left:meta::pure::metamodel::type::Number[0..1], right:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN_EQUAL__NUMBER_0_1__NUMBER_1 = signature("native function meta::pure::functions::boolean::greaterThanEqual(left:meta::pure::metamodel::type::Number[0..1], right:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN_EQUAL__NUMBER_1__NUMBER_0_1 = signature("native function meta::pure::functions::boolean::greaterThanEqual(left:meta::pure::metamodel::type::Number[1], right:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN_EQUAL__NUMBER_1__NUMBER_1 = signature("native function meta::pure::functions::boolean::greaterThanEqual(left:meta::pure::metamodel::type::Number[1], right:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN_EQUAL__STRING_0_1__STRING_0_1 = signature("native function meta::pure::functions::boolean::greaterThanEqual(left:meta::pure::metamodel::type::String[0..1], right:meta::pure::metamodel::type::String[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN_EQUAL__STRING_0_1__STRING_1 = signature("native function meta::pure::functions::boolean::greaterThanEqual(left:meta::pure::metamodel::type::String[0..1], right:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN_EQUAL__STRING_1__STRING_0_1 = signature("native function meta::pure::functions::boolean::greaterThanEqual(left:meta::pure::metamodel::type::String[1], right:meta::pure::metamodel::type::String[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN_EQUAL__STRING_1__STRING_1 = signature("native function meta::pure::functions::boolean::greaterThanEqual(left:meta::pure::metamodel::type::String[1], right:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN__DATE_0_1__DATE_0_1 = signature("native function meta::pure::functions::boolean::greaterThan(left:meta::pure::metamodel::type::Date[0..1], right:meta::pure::metamodel::type::Date[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN__DATE_0_1__DATE_1 = signature("native function meta::pure::functions::boolean::greaterThan(left:meta::pure::metamodel::type::Date[0..1], right:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN__DATE_1__DATE_0_1 = signature("native function meta::pure::functions::boolean::greaterThan(left:meta::pure::metamodel::type::Date[1], right:meta::pure::metamodel::type::Date[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN__DATE_1__DATE_1 = signature("native function meta::pure::functions::boolean::greaterThan(left:meta::pure::metamodel::type::Date[1], right:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN__NUMBER_0_1__NUMBER_0_1 = signature("native function meta::pure::functions::boolean::greaterThan(left:meta::pure::metamodel::type::Number[0..1], right:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN__NUMBER_0_1__NUMBER_1 = signature("native function meta::pure::functions::boolean::greaterThan(left:meta::pure::metamodel::type::Number[0..1], right:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN__NUMBER_1__NUMBER_0_1 = signature("native function meta::pure::functions::boolean::greaterThan(left:meta::pure::metamodel::type::Number[1], right:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN__NUMBER_1__NUMBER_1 = signature("native function meta::pure::functions::boolean::greaterThan(left:meta::pure::metamodel::type::Number[1], right:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN__STRING_0_1__STRING_0_1 = signature("native function meta::pure::functions::boolean::greaterThan(left:meta::pure::metamodel::type::String[0..1], right:meta::pure::metamodel::type::String[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN__STRING_0_1__STRING_1 = signature("native function meta::pure::functions::boolean::greaterThan(left:meta::pure::metamodel::type::String[0..1], right:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN__STRING_1__STRING_0_1 = signature("native function meta::pure::functions::boolean::greaterThan(left:meta::pure::metamodel::type::String[1], right:meta::pure::metamodel::type::String[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN__STRING_1__STRING_1 = signature("native function meta::pure::functions::boolean::greaterThan(left:meta::pure::metamodel::type::String[1], right:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    // greatest/least: REAL pure is GENERIC (legend-engine core_functions_standard/collection/{greatest,least}.pure).
    public static final NativeFunctionDefinition GREATEST__X_MANY = signature("native function meta::pure::functions::collection::greatest<X>(values:X[*]):X[0..1];");
    public static final NativeFunctionDefinition GREATEST__X_1_MANY = signature("native function meta::pure::functions::collection::greatest<X>(values:X[1..*]):X[1];");
    // CLASS-space groupBy bridge: the agg MAP is {C[1]->K[*]} — real pure's
    // collection::agg (collectionExtension.pure:21) declares mapFn
    // {T[1]->V[*]} (to-many paths like $f.employees.age aggregate via the
    // per-PK sub-aggregation route). The RELATION-space AggColSpec below
    // stays {T[1]->K[0..1]} (real relation signature).
    // REAL tds.pure:867 — the legacy window-subset groupBy; a store-handled function (pureToSQLQuery processObjectGroupByWithWindowSubSet), desugared by GroupByChecker.checkWindowSubset
    public static final NativeFunctionDefinition GROUP_BY_WITH_WINDOW_SUBSET__K_MANY__FUNCTION_MANY__AGGREGATE_VALUE_MANY__STRING_MANY__STRING_MANY__STRING_MANY = signature("native function meta::pure::tds::groupByWithWindowSubset<K,V,U>(set:K[*], functions:meta::pure::metamodel::function::Function<{K[1]->meta::pure::metamodel::type::Any[*]}>[*], aggValues:meta::pure::functions::collection::AggregateValue<K, V, U>[*], ids:meta::pure::metamodel::type::String[*], subSelectIds:meta::pure::metamodel::type::String[*], subAggIds:meta::pure::metamodel::type::String[*]):meta::pure::tds::TabularDataSet[1];");
    // legend-pure collection/map/groupBy.pure:18 verbatim (batch 54:
    // toPostgresModel's converter registry groups its spelled pairs)
    public static final NativeFunctionDefinition GROUP_BY_OVER_INSTANCES__C_MANY__FUNC_COL_SPEC_ARRAY_1__AGG_COL_SPEC_1 = signature("native function meta::legend::lite::groupByOverInstances<C,Z,K,V,R>(cl:C[*], keys:meta::pure::metamodel::relation::FuncColSpecArray<{C[1]->meta::pure::metamodel::type::Any[*]},Z>[1], aggs:meta::pure::metamodel::relation::AggColSpec<{C[1]->K[*]},{K[*]->V[0..1]},R>[1]):meta::pure::metamodel::relation::Relation<Z+R>[1];");
    public static final NativeFunctionDefinition GROUP_BY_OVER_INSTANCES__C_MANY__FUNC_COL_SPEC_ARRAY_1__AGG_COL_SPEC_ARRAY_1 = signature("native function meta::legend::lite::groupByOverInstances<C,Z,K,V,R>(cl:C[*], keys:meta::pure::metamodel::relation::FuncColSpecArray<{C[1]->meta::pure::metamodel::type::Any[*]},Z>[1], aggs:meta::pure::metamodel::relation::AggColSpecArray<{C[1]->K[*]},{K[*]->V[0..1]},R>[1]):meta::pure::metamodel::relation::Relation<Z+R>[1];");
    public static final NativeFunctionDefinition GROUP_BY_COMPUTED_KEYS__RELATION_1__FUNC_COL_SPEC_ARRAY_1__AGG_COL_SPEC_1 = signature("native function meta::legend::lite::groupByComputedKeys<T,Z,K,V,R>(rel:meta::pure::metamodel::relation::Relation<T>[1], keys:meta::pure::metamodel::relation::FuncColSpecArray<{T[1]->meta::pure::metamodel::type::Any[*]},Z>[1], aggs:meta::pure::metamodel::relation::AggColSpec<{T[1]->K[*]},{K[*]->V[0..1]},R>[1]):meta::pure::metamodel::relation::Relation<Z+R>[1];");
    public static final NativeFunctionDefinition GROUP_BY_COMPUTED_KEYS__RELATION_1__FUNC_COL_SPEC_ARRAY_1__AGG_COL_SPEC_ARRAY_1 = signature("native function meta::legend::lite::groupByComputedKeys<T,Z,K,V,R>(rel:meta::pure::metamodel::relation::Relation<T>[1], keys:meta::pure::metamodel::relation::FuncColSpecArray<{T[1]->meta::pure::metamodel::type::Any[*]},Z>[1], aggs:meta::pure::metamodel::relation::AggColSpecArray<{T[1]->K[*]},{K[*]->V[0..1]},R>[1]):meta::pure::metamodel::relation::Relation<Z+R>[1];");
    public static final NativeFunctionDefinition GROUP_BY__X_MANY__FUNCTION_1 = signature("native function meta::pure::functions::collection::groupBy<X,K>(set:X[*], f:meta::pure::metamodel::function::Function<{X[1]->K[1]}>[1]):meta::pure::functions::collection::Map<K, meta::pure::functions::collection::List<X>>[1];");
    public static final NativeFunctionDefinition GROUP_BY__K_MANY__FUNCTION_MANY__AGGREGATE_VALUE_MANY__STRING_MANY = signature("native function meta::pure::tds::groupBy<K,V,U>(set:K[*], functions:meta::pure::metamodel::function::Function<{K[1]->meta::pure::metamodel::type::Any[*]}>[*], aggValues:meta::pure::functions::collection::AggregateValue<K, V, U>[*], ids:meta::pure::metamodel::type::String[*]):meta::pure::tds::TabularDataSet[1];");
    public static final NativeFunctionDefinition GROUP_BY__RELATION_1__COL_SPEC_1__AGG_COL_SPEC_1 = signature("native function meta::pure::functions::relation::groupBy<T,Z,K,V,R>(r:meta::pure::metamodel::relation::Relation<T>[1], cols:meta::pure::metamodel::relation::ColSpec<Z⊆T>[1], agg:meta::pure::metamodel::relation::AggColSpec<{T[1]->K[0..1]}, {K[*]->V[0..1]}, R>[1]):meta::pure::metamodel::relation::Relation<Z+R>[1];");
    public static final NativeFunctionDefinition GROUP_BY__RELATION_1__COL_SPEC_1__AGG_COL_SPEC_ARRAY_1 = signature("native function meta::pure::functions::relation::groupBy<T,Z,K,V,R>(r:meta::pure::metamodel::relation::Relation<T>[1], cols:meta::pure::metamodel::relation::ColSpec<Z⊆T>[1], agg:meta::pure::metamodel::relation::AggColSpecArray<{T[1]->K[0..1]}, {K[*]->V[0..1]}, R>[1]):meta::pure::metamodel::relation::Relation<Z+R>[1];");
    public static final NativeFunctionDefinition GROUP_BY__RELATION_1__COL_SPEC_ARRAY_1__AGG_COL_SPEC_1 = signature("native function meta::pure::functions::relation::groupBy<T,Z,K,V,R>(r:meta::pure::metamodel::relation::Relation<T>[1], cols:meta::pure::metamodel::relation::ColSpecArray<Z⊆T>[1], agg:meta::pure::metamodel::relation::AggColSpec<{T[1]->K[0..1]}, {K[*]->V[0..1]}, R>[1]):meta::pure::metamodel::relation::Relation<Z+R>[1];");
    public static final NativeFunctionDefinition GROUP_BY__RELATION_1__COL_SPEC_ARRAY_1__AGG_COL_SPEC_ARRAY_1 = signature("native function meta::pure::functions::relation::groupBy<T,Z,K,V,R>(r:meta::pure::metamodel::relation::Relation<T>[1], cols:meta::pure::metamodel::relation::ColSpecArray<Z⊆T>[1], agg:meta::pure::metamodel::relation::AggColSpecArray<{T[1]->K[0..1]}, {K[*]->V[0..1]}, R>[1]):meta::pure::metamodel::relation::Relation<Z+R>[1];");
    public static final NativeFunctionDefinition HASH_CODE__ANY_MANY = signature("native function meta::pure::functions::hash::hashCode(vals:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Integer[1];");
    // lite convenience; REAL pure hashing is hash(text, HashType) below.
    public static final NativeFunctionDefinition HASH__STRING_1__HASH_TYPE_1 = signature("native function meta::pure::functions::hash::hash(text:meta::pure::metamodel::type::String[1], hashType:meta::pure::functions::hash::HashType[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition HAS_DAY__DATE_1 = signature("native function meta::pure::functions::date::hasDay(d:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition HAS_HOUR__DATE_1 = signature("native function meta::pure::functions::date::hasHour(d:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition HAS_MINUTE__DATE_1 = signature("native function meta::pure::functions::date::hasMinute(d:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition HAS_MONTH__DATE_1 = signature("native function meta::pure::functions::date::hasMonth(d:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition HAS_SECOND__DATE_1 = signature("native function meta::pure::functions::date::hasSecond(d:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition HAS_SUBSECOND_WITH_AT_LEAST_PRECISION__DATE_1__INTEGER_1 = signature("native function meta::pure::functions::date::hasSubsecondWithAtLeastPrecision(d:meta::pure::metamodel::type::Date[1], minPrecision:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition HAS_SUBSECOND__DATE_1 = signature("native function meta::pure::functions::date::hasSubsecond(d:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition HEAD__T_MANY = signature("native function meta::pure::functions::collection::head<T>(set:T[*]):T[0..1];");
    public static final NativeFunctionDefinition HOUR__DATE_1 = signature("native function meta::pure::functions::date::hour(d:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Integer[1];");
    // Real legend-pure (essential/lang/flow/if.pure): if<T|m>(Boolean[1], {->T[m]}, {->T[m]}):T[m].
    // The multiplicity VARIABLE m is shared by both branches and the result, so the result multiplicity
    // is the branches' (engine-lite dropped m and returned [*]/forced [1] — the bug flagged in §4.2).
    public static final NativeFunctionDefinition IF__BOOLEAN_1__FUNCTION_1__FUNCTION_1 = signature("native function meta::pure::functions::lang::if<T|m>(test:meta::pure::metamodel::type::Boolean[1], valid:meta::pure::metamodel::function::Function<{->T[m]}>[1], invalid:meta::pure::metamodel::function::Function<{->T[m]}>[1]):T[m];");
    public static final NativeFunctionDefinition IF__PAIR_MANY__FUNCTION_1 = signature("native function meta::pure::functions::lang::if<T|m>(condList:meta::pure::functions::collection::Pair<meta::pure::metamodel::function::Function<{->meta::pure::metamodel::type::Boolean[1]}>, meta::pure::metamodel::function::Function<{->T[m]}>>[*], last:meta::pure::metamodel::function::Function<{->T[m]}>[1]):T[m];");
    public static final NativeFunctionDefinition INDEX_OF__STRING_1__STRING_1 = signature("native function meta::pure::functions::string::indexOf(str:meta::pure::metamodel::type::String[1], toFind:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition INDEX_OF__STRING_1__STRING_1__INTEGER_1 = signature("native function meta::pure::functions::string::indexOf(str:meta::pure::metamodel::type::String[1], toFind:meta::pure::metamodel::type::String[1], fromIndex:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition INDEX_OF__T_MANY__T_1 = signature("native function meta::pure::functions::collection::indexOf<T>(set:T[*], value:T[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition INIT__T_MANY = signature("native function meta::pure::functions::collection::init<T>(set:T[*]):T[*];");
    public static final NativeFunctionDefinition INSTANCE_OF__ANY_1__TYPE_1 = signature("native function meta::pure::functions::meta::instanceOf(instance:meta::pure::metamodel::type::Any[1], type:meta::pure::metamodel::type::Type[1]):meta::pure::metamodel::type::Boolean[1];");
    // Real essential/meta/graph/elementToPath.pure:44 — a plain function
    // there (wrapping the 3-arg native); the platform carries the 1-arg
    // element-identity form as a native: over an element REFERENCE it is
    // the path literal, over a metamodel ROW it is the row's key (D2).
    // ---- spec natives registered from the census (batch 149): reflection over the
    // live graph, evaluation, effects — no SQL meaning; each walls at the lowering ----
    // the anonymous-map natives (m3 essential/collection/anonymous/map/*.pure) — reached by mapping.pure's association bodies
    // units (m3 essential/lang/unit): a unit VALUE is a number stamped with its Unit — no SQL carrier yet, walls at the lowering
    // the PCT harness natives (m3 test/pct, test/surveyor) — the spec's test runner; typed, never run here
    // <<PCT.function>> spellings the by-name suppression rule drops (FunctionCompiler.addModelOverloads):
    // PCT marks a PLATFORM function — the platform declares it (pathToElement.pure, elementToPath.pure, extractEnumValue.pure)
    public static final NativeFunctionDefinition ELEMENT_TO_PATH__FUNCTION_1 = signature("native function meta::pure::functions::meta::elementToPath(element:meta::pure::metamodel::function::Function<meta::pure::metamodel::type::Any>[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition EXTRACT_ENUM_VALUE__OPTIONAL = signature("native function meta::pure::functions::lang::extractEnumValue<T>(enum:meta::pure::metamodel::type::Enumeration<T>[1], value:meta::pure::metamodel::type::String[0..1]):T[0..1];");
    public static final NativeFunctionDefinition ELEMENT_TO_PATH__3 = signature("native function meta::pure::functions::meta::elementToPath(element:meta::pure::metamodel::PackageableElement[1], separator:meta::pure::metamodel::type::String[1], includeRoot:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition DYNAMIC_NEW__CLASS_5 = signature("native function meta::pure::functions::lang::dynamicNew(class:meta::pure::metamodel::type::Class<meta::pure::metamodel::type::Any>[1], keyExpressions:meta::pure::functions::lang::KeyValue[*], getterOverrideToOne:meta::pure::metamodel::function::Function<{meta::pure::metamodel::type::Any[1],meta::pure::metamodel::function::property::Property<meta::pure::metamodel::type::Nil, meta::pure::metamodel::type::Any|0..1>[1]->meta::pure::metamodel::type::Any[0..1]}>[0..1], getterOverrideToMany:meta::pure::metamodel::function::Function<{meta::pure::metamodel::type::Any[1],meta::pure::metamodel::function::property::Property<meta::pure::metamodel::type::Nil, meta::pure::metamodel::type::Any|*>[1]->meta::pure::metamodel::type::Any[*]}>[0..1], hiddenPayload:meta::pure::metamodel::type::Any[0..1]):meta::pure::metamodel::type::Any[1];");
    public static final NativeFunctionDefinition DYNAMIC_NEW__CLASS_6 = signature("native function meta::pure::functions::lang::dynamicNew(class:meta::pure::metamodel::type::Class<meta::pure::metamodel::type::Any>[1], keyExpressions:meta::pure::functions::lang::KeyValue[*], getterOverrideToOne:meta::pure::metamodel::function::Function<{meta::pure::metamodel::type::Any[1],meta::pure::metamodel::function::property::Property<meta::pure::metamodel::type::Nil, meta::pure::metamodel::type::Any|0..1>[1]->meta::pure::metamodel::type::Any[0..1]}>[0..1], getterOverrideToMany:meta::pure::metamodel::function::Function<{meta::pure::metamodel::type::Any[1],meta::pure::metamodel::function::property::Property<meta::pure::metamodel::type::Nil, meta::pure::metamodel::type::Any|*>[1]->meta::pure::metamodel::type::Any[*]}>[0..1], hiddenPayload:meta::pure::metamodel::type::Any[0..1], constraintsManager:meta::pure::metamodel::function::Function<{meta::pure::metamodel::type::Any[1]->meta::pure::metamodel::type::Any[1]}>[0..1]):meta::pure::metamodel::type::Any[1];");
    public static final NativeFunctionDefinition DYNAMIC_NEW__GENERIC_5 = signature("native function meta::pure::functions::lang::dynamicNew(genericType:meta::pure::metamodel::type::generics::GenericType[1], keyExpressions:meta::pure::functions::lang::KeyValue[*], getterOverrideToOne:meta::pure::metamodel::function::Function<{meta::pure::metamodel::type::Any[1],meta::pure::metamodel::function::property::Property<meta::pure::metamodel::type::Nil, meta::pure::metamodel::type::Any|0..1>[1]->meta::pure::metamodel::type::Any[0..1]}>[0..1], getterOverrideToMany:meta::pure::metamodel::function::Function<{meta::pure::metamodel::type::Any[1],meta::pure::metamodel::function::property::Property<meta::pure::metamodel::type::Nil, meta::pure::metamodel::type::Any|*>[1]->meta::pure::metamodel::type::Any[*]}>[0..1], hiddenPayload:meta::pure::metamodel::type::Any[0..1]):meta::pure::metamodel::type::Any[1];");
    public static final NativeFunctionDefinition DYNAMIC_NEW__GENERIC_6 = signature("native function meta::pure::functions::lang::dynamicNew(genericType:meta::pure::metamodel::type::generics::GenericType[1], keyExpressions:meta::pure::functions::lang::KeyValue[*], getterOverrideToOne:meta::pure::metamodel::function::Function<{meta::pure::metamodel::type::Any[1],meta::pure::metamodel::function::property::Property<meta::pure::metamodel::type::Nil, meta::pure::metamodel::type::Any|0..1>[1]->meta::pure::metamodel::type::Any[0..1]}>[0..1], getterOverrideToMany:meta::pure::metamodel::function::Function<{meta::pure::metamodel::type::Any[1],meta::pure::metamodel::function::property::Property<meta::pure::metamodel::type::Nil, meta::pure::metamodel::type::Any|*>[1]->meta::pure::metamodel::type::Any[*]}>[0..1], hiddenPayload:meta::pure::metamodel::type::Any[0..1], constraintsManager:meta::pure::metamodel::function::Function<{meta::pure::metamodel::type::Any[1]->meta::pure::metamodel::type::Any[1]}>[0..1]):meta::pure::metamodel::type::Any[1];");
    public static final NativeFunctionDefinition ASSERT_ERROR__MATCHER = signature("native function meta::pure::functions::asserts::assertError(f:meta::pure::metamodel::function::Function<{->meta::pure::metamodel::type::Any[*]}>[1], errorMessageMatcher:meta::pure::metamodel::function::Function<{meta::pure::metamodel::type::String[1],meta::pure::functions::meta::SourceInformation[0..1]->meta::pure::metamodel::type::Any[*]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    // collection arithmetic as the spec declares it (m3 math/operation/{plus,minus,times}.pure):
    // Decimal/Float/Number overloads; the Integer overload is the runtime's
    // (its engine id minus_Integer_MANY__Integer_1_ is referenced by the spec's own tests)
    public static final NativeFunctionDefinition PLUS__DECIMAL_MANY = signature("native function meta::pure::functions::math::plus(decimal:meta::pure::metamodel::type::Decimal[*]):meta::pure::metamodel::type::Decimal[1];");
    public static final NativeFunctionDefinition PLUS__FLOAT_MANY = signature("native function meta::pure::functions::math::plus(float:meta::pure::metamodel::type::Float[*]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition PLUS__NUMBER_MANY = signature("native function meta::pure::functions::math::plus(numbers:meta::pure::metamodel::type::Number[*]):meta::pure::metamodel::type::Number[1];");
    public static final NativeFunctionDefinition MINUS__INTEGER_MANY = signature("native function meta::pure::functions::math::minus(ints:meta::pure::metamodel::type::Integer[*]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition PLUS__INTEGER_MANY = signature("native function meta::pure::functions::math::plus(ints:meta::pure::metamodel::type::Integer[*]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition TIMES__INTEGER_MANY = signature("native function meta::pure::functions::math::times(ints:meta::pure::metamodel::type::Integer[*]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition MINUS__DECIMAL_MANY = signature("native function meta::pure::functions::math::minus(decimal:meta::pure::metamodel::type::Decimal[*]):meta::pure::metamodel::type::Decimal[1];");
    public static final NativeFunctionDefinition MINUS__FLOAT_MANY = signature("native function meta::pure::functions::math::minus(float:meta::pure::metamodel::type::Float[*]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition MINUS__NUMBER_MANY = signature("native function meta::pure::functions::math::minus(numbers:meta::pure::metamodel::type::Number[*]):meta::pure::metamodel::type::Number[1];");
    public static final NativeFunctionDefinition TIMES__DECIMAL_MANY = signature("native function meta::pure::functions::math::times(decimal:meta::pure::metamodel::type::Decimal[*]):meta::pure::metamodel::type::Decimal[1];");
    public static final NativeFunctionDefinition TIMES__FLOAT_MANY = signature("native function meta::pure::functions::math::times(ints:meta::pure::metamodel::type::Float[*]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition TIMES__NUMBER_MANY = signature("native function meta::pure::functions::math::times(numbers:meta::pure::metamodel::type::Number[*]):meta::pure::metamodel::type::Number[1];");
    public static final NativeFunctionDefinition ELEMENT_TO_PATH__PACKAGEABLEELEMENT_1 = signature("native function meta::pure::functions::meta::elementToPath(element:meta::pure::metamodel::PackageableElement[1]):meta::pure::metamodel::type::String[1];");
    // 5.99.0 (batch 8): the two-argument spellings — separator, includeRoot —
    // bodied overloads upstream; the platform's ONE elementToPath rule
    // (Scalars, every key) folds a reference to its path literal
    public static final NativeFunctionDefinition ELEMENT_TO_PATH__PACKAGEABLEELEMENT_1__BOOLEAN_1 = signature("native function meta::pure::functions::meta::elementToPath(element:meta::pure::metamodel::PackageableElement[1], includeRoot:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition ELEMENT_TO_PATH__PACKAGEABLEELEMENT_1__STRING_1 = signature("native function meta::pure::functions::meta::elementToPath(element:meta::pure::metamodel::PackageableElement[1], separator:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition ELEMENT_TO_PATH__TYPE_1__STRING_1 = signature("native function meta::pure::functions::meta::elementToPath(element:meta::pure::metamodel::type::Type[1], separator:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    // legend-pure meta/elementToPath.pure:29 (a Pure overload there; ONE
    // lowering rule here): pureToSQLQuery's `$a->type()->elementToPath()`
    public static final NativeFunctionDefinition ELEMENT_TO_PATH__TYPE_1 = signature("native function meta::pure::functions::meta::elementToPath(element:meta::pure::metamodel::type::Type[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition IN__ANY_1__ANY_MANY = signature("native function meta::pure::functions::collection::in(value:meta::pure::metamodel::type::Any[1], collection:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition IN__ANY_0_1__ANY_MANY = signature("native function meta::pure::functions::collection::in(value:meta::pure::metamodel::type::Any[0..1], collection:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition IS_AFTER_DAY__DATE_1__DATE_1 = signature("native function meta::pure::functions::date::isAfterDay(d1:meta::pure::metamodel::type::Date[1], d2:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition IS_BEFORE_DAY__DATE_1__DATE_1 = signature("native function meta::pure::functions::date::isBeforeDay(d1:meta::pure::metamodel::type::Date[1], d2:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Boolean[1];");
    // REAL pure (collectionExtension.pure:32): isDistinct<T>(set:T[*]) —
    // relational agg position lowers to COUNT(DISTINCT x) = COUNT(x)
    // (engine testGroupByIsDistinct golden).
    // the unique value of a collection or empty (engine collectionExtension
    // .pure:155-166: distinct size 1 -> max, else the default/[]) — native
    // because the corpus consumes it as an AGGREGATE reducer
    public static final NativeFunctionDefinition UNIQUE_VALUE_ONLY__T_MANY = signature("native function meta::pure::functions::collection::uniqueValueOnly<T>(values:T[*]):T[0..1];");
    public static final NativeFunctionDefinition UNIQUE_VALUE_ONLY__T_MANY__T_01 = signature("native function meta::pure::functions::collection::uniqueValueOnly<T>(values:T[*], defaultValue:T[0..1]):T[0..1];");
    public static final NativeFunctionDefinition IS_DISTINCT__T_MANY = signature("native function meta::pure::functions::collection::isDistinct<T>(set:T[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition IS_DISTINCT_FROM__ANY_1__ANY_1 = signature("native function meta::legend::lite::isDistinctFrom(left:meta::pure::metamodel::type::Any[1], right:meta::pure::metamodel::type::Any[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition TUPLE__ANY_1__ANY_1 = signature("native function meta::legend::lite::tuple(v0:meta::pure::metamodel::type::Any[1], v1:meta::pure::metamodel::type::Any[1]):meta::pure::metamodel::type::Any[1];");
    public static final NativeFunctionDefinition TUPLE__ANY_1__ANY_1__ANY_1 = signature("native function meta::legend::lite::tuple(v0:meta::pure::metamodel::type::Any[1], v1:meta::pure::metamodel::type::Any[1], v2:meta::pure::metamodel::type::Any[1]):meta::pure::metamodel::type::Any[1];");
    public static final NativeFunctionDefinition TUPLE__ANY_1__ANY_1__ANY_1__ANY_1 = signature("native function meta::legend::lite::tuple(v0:meta::pure::metamodel::type::Any[1], v1:meta::pure::metamodel::type::Any[1], v2:meta::pure::metamodel::type::Any[1], v3:meta::pure::metamodel::type::Any[1]):meta::pure::metamodel::type::Any[1];");
    public static final NativeFunctionDefinition TUPLE__ANY_1__ANY_1__ANY_1__ANY_1__ANY_1 = signature("native function meta::legend::lite::tuple(v0:meta::pure::metamodel::type::Any[1], v1:meta::pure::metamodel::type::Any[1], v2:meta::pure::metamodel::type::Any[1], v3:meta::pure::metamodel::type::Any[1], v4:meta::pure::metamodel::type::Any[1]):meta::pure::metamodel::type::Any[1];");
    public static final NativeFunctionDefinition TUPLE__ANY_1__ANY_1__ANY_1__ANY_1__ANY_1__ANY_1 = signature("native function meta::legend::lite::tuple(v0:meta::pure::metamodel::type::Any[1], v1:meta::pure::metamodel::type::Any[1], v2:meta::pure::metamodel::type::Any[1], v3:meta::pure::metamodel::type::Any[1], v4:meta::pure::metamodel::type::Any[1], v5:meta::pure::metamodel::type::Any[1]):meta::pure::metamodel::type::Any[1];");
    public static final NativeFunctionDefinition IS_EMPTY__T_MANY = signature("native function meta::pure::functions::collection::isEmpty(p:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition IS_NOT_EMPTY__ANY_MANY = signature("native function meta::pure::functions::collection::isNotEmpty(p:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition IS_ON_DAY__DATE_1__DATE_1 = signature("native function meta::pure::functions::date::isOnDay(d1:meta::pure::metamodel::type::Date[1], d2:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition IS_ON_OR_AFTER_DAY__DATE_1__DATE_1 = signature("native function meta::pure::functions::date::isOnOrAfterDay(d1:meta::pure::metamodel::type::Date[1], d2:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition IS_ON_OR_BEFORE_DAY__DATE_1__DATE_1 = signature("native function meta::pure::functions::date::isOnOrBeforeDay(d1:meta::pure::metamodel::type::Date[1], d2:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition JARO_WINKLER_SIMILARITY__STRING_1__STRING_1 = signature("native function meta::pure::functions::string::jaroWinklerSimilarity(str1:meta::pure::metamodel::type::String[1], str2:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition MAKE_STRING__ANY_MANY = signature("native function meta::pure::functions::string::makeString(any:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition MAKE_STRING__ANY_MANY__STRING_1 = signature("native function meta::pure::functions::string::makeString(any:meta::pure::metamodel::type::Any[*], separator:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition MAKE_STRING__ANY_MANY__STRING_1__STRING_1__STRING_1 = signature("native function meta::pure::functions::string::makeString(any:meta::pure::metamodel::type::Any[*], prefix:meta::pure::metamodel::type::String[1], separator:meta::pure::metamodel::type::String[1], suffix:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    // 1-arg joinStrings = joinStrings(s, '', '', '') — EMPTY separator
    // (stringExtension.pure:253); the agg lowering adds the explicit ''
    // (DuckDB's bare STRING_AGG defaults to a COMMA — silently wrong).
    public static final NativeFunctionDefinition JOIN_STRINGS__STRING_MANY = signature("native function meta::pure::functions::string::joinStrings(strings:meta::pure::metamodel::type::String[*]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition JOIN_STRINGS__STRING_MANY__STRING_1 = signature("native function meta::pure::functions::string::joinStrings(strings:meta::pure::metamodel::type::String[*], separator:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition JOIN_STRINGS__STRING_MANY__STRING_1__STRING_1__STRING_1 = signature("native function meta::pure::functions::string::joinStrings(strings:meta::pure::metamodel::type::String[*], prefix:meta::pure::metamodel::type::String[1], separator:meta::pure::metamodel::type::String[1], suffix:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition JOIN__RELATION_1__RELATION_1__JOIN_KIND_1__FUNCTION_1 = signature("native function meta::pure::functions::relation::join<T,V>(rel1:meta::pure::metamodel::relation::Relation<T>[1], rel2:meta::pure::metamodel::relation::Relation<V>[1], joinKind:meta::pure::functions::relation::JoinKind[1], f:meta::pure::metamodel::function::Function<{T[1],V[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):meta::pure::metamodel::relation::Relation<T+V>[1];");
    // join (ColSpec form, Relation<S> -> Relation<S+A>): chain-join used by
    // MappingNormalizer's relational synth. The ColSpec binds a sub-row alias
    // (~firm:) to a tableReference in its function1 body; the trailing lambda
    // is the join condition over (source-row, target-row). Defaults to LEFT.
    // This is the relational, same-store widening primitive; cross-class
    // widening uses `associate` on Class[*] above.
    public static final NativeFunctionDefinition JOIN_SLOT__RELATION_1__FUNC_COL_SPEC_1__FUNCTION_1 = signature("native function meta::legend::lite::joinSlot<S,T,Z>(rel:meta::pure::metamodel::relation::Relation<S>[1], slot:meta::pure::metamodel::relation::FuncColSpec<{->meta::pure::metamodel::relation::Relation<T>[1]},Z>[1], cond:meta::pure::metamodel::function::Function<{S[1],T[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):meta::pure::metamodel::relation::Relation<S+Z>[1];");
    public static final NativeFunctionDefinition JOIN_WITH_PREFIX__RELATION_1__RELATION_1__JOIN_KIND_1__FUNCTION_1__STRING_1 = signature("native function meta::legend::lite::joinWithPrefix<T,V>(rel1:meta::pure::metamodel::relation::Relation<T>[1], rel2:meta::pure::metamodel::relation::Relation<V>[1], joinKind:meta::pure::functions::relation::JoinKind[1], f:meta::pure::metamodel::function::Function<{T[1],V[1]->meta::pure::metamodel::type::Boolean[1]}>[1], prefix:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::relation::Relation<T+V>[1];");
    public static final NativeFunctionDefinition LAG__RELATION_1__T_1 = signature("native function meta::pure::functions::relation::lag<T>(w:meta::pure::metamodel::relation::Relation<T>[1], r:T[1]):T[0..1];");
    public static final NativeFunctionDefinition LAG__RELATION_1__T_1__INTEGER_1 = signature("native function meta::pure::functions::relation::lag<T>(w:meta::pure::metamodel::relation::Relation<T>[1], r:T[1], offset:meta::pure::metamodel::type::Integer[1]):T[0..1];");
    public static final NativeFunctionDefinition LAST__RELATION_1__WINDOW_1__T_1 = signature("native function meta::pure::functions::relation::last<T>(w:meta::pure::metamodel::relation::Relation<T>[1], f:meta::pure::functions::relation::_Window<T>[1], row:T[1]):T[0..1];");
    public static final NativeFunctionDefinition LAST__T_MANY = signature("native function meta::pure::functions::collection::last<T>(set:T[*]):T[0..1];");
    public static final NativeFunctionDefinition LEAD__RELATION_1__T_1 = signature("native function meta::pure::functions::relation::lead<T>(w:meta::pure::metamodel::relation::Relation<T>[1], r:T[1]):T[0..1];");
    public static final NativeFunctionDefinition LEAD__RELATION_1__T_1__INTEGER_1 = signature("native function meta::pure::functions::relation::lead<T>(w:meta::pure::metamodel::relation::Relation<T>[1], r:T[1], offset:meta::pure::metamodel::type::Integer[1]):T[0..1];");
    public static final NativeFunctionDefinition LEAST__X_MANY = signature("native function meta::pure::functions::collection::least<X>(values:X[*]):X[0..1];");
    public static final NativeFunctionDefinition LEAST__X_1_MANY = signature("native function meta::pure::functions::collection::least<X>(values:X[1..*]):X[1];");
    public static final NativeFunctionDefinition LEFT__STRING_1__INTEGER_1 = signature("native function meta::pure::functions::string::left(string:meta::pure::metamodel::type::String[1], length:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[1];");
    // legacyNavigate (pipeline step): structurally symmetric to clean-
    // sheet `navigate`. Widens the current row scope by adding a named
    // slot bound to an instance of the target class, materialized
    // through the target's mapping. The lambda takes two ROW references
    // (source-row from the current scope, target-main-table-row of the
    // slot class); using physical-column access in the lambda is what
    // makes the call "legacy" rather than clean. Emitted exclusively by
    // MappingNormalizer for class-typed Join PMs (single-hop final hop,
    // multi-hop final hop, OtherwiseEmbedded fallback). See
    // docs/MAPPING_LEGACY_TO_FUNCTION.md §2.1.
    // navigate — THE clean-sheet graph-traversal primitive (MAPPING_CLEAN_SHEET.md §3):
    // pre-map widens a Relation with a named class-typed sub-row (row-multiplying,
    // like join; the sub-row column itself is [1] per output row, §3.4); post-map
    // fills a DECLARED class property via an instance-space predicate; inline is the
    // constructor-slot form. The target extent rides the colspec as a zero-param thunk.
    public static final NativeFunctionDefinition NAVIGATE__RELATION_1__FUNC_COL_SPEC_1__FUNCTION_1 = signature("native function meta::legend::lite::navigate<S,T,Z>(rel:meta::pure::metamodel::relation::Relation<S>[1], target:meta::pure::metamodel::relation::FuncColSpec<{->T[*]},Z>[1], pred:meta::pure::metamodel::function::Function<{S[1],T[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):meta::pure::metamodel::relation::Relation<S+Z>[1];");
    public static final NativeFunctionDefinition NAVIGATE__C_MANY__FUNC_COL_SPEC_1__FUNCTION_1 = signature("native function meta::legend::lite::navigate<C,T,Z>(cl:C[*], target:meta::pure::metamodel::relation::FuncColSpec<{->T[*]},Z>[1], pred:meta::pure::metamodel::function::Function<{C[1],T[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):C[*];");
    public static final NativeFunctionDefinition NAVIGATE__T_MANY__FUNCTION_1 = signature("native function meta::legend::lite::navigate<T>(target:T[*], pred:meta::pure::metamodel::function::Function<{T[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):T[*];");
    public static final NativeFunctionDefinition LEGACY_NAVIGATE__RELATION_1__FUNC_COL_SPEC_1__RELATION_1__FUNCTION_1 = signature("native function meta::legend::lite::legacyNavigate<S,C,T,Z>(rel:meta::pure::metamodel::relation::Relation<S>[1], target:meta::pure::metamodel::relation::FuncColSpec<{->C[*]},Z>[1], tgtRows:meta::pure::metamodel::relation::Relation<T>[1], cond:meta::pure::metamodel::function::Function<{S[1],T[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):meta::pure::metamodel::relation::Relation<S+Z>[1];");

    // 5-arg overload: the STRICT member-PAIRED variant of a MERGED union
    // navigate condition rides as a fifth lambda (internal plumbing — the
    // engine's relational path merges diagonal union routes while its
    // graph executor pairs strictly; TypedNavigate.pairedPredicate).
    public static final NativeFunctionDefinition LEGACY_NAVIGATE__RELATION_1__FUNC_COL_SPEC_1__RELATION_1__FUNCTION_1__FUNCTION_1 = signature("native function meta::legend::lite::legacyNavigate<S,C,T,Z>(rel:meta::pure::metamodel::relation::Relation<S>[1], target:meta::pure::metamodel::relation::FuncColSpec<{->C[*]},Z>[1], tgtRows:meta::pure::metamodel::relation::Relation<T>[1], cond:meta::pure::metamodel::function::Function<{S[1],T[1]->meta::pure::metamodel::type::Boolean[1]}>[1], pairedCond:meta::pure::metamodel::function::Function<{S[1],T[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):meta::pure::metamodel::relation::Relation<S+Z>[1];");
    // SEVERAL-ROUTE legacyNavigate (legacy routes as composition): the slot's
    // declared class rides the colspec thunk; each route carries its target
    // set's function, its rows and its condition. The checker types every
    // route on its own row type and mints the union row the condition
    // reads (NavigateChecker.legacyRoutes); a route call outside the list is
    // loud. Both are internal plumbing, never user-reachable.
    public static final NativeFunctionDefinition LEGACY_NAVIGATE__RELATION_1__FUNC_COL_SPEC_1__ANY_MANY = signature("native function meta::legend::lite::legacyNavigate<S,C,Z>(rel:meta::pure::metamodel::relation::Relation<S>[1], target:meta::pure::metamodel::relation::FuncColSpec<{->C[*]},Z>[1], routes:meta::pure::metamodel::type::Any[1..*]):meta::pure::metamodel::relation::Relation<S+Z>[1];");
    public static final NativeFunctionDefinition ROUTE__C_MANY__RELATION_1__FUNCTION_1 = signature("native function meta::legend::lite::route<S,C,T>(target:C[*], rows:meta::pure::metamodel::relation::Relation<T>[1], cond:meta::pure::metamodel::function::Function<{S[1],T[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):meta::pure::metamodel::type::Any[1];");
    // legacyAssocPredicate: row-extraction adapter for AssociationMapping
    // predicate function bodies. The outer function signature is
    // (A[1], B[1]) -> Boolean[1] (matching a clean AssociationMapping
    // predicate function); the adapter extracts the underlying main-
    // table rows of $a and $b and binds them to the lambda's two Row
    // parameters so the body can speak physical-column predicates.
    // Emitted exclusively by MappingNormalizer for Relational
    // AssociationMapping bodies. See docs/MAPPING_LEGACY_TO_FUNCTION.md §2.2.
    // typeAsDeclared: the mapping-side TYPE ASSERTION (a binding read
    // types as the DECLARED property; NO SQL is emitted — engine parity
    // for e.g. an Integer property over a DOUBLE column, calendar family).
    // Two overloads since 2026-12-05 (RULINGS item 17): this generic one,
    // (value, @Type), and the String target's own, (value), below.
    public static final NativeFunctionDefinition TYPE_AS_DECLARED__ANY_01__T_1 = signature("native function meta::legend::lite::typeAsDeclared<T>(value:meta::pure::metamodel::type::Any[0..1], type:T[1]):T[0..1];");
    // typeAsDeclared's String target (the honest-verdicts build's confirming audit, S4, 2026-12-05; the user's ruling
    // "Yes to both +1s", RULINGS.md item 17): a String property read through a JOIN from a column of another kind. Its
    // own overload, so an edition's row can name it: lite's and legend-pure's take it as the cast to the text the
    // property holds (ruling 1, CastChecker.declaredText), legend-engine's maps it to the generic typeAsDeclared, the
    // value as its own SQL reads it (bare: testUnionForSQLQueryMerging.pure's golden; EngineEditionRows).
    public static final NativeFunctionDefinition TYPE_AS_DECLARED__ANY_01 = signature("native function meta::legend::lite::typeAsDeclared(value:meta::pure::metamodel::type::Any[0..1]):meta::pure::metamodel::type::String[0..1];");
    // castAsDeclared: the mapping-side WIRE coercion (a String-declared
    // property over a numeric column) — execution lowers to the SQL
    // cast (DuckDB does not wire-convert; audit 19 F7), while the
    // engine-TEXT funnel passes the value through bare: the engine's
    // plan/toSQLString goldens never spell wire coercions
    // (conformance-cast provenance seam).
    public static final NativeFunctionDefinition CAST_AS_DECLARED__ANY_01__T_1 = signature("native function meta::legend::lite::castAsDeclared<T>(value:meta::pure::metamodel::type::Any[0..1], type:T[1]):T[0..1];");
    // castAsDeclared's String target (the honest-verdicts build's part 2, M1, 2026-12-05; the user's ruling of that
    // day, "why can't we do what each upstream does in each edition? Lite can follow pure?"): a String property mapped
    // to a column of another kind. Its own overload, so an edition's row can name it: lite's and legend-pure's keep it,
    // the REAL cast to the declared String (Pure's meaning: the property holds the text), legend-engine's maps it to
    // the generic castAsDeclared, the wire cast (its meaning: cast where the value is consumed, the raw cell at a
    // projection's root; EngineEditionRows, CastChecker.declaredText). The Boolean
    // target stays the two-argument castAsDeclared, the wire cast, in every edition. One catalog count: the user's
    // ruling of 2026-12-05, "Yes on the new function" (CatalogUpstreamDiffTest.NOT_UPSTREAM_MAX).
    public static final NativeFunctionDefinition CAST_AS_DECLARED__ANY_01 = signature("native function meta::legend::lite::castAsDeclared(value:meta::pure::metamodel::type::Any[0..1]):meta::pure::metamodel::type::String[0..1];");
    /** The generic castAsDeclared's identity: a mapping's WIRE coercion, the function a {@code TypedCast} is when it is
     *  one ({@code TypedCast.wire}). */
    public static final com.legend.model.FunctionId CAST_AS_DECLARED_WIRE =
            com.legend.model.FunctionId.of(CAST_AS_DECLARED__ANY_01__T_1);
    /** The GENERIC typeAsDeclared's identity, {@code typeAsDeclared<T>(value, @T)} -- never the String target's own
     *  one-argument overload, {@link #TYPE_AS_DECLARED__ANY_01}: the value as its column holds it, typed as declared, no
     *  conversion (legend-engine's bare read of a join's column, its edition row's target; {@code
     *  CastChecker.declaredText}). */
    public static final com.legend.model.FunctionId TYPE_AS_DECLARED_ALONE =
            com.legend.model.FunctionId.of(TYPE_AS_DECLARED__ANY_01__T_1);
    public static final NativeFunctionDefinition ID__ANY_1 = signature("native function meta::pure::functions::meta::id(instance:meta::pure::metamodel::type::Any[1]):meta::pure::metamodel::type::String[1];");
    // Real platform_store_relational/functions.pure:227/:249 — metamodel
    // navigation (ordinary pure over the store metamodel there; typed
    // natives here, evaluated K-side when a consumer demands the values).
    // Extends-chain navigation over the mapping metamodel (real
    // functions_Mapping.pure:74, functions_PropertyMappingsImplementation
    // .pure:19, engine mappingExtension.pure:163, platform_store_
    // relational/functions.pure:277/:191 — ordinary pure there; typed
    // natives here, evaluated K-side over the compiled model)
    // (enumerationMappingByName / toDomainValue: Pure bodies over the
    // enumeration-mapping rows — SystemMetamodel)
    // PHASE 5 batch 147 — STRICT RUN of the extension-registry chain (USER
    // 2026-09-08, path A): the standing closures of the engine's extension
    // record TYPE against these signatures; none has a body here (loud at
    // evaluation). Spec spellings: relational execute.pure (createTempTable),
    // essential/meta/reactivate.pure:18, essential/meta/type/_subTypeOf.pure:18,
    // platform_dsl_mapping/functions_Mapping.pure:110 (resolveStore — a Pure
    // function in the spec over MappingInclude.storeSubstitutions, a fact the
    // metamodel rows do not carry yet: ledger row, kind C).
    // testedBy (testExtension.pure:135 — a stdlib-namespace file the platform never loads): the extension record's testExtension_testedBy hook folds through it
    // THE ENGINE'S PURE→SQL REGISTRY (pureToSQLQuery.pure getSupportedFunctions, 427 function
    // references by engine id) names these stdlib functions the platform lacked — registered
    // as typing surfaces with the spec's signatures (Phase 5 batch 147, ledger row 18)
    public static final NativeFunctionDefinition CORE_CURRENT_USER_ID__STRING_1 = signature("native function meta::core::runtime::currentUserId():meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition PAGINATED__T_MANY__INTEGER_1__INTEGER_1 = signature("native function meta::pure::functions::collection::paginated<T>(set:T[*], pageNumber:meta::pure::metamodel::type::Integer[1], pageSize:meta::pure::metamodel::type::Integer[1]):T[*];");
    public static final NativeFunctionDefinition UNION__T_MANY__T_MANY = signature("native function meta::pure::functions::collection::union<T>(set1:T[*], set2:T[*]):T[*];");
    public static final NativeFunctionDefinition WHEN_SUB_TYPE__ANY_1__T_1 = signature("native function meta::pure::functions::lang::whenSubType<T>(source:meta::pure::metamodel::type::Any[1], object:T[1]):T[0..1];");
    public static final NativeFunctionDefinition WHEN_SUB_TYPE__ANY_01__T_1 = signature("native function meta::pure::functions::lang::whenSubType<T>(source:meta::pure::metamodel::type::Any[0..1], object:T[1]):T[0..1];");
    public static final NativeFunctionDefinition WHEN_SUB_TYPE__ANY_MANY__T_1 = signature("native function meta::pure::functions::lang::whenSubType<T>(source:meta::pure::metamodel::type::Any[*], object:T[1]):T[*];");
    public static final NativeFunctionDefinition STRING_PLUS__STRING_MANY = signature("native function meta::pure::functions::string::plus(strings:meta::pure::metamodel::type::String[*]):meta::pure::metamodel::type::String[1];");
    // routerExtensions() (extension.pure:46-49) is a PLATFORM Pure function
    // (SystemMetamodel source: the engine's qualified-property body
    // verbatim) — Phase 5 batch 147, strict first; the signature-only
    // native is gone so the read reaches the engine's program.
    // Real extension.pure:129 — moduleExtension(module) QUALIFIED PROPERTY
    // ($this.moduleExtensions->filter(f|$f.module == $module)->first()),
    // registered like routerExtensions (a signature; the body is a view
    // over the extensions VALUE the program spelled — [] in every corpus
    // call, so the unroll folds the whole prefix to [])
    // Real core/pure/router/printer/printer.pure:43 — the router
    // debug-print of a routed function (testRouting composition tests
    // assert its text).
    // Real platform_store_relational/grammar/relational.pure:211 —
    // TableAlias.relation() qualified property (relationalElement cast).
    public static final NativeFunctionDefinition EXTRACT_CTES = signature("native function meta::relational::postProcessor::cteExtraction::extractSubqueriesAsCTEs(select:meta::relational::metamodel::relation::SelectSQLQuery[1]):meta::relational::metamodel::relation::SelectSQLQuery[1];");
    // Real runtime/connection/postprocessor.pure:50 — wraps the mapper
    // config as a PostProcessorWithParameter for the connection's
    // queryPostProcessorsWithParameter channel
    public static final NativeFunctionDefinition RELATIONAL_MAPPER_PP = signature("native function meta::pure::alloy::connections::relationalMapperPostProcessor(mapper:meta::pure::alloy::connections::RelationalMapperPostProcessor[1]):meta::relational::runtime::PostProcessorWithParameter[1];");
    public static final NativeFunctionDefinition REPLACE_TABLES = signature("native function meta::relational::postProcessor::replaceTables(selectSQLQuery:meta::relational::metamodel::relation::SelectSQLQuery[1], oldToNewPairs:meta::pure::functions::collection::Pair<meta::relational::metamodel::relation::Table, meta::relational::metamodel::relation::Table>[*]):meta::pure::mapping::Result<meta::relational::metamodel::relation::SelectSQLQuery|1>[1];");
    public static final NativeFunctionDefinition NON_EXECUTABLE_PP = signature("native function meta::relational::postProcessor::nonExecutable(selectSQLQuery:meta::relational::metamodel::relation::SelectSQLQuery[1], extensions:meta::pure::extension::Extension[*]):meta::pure::mapping::Result<meta::relational::metamodel::relation::SelectSQLQuery|1>[1];");
    // Real essential/meta/reflect/evaluateAndDeactivate.pure:17 — a
    // reflection-level IDENTITY on values (deactivates expression wrappers
    // in real pure; values here are already values, so it is the identity;
    // task #78 step-1, the TDS-concatenate family spells it).
    public static final NativeFunctionDefinition EVALUATE_AND_DEACTIVATE__T_M = signature("native function meta::pure::functions::meta::evaluateAndDeactivate<T|m>(var:T[m]):T[m];");
    // K-phase natives: the engine's JDBC boundary (executed host-side at
    // the EXECUTE phase, never lowered to SQL). executeInDb is the 4-arg
    // leaf every corpus wrapper bottoms out at; testRuntime and
    // connectionByElement type the connection-resolution chains
    // (execution-context elements are Any[1] — the from() convention).
    public static final NativeFunctionDefinition EXECUTE_IN_DB__STRING_1__CONN_1__INTEGER_1__INTEGER_1 = signature("native function meta::relational::metamodel::execute::executeInDb(sql:meta::pure::metamodel::type::String[1], databaseConnection:meta::external::store::relational::runtime::DatabaseConnection[1], timeOutInSeconds:meta::pure::metamodel::type::Integer[1], fetchSize:meta::pure::metamodel::type::Integer[1]):meta::relational::metamodel::execute::ResultSet[1];");
    // the 2-arg overload — REAL pure's wrapper (relationalExtension.pure:31,
    // executeInDb($sql, $conn, 0, 1000)) as a platform native (Clause 2b:
    // engine pure is the spec, the platform's definition is Java): same FQN,
    // user definitions suppress; the K dispatch and the Phase 1c retype key
    // on the FQN and the sql literal, indifferent to arity
    // executeInDbToTDS (execute.pure:87-90): executeInDb(sql, fn)->resultSetToTDS()
    // — the result set as a TDS. Platform-owned: the raw grid the Typer
    // binds for executeInDb over a single-query literal IS that TDS; the
    // connection function names the ambient session (batch 82).
    // loadCsvToDbTable (execute.pure:57-66 → the legend-pure native): a
    // classpath CSV's rows into a table — an EFFECT here, the CSV resolved
    // as test input (batch 85).
    public static final NativeFunctionDefinition LOAD_CSV_TO_DB_TABLE__STRING_1__TABLE_1__CONN_1 = signature("native function meta::relational::metamodel::execute::loadCsvToDbTable(filePath:meta::pure::metamodel::type::String[1], table:meta::relational::metamodel::relation::Table[1], databaseConnection:meta::external::store::relational::runtime::DatabaseConnection[1]):meta::pure::metamodel::type::Nil[0];");
    // the temp-table pair (execute.pure): platform-owned since block-compiler stage 4 (2026-09-22) — the
    // DDL is the dialect's own CreateTable / DropTable (temporary), the engine's string-builder argument is not called
    public static final NativeFunctionDefinition CREATE_TEMP_TABLE__STRING_1__COLUMN_MANY__FUNCTION_1__CONN_1 = signature("native function meta::relational::metamodel::execute::createTempTable(tableName:meta::pure::metamodel::type::String[1], cols:meta::relational::metamodel::Column[*], sql:meta::pure::metamodel::function::Function<{meta::pure::metamodel::type::String[1],meta::relational::metamodel::Column[*],meta::relational::runtime::DatabaseType[1]->meta::pure::metamodel::type::String[1]}>[1], databaseConnection:meta::external::store::relational::runtime::DatabaseConnection[1]):meta::pure::metamodel::type::Nil[0];");
    public static final NativeFunctionDefinition CREATE_TEMP_TABLE__STRING_1__COLUMN_MANY__FUNCTION_1__BOOLEAN_1__CONN_1 = signature("native function meta::relational::metamodel::execute::createTempTable(tableName:meta::pure::metamodel::type::String[1], cols:meta::relational::metamodel::Column[*], sql:meta::pure::metamodel::function::Function<{meta::pure::metamodel::type::String[1],meta::relational::metamodel::Column[*],meta::relational::runtime::DatabaseType[1]->meta::pure::metamodel::type::String[1]}>[1], relyOnFinallyForCleanup:meta::pure::metamodel::type::Boolean[1], databaseConnection:meta::external::store::relational::runtime::DatabaseConnection[1]):meta::pure::metamodel::type::Nil[0];");
    public static final NativeFunctionDefinition DROP_TEMP_TABLE__STRING_1__CONN_1 = signature("native function meta::relational::metamodel::execute::dropTempTable(tableName:meta::pure::metamodel::type::String[1], databaseConnection:meta::external::store::relational::runtime::DatabaseConnection[1]):meta::pure::metamodel::type::Nil[0];");
    public static final NativeFunctionDefinition EXECUTE_IN_DB_TO_TDS__STRING_1__FN_1 = signature("native function meta::relational::metamodel::execute::executeInDbToTDS(sql:meta::pure::metamodel::type::String[1], databaseConnectionFunction:meta::pure::metamodel::function::Function<{->meta::external::store::relational::runtime::DatabaseConnection[1]}>[1]):meta::pure::tds::TabularDataSet[1];");
    public static final NativeFunctionDefinition EXECUTE_IN_DB__STRING_1__CONN_1 = signature("native function meta::relational::metamodel::execute::executeInDb(sql:meta::pure::metamodel::type::String[1], databaseConnection:meta::external::store::relational::runtime::DatabaseConnection[1]):meta::relational::metamodel::execute::ResultSet[1];");
    // JDBC DatabaseMetaData reads (REAL platform_store_relational/
    // functions.pure:34-41) — evaluated HOST-SIDE against the H2 second
    // target (engine-parity metadata casing), never lowered
    public static final NativeFunctionDefinition FETCH_DB_TABLES_META_DATA = signature("native function meta::relational::metamodel::execute::fetchDbTablesMetaData(databaseConnection:meta::external::store::relational::runtime::DatabaseConnection[1], schemaPattern:meta::pure::metamodel::type::String[0..1], tablePattern:meta::pure::metamodel::type::String[0..1]):meta::relational::metamodel::execute::ResultSet[1];");
    public static final NativeFunctionDefinition FETCH_DB_COLUMNS_META_DATA = signature("native function meta::relational::metamodel::execute::fetchDbColumnsMetaData(databaseConnection:meta::external::store::relational::runtime::DatabaseConnection[1], schemaPattern:meta::pure::metamodel::type::String[0..1], tablePattern:meta::pure::metamodel::type::String[0..1], columnPattern:meta::pure::metamodel::type::String[0..1]):meta::relational::metamodel::execute::ResultSet[1];");
    public static final NativeFunctionDefinition FETCH_DB_SCHEMAS_META_DATA = signature("native function meta::relational::metamodel::execute::fetchDbSchemasMetaData(databaseConnection:meta::external::store::relational::runtime::DatabaseConnection[1], schemaPattern:meta::pure::metamodel::type::String[0..1]):meta::relational::metamodel::execute::ResultSet[1];");
    public static final NativeFunctionDefinition FETCH_DB_PRIMARY_KEYS_META_DATA = signature("native function meta::relational::metamodel::execute::fetchDbPrimaryKeysMetaData(databaseConnection:meta::external::store::relational::runtime::DatabaseConnection[1], schemaPattern:meta::pure::metamodel::type::String[0..1], tableName:meta::pure::metamodel::type::String[1]):meta::relational::metamodel::execute::ResultSet[1];");
    public static final NativeFunctionDefinition CONNECTION_BY_ELEMENT__RUNTIME_1__STORE_1 = signature("native function meta::core::runtime::connectionByElement(runtime:meta::core::runtime::Runtime[1], store:meta::pure::store::Store[1]):meta::core::runtime::Connection[1];");
    // B2a (docs/PHASE_B2_RESULT_VALUE.md): the execute()/Result typing
    // surface. Result is a TYPING surface + orchestration handle — reads
    // over it rewrite into SQL-bound queries (no interpreter, tenet #1);
    // the K arm lands in B2b. mapping/runtime/extensions type as Any.
    // (Result<T|m> itself is a prelude module class since batch 157.)
    // AUDIT R8 CUTOVER (2026-08-28): meta::pure::mapping::execute was an
    // INVENTED FQN (nowhere in the engine or legend-pure checkouts —
    // .pure and .java both grepped) and is DELETED. The real bare
    // 'execute' resolves to meta::pure::router::execute below, exactly
    // as real pure resolves it: m3.pure's auto-import list carries
    // meta::pure::router, and this platform's prelude fallback resolves
    // bare native names the same way.
    // The ROUTER entry spelling (REAL pure router_entry.pure:20/:50 —
    // execute<T|y>(f:FunctionDefinition<{->T[y]}>[1], m:Mapping[1],
    // runtime:Runtime[1], extensions:Extension[*])[, debug]):Result —
    // same execution semantics as mapping::execute; the harness
    // recognizes both FQNs (PlatformTypes.isExecuteFqn). The f
    // parameter is VERBATIM (audit 2026-08-28 R4: the old
    // Function<{...}> spelling was a carrier WEAKENING — a lambda
    // conforms via LambdaFunction ≤ FunctionDefinition, a plain
    // Function-typed value must NOT). Mapping/runtime/extensions stay
    // Any (pre-existing distance: the engine's Runtime/Extension
    // classes are not registered; this platform's execution-context
    // values stamp Any — a separate leg). The engine spells the 4-arg
    // mult var 'y'; registered ALPHA-RENAMED to 'm' — bound-variable
    // names are not signature semantics, and the overload tie-break's
    // same-shape test compares Result<T|m> by equality against
    // mapping::execute's return (a 'y' spelling broke bare-'execute'
    // calls whose imports cover both FQNs).
    // REAL engine signature executionPlan_execution.pure:20 —
    // execute(plan:ExecutionPlan[1], parametersValues:Any[*],
    // extensions:Extension[*]):Result<Any|*>[1]; Any for the unmodeled
    // metamodel classes (the GENERATE_TEST_DATA idiom). The platform
    // normalizes to the ordinary execute frame (PlatformTypes
    // .EXECUTION_PLAN_EXECUTE).
    public static final NativeFunctionDefinition EXECUTION_PLAN_EXECUTE__EXECUTION_PLAN_1__ANY_MANY__EXTENSION_MANY = signature("native function meta::pure::executionPlan::execute(plan:meta::pure::executionPlan::ExecutionPlan[1], parametersValues:meta::pure::metamodel::type::Any[*], extensions:meta::pure::extension::Extension[*]):meta::pure::mapping::Result<meta::pure::metamodel::type::Any|*>[1];");
    public static final NativeFunctionDefinition ROUTER_EXECUTE__FN_1__MAPPING_1__RUNTIME_1__EXTENSION_MANY = signature("native function meta::pure::router::execute<T|y>(f:meta::pure::metamodel::function::FunctionDefinition<{->T[y]}>[1], m:meta::pure::mapping::Mapping[1], runtime:meta::core::runtime::Runtime[1], extensions:meta::pure::extension::Extension[*]):meta::pure::mapping::Result<T|y>[1];");
    /** execute(f, mapping, runtime, exeCtx, extensions) — the engine's overload carrying an
     *  ExecutionContext (router.pure): the execution OPTIONS ride the call as a value the one
     *  context reader binds (RelationalExecutionContext.addDriverTablePkForProject, …). */
    public static final NativeFunctionDefinition ROUTER_EXECUTE__FN_1__MAPPING_1__RUNTIME_1__EXECUTION_CONTEXT_1__EXTENSION_MANY = signature("native function meta::pure::router::execute<T|y>(f:meta::pure::metamodel::function::FunctionDefinition<{->T[y]}>[1], m:meta::pure::mapping::Mapping[1], runtime:meta::core::runtime::Runtime[1], exeCtx:meta::pure::runtime::ExecutionContext[1], extensions:meta::pure::extension::Extension[*]):meta::pure::mapping::Result<T|y>[1];");
    public static final NativeFunctionDefinition ROUTER_EXECUTE__FN_1__MAPPING_1__RUNTIME_1__EXTENSION_MANY__DEBUG_CONTEXT_1 = signature("native function meta::pure::router::execute<T|m>(f:meta::pure::metamodel::function::FunctionDefinition<{->T[m]}>[1], m:meta::pure::mapping::Mapping[1], runtime:meta::core::runtime::Runtime[1], extensions:meta::pure::extension::Extension[*], debug:meta::pure::tools::DebugContext[1]):meta::pure::mapping::Result<T|m>[1];");

    // The ROUTER'S STRING ENTRY — REAL engine devUtils.pure:30/:35
    // (meta::legend::executeLegendQuery(f, vars, [exeCtx,] extensions)
    // → meta::legend::execute): the query lambda's parameters bind from
    // the vars pairs and the RESULT JSON string comes back. Signatures
    // VERBATIM (Pair<String, Any>[*], ExecutionContext[1], Extension[*]).
    // K-dispatched as a RESULT FRAME beside router::execute
    // (PlatformTypes.EXECUTE_LEGEND_QUERY; ExecuteChainAssembly
    // .prepareLegendQuery binds the vars as leading lets, the envelope
    // is emitted over the chain).
    public static final NativeFunctionDefinition EXECUTE_LEGEND_QUERY__FN_1__PAIR_MANY__EXTENSION_MANY = signature("native function meta::legend::executeLegendQuery(f:meta::pure::metamodel::function::FunctionDefinition<meta::pure::metamodel::type::Any>[1], vars:meta::pure::functions::collection::Pair<meta::pure::metamodel::type::String, meta::pure::metamodel::type::Any>[*], extensions:meta::pure::extension::Extension[*]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition EXECUTE_LEGEND_QUERY__FN_1__PAIR_MANY__EXECUTION_CONTEXT_1__EXTENSION_MANY = signature("native function meta::legend::executeLegendQuery(f:meta::pure::metamodel::function::FunctionDefinition<meta::pure::metamodel::type::Any>[1], vars:meta::pure::functions::collection::Pair<meta::pure::metamodel::type::String, meta::pure::metamodel::type::Any>[*], exeCtx:meta::pure::runtime::ExecutionContext[1], extensions:meta::pure::extension::Extension[*]):meta::pure::metamodel::type::String[1];");

    // preval: the engine's PLAN-TIME pre-evaluation pass (REAL pure
    // preeval.pure:53/:58 — preval<T>(f:FunctionDefinition<T>[1],
    // extensions:Extension[*])[, debug:DebugContext[1]]:FunctionDefinition
    // <T>[1]). IDENTITY for row semantics; f VERBATIM (audit 2026-08-28
    // R4 — T binds the whole FunctionType through the carrier; a lambda
    // conforms via LambdaFunction ≤ FunctionDefinition). Never
    // evaluated — the harness reads through it to the query lambda.
    public static final NativeFunctionDefinition PREVAL__FUNCTION_DEFINITION_1__EXTENSION_MANY = signature("native function meta::pure::router::preeval::preval<T>(f:meta::pure::metamodel::function::FunctionDefinition<T>[1], extensions:meta::pure::extension::Extension[*]):meta::pure::metamodel::function::FunctionDefinition<T>[1];");
    public static final NativeFunctionDefinition PREVAL__FUNCTION_DEFINITION_1__EXTENSION_MANY__DEBUG_CONTEXT_1 = signature("native function meta::pure::router::preeval::preval<T>(f:meta::pure::metamodel::function::FunctionDefinition<T>[1], extensions:meta::pure::extension::Extension[*], debug:meta::pure::tools::DebugContext[1]):meta::pure::metamodel::function::FunctionDefinition<T>[1];");

    // concatenateTemporalTdsQueries (REAL milestoning.pure:753 —
    // (lfs:LambdaFunction<{->TabularDataSet[1]}>[*]):LambdaFunction<…>
    // [1]): its real body folds the queries into concatenate
    // SimpleFunctionExpressions — reflection metamodel this platform
    // lacks, so the corpus copy is signature-broken and drops at
    // overload collection. This native carries the TYPE; the harness
    // splices the SAME semantics by EMISSION (TypedConcatenate fold in
    // BodyDriver.buildFrame). CARRIER verbatim (audit R4: the
    // LambdaFunction formal is nominal — eta refs and Function-typed
    // values must NOT conform; witnessed). INTERIOR is a DECLARED
    // deviation: the engine's TabularDataSet spelling schema-ERASES,
    // which its late-bound TDS tolerates — this platform types rows
    // statically, so T carries the query's row schema through the
    // concatenation (re-spelling TabularDataSet verbatim broke the six
    // testConcatenationOf* downstream sorts/groupBys on the erased
    // schema; audit fix-slice receipt 2026-08-28).
    public static final NativeFunctionDefinition CONCATENATE_TEMPORAL_TDS_QUERIES = signature("native function meta::relational::milestoning::concatenateTemporalTdsQueries(lfs:meta::pure::metamodel::function::LambdaFunction<{->meta::pure::tds::TabularDataSet[1]}>[*]):meta::pure::metamodel::function::LambdaFunction<{->meta::pure::tds::TabularDataSet[1]}>[1];");

    // withFeatureFlags (REAL executionPlanFeature.pure:27): IDENTITY —
    // the flags ride the plan context; the harness reads through it.
    public static final NativeFunctionDefinition WITH_FEATURE_FLAGS__T_MANY__ENUM_MANY = signature("native function meta::pure::executionPlan::featureFlag::withFeatureFlags<T>(object:T[*], e:meta::pure::metamodel::type::Enum[*]):T[*];");


    // COMPILE_EVERYTHING step 4 (batch 171): the four spec natives the eager
    // corpus compile named with NO registration (§10.1: 47 bodies) — a native
    // is a Pure.java signature + one lowering or a NAMED wall (the native
    // rule); none has an SQL meaning today and no roster test reaches them,
    // so each is a signature whose lowering is the loud named wall until a
    // witness demands a rule. Spelled exactly as the spec declares them.
    // stereotype(profile, name) — legend-pure essential/meta/profile/stereotype.pure
    public static final NativeFunctionDefinition STEREOTYPE__PROFILE_1__STRING_1 = signature("native function meta::pure::functions::meta::stereotype(profile:meta::pure::metamodel::extension::Profile[1], str:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::extension::Stereotype[1];");
    // replaceTreeNode(root, target, value) — legend-pure essential/collection/anonymous/tree/replaceTreeNode.pure
    public static final NativeFunctionDefinition REPLACE_TREE_NODE__TREENODE_1__TREENODE_1__TREENODE_1 = signature("native function meta::pure::functions::collection::replaceTreeNode(root:meta::pure::functions::collection::TreeNode[1], target:meta::pure::functions::collection::TreeNode[1], value:meta::pure::functions::collection::TreeNode[1]):meta::pure::functions::collection::TreeNode[1];");
    // executeHTTPRaw(url, method, mimeType, body) — engine core_functions_unclassified/io/http/executeHTTPRaw.pure (an IO effect; walled)
    public static final NativeFunctionDefinition EXECUTE_HTTP_RAW__URL_1__METHOD_1__STRING_01__STRING_01 = signature("native function meta::pure::functions::io::http::executeHTTPRaw(url:meta::pure::functions::io::http::URL[1], method:meta::pure::functions::io::http::HTTPMethod[1], mimeType:meta::pure::metamodel::type::String[0..1], body:meta::pure::metamodel::type::String[0..1]):meta::pure::functions::io::http::HTTPResponse[1];");
    // mutateAdd(obj, property, value) — engine core_functions_unclassified/lang/mutateAdd.pure (a mutation; walled)
    public static final NativeFunctionDefinition MUTATE_ADD__T_1__STRING_1__ANY_MANY = signature("native function meta::pure::functions::lang::mutateAdd<T>(obj:T[1], property:meta::pure::metamodel::type::String[1], value:meta::pure::metamodel::type::Any[*]):T[1];");
    // toMultiplicity<T|z>(source, object:Any[z]):T[z] — legend-pure lang/cast/
    // toMultiplicity.pure:17 (one of the six parser-gap files, batch 174): the
    // @[m] value binds z; the Typer desugars the call to toOne / toOneMany /
    // the identity (CallShapes.toMultiplicityDesugar) — the signature types it
    // addColumns(RelationType, ColSpecArray):RelationType — legend-pure meta/type/relation/
    // addColumns.pure:18 (PCT.platformOnly): schema algebra on a RelationType INSTANCE
    // (a metamodel value), not on a relation — typed here, walled at lowering
    public static final NativeFunctionDefinition ADD_COLUMNS__RELATIONTYPE_1__COLSPECARRAY_1 = signature("native function meta::pure::functions::meta::addColumns(source:meta::pure::metamodel::relation::RelationType<meta::pure::metamodel::type::Any>[1], colSpec:meta::pure::metamodel::relation::ColSpecArray<meta::pure::metamodel::type::Any>[1]):meta::pure::metamodel::relation::RelationType<meta::pure::metamodel::type::Any>[1];");
    public static final NativeFunctionDefinition TO_MULTIPLICITY__T_MANY__ANY_Z = signature("native function meta::pure::functions::lang::toMultiplicity<T|z>(source:T[*], object:meta::pure::metamodel::type::Any[z]):T[z];");

    /** WALLED NATIVES — registered signatures whose lowering is a NAMED WALL by
     * decision (the native rule's second arm): a program reaching one fails at
     * lowering with the reason, a wall (NotImplementedException), never the
     * "no scalar lowering registered" bug. Shrink-only: a lowering rule
     * deletes the entry. */
    private static final java.util.Map<String, String> WALLED_NATIVES = java.util.Map.of(
            "meta::pure::functions::meta::stereotype",
            "profile reflection — the platform's metamodel rows carry no stereotype values yet",
            "meta::pure::functions::collection::replaceTreeNode",
            "in-memory tree mutation — no relational meaning",
            "meta::pure::functions::io::http::executeHTTPRaw",
            "an IO effect — the database never performs HTTP",
            "meta::pure::functions::lang::mutateAdd",
            "instance mutation — no relational meaning",
            "meta::pure::functions::lang::toMultiplicity",
            "a multiplicity target other than [1], [1..*], [*] (the Typer desugars those to"
                    + " toOne / toOneMany / the identity) — a checked narrowing to [0..1] has no platform spelling",
            "meta::pure::functions::meta::addColumns",
            "schema algebra on a RelationType INSTANCE (a metamodel value) — the typer's schema"
                    + " algebra covers types, not values");

    /** The wall reason for a walled native, or null when the native is not walled. */
    public static @com.legend.base.Nullable String walledNativeReason(String fqn) {
        return WALLED_NATIVES.get(fqn);
    }

    /** The walled FQNs — CLAIMS of kind WALL ({@link Claims}). */
    public static java.util.Set<String> walledNativeFqns() {
        return WALLED_NATIVES.keySet();
    }

    // setUpDataSQLsV2 / setUpDataSQLs: spelled with the SPEC's exact signatures
    // (toDDL.pure:198, helperFunctions.pure:186/209) so the engine's own copies are
    // same-shape shadows the kernel tie-break resolves to the native (batch 147)
    // — the engine's CSV-seed SQL generator (module-
    // external to the corpus) — K-dispatched via CsvSeed; dbConfig types
    // as Any and is never evaluated (the ambient-connection doctrine).
    public static final NativeFunctionDefinition SET_UP_DATA_SQLS_V2__STRING_1__ANY_1__ANY_1 = signature("native function meta::alloy::service::execution::setUpDataSQLsV2(data:meta::pure::metamodel::type::String[1], db:meta::relational::metamodel::Database[*], dbConfig:meta::relational::functions::sqlQueryToString::DbConfig[1]):meta::pure::metamodel::type::String[*];");

    // plain setUpDataSQLs (deprecated engine spelling, the
    // testDataGeneration family's assert/reload route) — PLATFORM-OWNED:
    // the corpus's own overload ladder bottoms out in M3-reflective
    // loadCsvDataToDbTable bodies this platform doesn't model, and its
    // DatabaseType wrapper cannot type against createDbConfig's Any.
    // Same CsvSeed K-arm as V2.
    // the RECORDS overload (helperFunctions.pure:193 — parsed CSV lines
    // as List<String> cells); the K-arm renders the same statement list
    public static final NativeFunctionDefinition SET_UP_DATA_SQLS__LIST_MANY__ANY_MANY__ANY_1 = signature("native function meta::alloy::service::execution::setUpDataSQLs(records:meta::pure::functions::collection::List<meta::pure::metamodel::type::String>[*], db:meta::relational::metamodel::Database[*], dbConfig:meta::relational::functions::sqlQueryToString::DbConfig[1]):meta::pure::metamodel::type::String[*];");
    public static final NativeFunctionDefinition SET_UP_DATA_SQLS__STRING_1__DATABASE_MANY = signature("native function meta::alloy::service::execution::setUpDataSQLs(data:meta::pure::metamodel::type::String[1], db:meta::relational::metamodel::Database[*]):meta::pure::metamodel::type::String[*];");
    public static final NativeFunctionDefinition SET_UP_DATA_SQLS__STRING_1__ANY_MANY__ANY_1 = signature("native function meta::alloy::service::execution::setUpDataSQLs(data:meta::pure::metamodel::type::String[1], db:meta::relational::metamodel::Database[*], dbConfig:meta::relational::functions::sqlQueryToString::DbConfig[1]):meta::pure::metamodel::type::String[*];");

    // executionPlan + planToString (#47): PLATFORM-OWNED plan surface —
    // the corpus's own definitions walk the plan METAMODEL (M3
    // reflection); here the plan handle is opaque and planToString is a
    // K-native rendering the engine's literal plan text (the toSQLString
    // doctrine: plan text compares LITERALLY).
    public static final NativeFunctionDefinition EXECUTION_PLAN__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__EXTENSION_MANY = signature("native function meta::pure::executionPlan::executionPlan(f:meta::pure::metamodel::function::FunctionDefinition<meta::pure::metamodel::type::Any>[1], m:meta::pure::mapping::Mapping[1], runtime:meta::core::runtime::Runtime[1], extensions:meta::pure::extension::Extension[*]):meta::pure::executionPlan::ExecutionPlan[1];");
    public static final NativeFunctionDefinition EXECUTION_PLAN__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__BOOLEAN_1__EXTENSION_MANY = signature("native function meta::pure::executionPlan::executionPlan(f:meta::pure::metamodel::function::FunctionDefinition<meta::pure::metamodel::type::Any>[1], m:meta::pure::mapping::Mapping[1], runtime:meta::core::runtime::Runtime[1], shouldDebug:meta::pure::metamodel::type::Boolean[1], extensions:meta::pure::extension::Extension[*]):meta::pure::executionPlan::ExecutionPlan[1];");
    // real executionPlan_generation.pure:30 — extensions[*] THEN
    // debugContext[1] last (the noDebug() trailing form)
    public static final NativeFunctionDefinition EXECUTION_PLAN__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__EXTENSION_MANY__DEBUG_CONTEXT_1 = signature("native function meta::pure::executionPlan::executionPlan(f:meta::pure::metamodel::function::FunctionDefinition<meta::pure::metamodel::type::Any>[1], m:meta::pure::mapping::Mapping[1], runtime:meta::core::runtime::Runtime[1], extensions:meta::pure::extension::Extension[*], debugContext:meta::pure::tools::DebugContext[1]):meta::pure::executionPlan::ExecutionPlan[1];");
    // lineage (harness burn-down group E, 2026-09-03): the relation tree a
    // query's demand reaches — real scanRelations.pure:74 (f, m, extensions)
    // and :341 (f, m, r, extensions); extensions[*] / the runtime widened to
    // Any (the extension registry and runtime values type as Any here). The
    // tree is rows (LineageRows) the database prints (relationTreeAsString).
    public static final NativeFunctionDefinition SCAN_RELATIONS__FUNCTION_DEFINITION_1__MAPPING_1__EXTENSION_MANY = signature("native function meta::pure::lineage::scanRelations::scanRelations(f:meta::pure::metamodel::function::FunctionDefinition<meta::pure::metamodel::type::Any>[1], m:meta::pure::mapping::Mapping[1], extensions:meta::pure::extension::Extension[*]):meta::pure::lineage::scanRelations::RelationTree[1];");
    public static final NativeFunctionDefinition SCAN_RELATIONS__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__EXTENSION_MANY = signature("native function meta::pure::lineage::scanRelations::scanRelations(f:meta::pure::metamodel::function::FunctionDefinition<meta::pure::metamodel::type::Any>[1], m:meta::pure::mapping::Mapping[1], r:meta::core::runtime::Runtime[1], extensions:meta::pure::extension::Extension[*]):meta::pure::lineage::scanRelations::RelationTree[1];");
    // column lineage (group I): real scanProperties.pure:136, :753 and
    // scanColumns.pure:30 — HANDLES; the last one's rows are the columns
    // the lowered plan reads (ColumnLineageRows)
    public static final NativeFunctionDefinition SCAN_PROPERTIES__4 = signature("native function meta::pure::lineage::scanProperties::scanProperties(vs:meta::pure::metamodel::valuespecification::ValueSpecification[1], list:meta::pure::functions::collection::List<meta::pure::lineage::scanProperties::PropertyPathNode>[1], processed:meta::pure::metamodel::function::Function<meta::pure::metamodel::type::Any>[*], vars:meta::pure::functions::collection::Map<meta::pure::metamodel::type::String, meta::pure::functions::collection::List<meta::pure::lineage::scanProperties::PropertyPathNode>>[0..1]):meta::pure::lineage::scanProperties::Res[0..1];");
    public static final NativeFunctionDefinition BUILD_PROPERTY_TREE__LISTS = signature("native function meta::pure::lineage::scanProperties::propertyTree::buildPropertyTree(properyLists:meta::pure::functions::collection::List<meta::pure::lineage::scanProperties::PropertyPathNode>[*]):meta::pure::lineage::scanProperties::propertyTree::PropertyPathTree[1];");
    public static final NativeFunctionDefinition SCAN_COLUMNS__2 = signature("native function meta::pure::lineage::scanColumns::scanColumns(p:meta::pure::lineage::scanProperties::propertyTree::PropertyPathTree[1], m:meta::pure::mapping::Mapping[1]):meta::pure::lineage::scanColumns::ColumnWithContext[*];");
    public static final NativeFunctionDefinition PLAN_TO_STRING__EXECUTION_PLAN_1__EXTENSION_MANY = signature("native function meta::pure::executionPlan::toString::planToString(e:meta::pure::executionPlan::ExecutionPlan[1], extensions:meta::pure::extension::Extension[*]):meta::pure::metamodel::type::String[1];");
    // real executionPlan_print.pure:27 — planToString minus '\n' and ' '
    public static final NativeFunctionDefinition PLAN_TO_STRING_WITHOUT_FORMATTING__EXECUTION_PLAN_1__EXTENSION_MANY = signature("native function meta::pure::executionPlan::toString::planToStringWithoutFormatting(e:meta::pure::executionPlan::ExecutionPlan[1], extensions:meta::pure::extension::Extension[*]):meta::pure::metamodel::type::String[1];");
    // real testDataGeneration.pure:753 — the NECESSARY-columns CSV
    // census, no execution (TDG lane S1; query/mapping params relaxed
    // to the executionPlan precedent's metamodel spellings)
    public static final NativeFunctionDefinition GET_RELATIONAL_CSV_DATA__FN_1__MAPPING_1 = signature("native function meta::relational::testDataGeneration::getRelationalCSVDataFromQuery(query:meta::pure::metamodel::function::FunctionDefinition<{->meta::pure::tds::TabularDataSet[1]}>[1], mapping:meta::pure::mapping::Mapping[1]):meta::relational::metamodel::data::RelationalCSVData[1];");
    // real testDataGeneration.pure:104 (5-arg canonical; the CoreFn
    // checker owns EVERY overload structurally — one registration serves
    // FQN dispatch). S2: the RUNTIME data-extraction native — executes
    // fetches through the database, folded at orchestration, never here.
    public static final NativeFunctionDefinition GENERATE_TEST_DATA__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__TABLE_ROW_IDENTIFIERS_MANY__EXTENSION_MANY = signature("native function meta::relational::testDataGeneration::generateTestData(func:meta::pure::metamodel::function::FunctionDefinition<meta::pure::metamodel::type::Any>[1], mapping:meta::pure::mapping::Mapping[1], runtime:meta::core::runtime::Runtime[1], rowIdentifiers:meta::relational::testDataGeneration::TableRowIdentifiers[*], extensions:meta::pure::extension::Extension[*]):meta::relational::testDataGeneration::TestDataGenResult[1];");
    // real testDataGeneration.pure:818 / 823 — the TDG PLAN overloads
    // (rowIdentifiers[*], hashStrings, [temporalMilestoningDates],
    // extensions); the checker owns the shape, planToString prints it.
    public static final NativeFunctionDefinition PLAN_TEST_DATA_GENERATION__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__EXECUTION_CONTEXT_1__TABLE_ROW_IDENTIFIERS_MANY__BOOLEAN_1__EXTENSION_MANY = signature("native function meta::relational::testDataGeneration::executionPlan::planTestDataGeneration(func:meta::pure::metamodel::function::FunctionDefinition<meta::pure::metamodel::type::Any>[1], mapping:meta::pure::mapping::Mapping[1], runtime:meta::core::runtime::Runtime[1], exeCtx:meta::pure::runtime::ExecutionContext[1], rowIdentifiers:meta::relational::testDataGeneration::TableRowIdentifiers[*], hashStrings:meta::pure::metamodel::type::Boolean[1], extensions:meta::pure::extension::Extension[*]):meta::pure::executionPlan::ExecutionPlan[1];");
    public static final NativeFunctionDefinition PLAN_TEST_DATA_GENERATION__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__EXECUTION_CONTEXT_1__TABLE_ROW_IDENTIFIERS_MANY__BOOLEAN_1__TEMPORAL_MILESTONING_DATES_0_1__EXTENSION_MANY = signature("native function meta::relational::testDataGeneration::executionPlan::planTestDataGeneration(func:meta::pure::metamodel::function::FunctionDefinition<meta::pure::metamodel::type::Any>[1], mapping:meta::pure::mapping::Mapping[1], runtime:meta::core::runtime::Runtime[1], exeCtx:meta::pure::runtime::ExecutionContext[1], rowIdentifiers:meta::relational::testDataGeneration::TableRowIdentifiers[*], hashStrings:meta::pure::metamodel::type::Boolean[1], temporalMilestoningDates:meta::relational::testDataGeneration::TemporalMilestoningDates[0..1], extensions:meta::pure::extension::Extension[*]):meta::pure::executionPlan::ExecutionPlan[1];");
    // real testDataGeneration.pure:216 — the seed-INSERT text form
    // (RUNTIME: fetches through the database; carrier-folded)
    public static final NativeFunctionDefinition GENERATE_SEED_DATA_STRING__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__EXECUTION_CONTEXT_1__ANY_MANY__EXTENSION_MANY = signature("native function meta::relational::testDataGeneration::generateSeedDataString(func:meta::pure::metamodel::function::FunctionDefinition<meta::pure::metamodel::type::Any>[1], mapping:meta::pure::mapping::Mapping[1], runtime:meta::core::runtime::Runtime[1], exeCtx:meta::pure::runtime::ExecutionContext[1], parameters:meta::pure::metamodel::type::Any[*], extensions:meta::pure::extension::Extension[*]):meta::pure::metamodel::type::String[1];");
    // real core_functions_unclassified/test.pure:15-19 — the test-harness
    // BRANCH natives: f1 runs against a live Alloy/Legend server, f2 is
    // the no-server branch. This platform has no server, so the checker
    // folds the call to its fallback thunk (MayExecuteChecker — the same
    // branch the engine's serverless CI takes; walk parity:
    // EngineTestExecutor.alloyFallback).
    public static final NativeFunctionDefinition MAY_EXECUTE_ALLOY_TEST = signature("native function meta::alloy::test::mayExecuteAlloyTest<X|k>(f1:meta::pure::metamodel::function::Function<{meta::pure::metamodel::type::String[1],meta::pure::metamodel::type::String[1],meta::pure::metamodel::type::String[1],meta::pure::metamodel::type::Integer[1]->X[k]}>[1], f2:meta::pure::metamodel::function::Function<{->X[k]}>[1]):X[k];");
    public static final NativeFunctionDefinition MAY_EXECUTE_LEGEND_TEST = signature("native function meta::legend::test::mayExecuteLegendTest<X|k>(f1:meta::pure::metamodel::function::Function<{meta::pure::metamodel::type::String[1],meta::pure::metamodel::type::String[1],meta::pure::metamodel::type::String[1],meta::pure::metamodel::type::String[1],meta::pure::metamodel::type::Integer[1]->X[k]}>[1], f2:meta::pure::metamodel::function::Function<{->X[k]}>[1]):X[k];");
    // pure-only plan shapes (no store): 2/3-arg spellings type; their
    // plan text is a PureExp node — a named wall at the K-arm until built
    // (the REAL spelling f:FunctionDefinition<Any>[1] — executionPlan_
    // generation.pure:25-50 — admits every query lambda, parameterized
    // ones included; the old Function<{Any[1]->Any[*]}> per-arity
    // overloads rejected Date/Integer[0..1] parameters by contravariance)
    public static final NativeFunctionDefinition EXECUTION_PLAN__FUNCTION_DEFINITION_1__EXTENSION_MANY = signature("native function meta::pure::executionPlan::executionPlan(f:meta::pure::metamodel::function::FunctionDefinition<meta::pure::metamodel::type::Any>[1], extensions:meta::pure::extension::Extension[*]):meta::pure::executionPlan::ExecutionPlan[1];");
    public static final NativeFunctionDefinition EXECUTION_PLAN__FUNCTION_DEFINITION_1__EXECUTION_CONTEXT_1__EXTENSION_MANY = signature("native function meta::pure::executionPlan::executionPlan(f:meta::pure::metamodel::function::FunctionDefinition<meta::pure::metamodel::type::Any>[1], context:meta::pure::runtime::ExecutionContext[1], extensions:meta::pure::extension::Extension[*]):meta::pure::executionPlan::ExecutionPlan[1];");

    // toSQLString: ordinary pure in the real engine (plan-generation
    // internals) — a K-native here: the query lambda lowers through the
    // platform's own pipeline against the mapping argument and renders
    // with the engine-style dialect. mapping/databaseType/extensions type
    // as Any (the from()-convention for execution-context elements).
    public static final NativeFunctionDefinition TO_SQL_STRING__FN_1__MAPPING_1__DATABASE_TYPE_1__EXTENSION_MANY = signature("native function meta::relational::functions::sqlstring::toSQLString(f:meta::pure::metamodel::function::FunctionDefinition<{->meta::pure::metamodel::type::Any[*]}>[1], mapping:meta::pure::mapping::Mapping[1], databaseType:meta::relational::runtime::DatabaseType[1], extensions:meta::pure::extension::Extension[*]):meta::pure::metamodel::type::String[1];");
    // toSQLStringPretty = toSQLString with the pretty Format (engine
    // toSQLString.pure:35/:40) — same K-dispatch; every golden compare
    // strips formatting (sqlRemoveFormatting), so the flat rendering is
    // compare-equal. The 3rd argument is DatabaseType OR Runtime (:40).
    public static final NativeFunctionDefinition TO_SQL_STRING_PRETTY__FN_1__MAPPING_1__DATABASE_TYPE_1__EXTENSION_MANY = signature("native function meta::relational::functions::sqlstring::toSQLStringPretty(f:meta::pure::metamodel::function::FunctionDefinition<{->meta::pure::metamodel::type::Any[*]}>[1], mapping:meta::pure::mapping::Mapping[1], databaseType:meta::relational::runtime::DatabaseType[1], extensions:meta::pure::extension::Extension[*]):meta::pure::metamodel::type::String[1];");
    // toNonExecutableSQLString (toSQLString.pure:83-86): toSQLString with the
    // engine's nonExecutable post-processor installed — the same K-routine,
    // the nonExecutable IR pass applied before the render (batch 81).
    public static final NativeFunctionDefinition TO_NON_EXECUTABLE_SQL_STRING__FN_1__MAPPING_1__DATABASE_TYPE_1__EXTENSION_MANY = signature("native function meta::relational::functions::sqlstring::toNonExecutableSQLString(f:meta::pure::metamodel::function::FunctionDefinition<{->meta::pure::metamodel::type::Any[*]}>[1], mapping:meta::pure::mapping::Mapping[1], databaseType:meta::relational::runtime::DatabaseType[1], extensions:meta::pure::extension::Extension[*]):meta::pure::metamodel::type::String[1];");
    // toSQL (engine toSQLString.pure:46): the SQLResult-producing half of
    // the same doctrine — toSQLStringPretty(f, mapping, runtime, ext) IS
    // toSQL(f, mapping, runtime, ext).toSQLString(connection.type,
    // connection.timeZone, connection.quoteIdentifiers, Format) (:40-44).
    // An opaque HANDLE (the plan handle's twin): the query lambda and
    // mapping ride on it; the qualified property below forces it (batch
    // 75, testViewChainsWithBusinessDate).
    public static final NativeFunctionDefinition TO_SQL__FN_1__MAPPING_1__RUNTIME_1__EXTENSION_MANY = signature("native function meta::relational::functions::sqlstring::toSQL(f:meta::pure::metamodel::function::FunctionDefinition<{->meta::pure::metamodel::type::Any[*]}>[1], mapping:meta::pure::mapping::Mapping[1], runtime:meta::core::runtime::Runtime[1], extensions:meta::pure::extension::Extension[*]):meta::relational::functions::sqlstring::SQLResult[1];");
    // SQLResult.toSQLString(databaseType, dbTimeZone, quoteIdentifiers,
    // format) — the engine's QUALIFIED PROPERTY (toSQLString.pure:151),
    // spelled in its function form (real pure desugars `$r.toSQLString(
    // a, b, c, d)` to toSQLString($r, a, b, c, d)); the same K-routine
    // renders it — the dialect from the DatabaseType argument, the format
    // flat (every golden compare strips formatting).
    // dropAndCreateTableInDb: ordinary pure in the real engine (toDDL.pure
    // walks the Database metamodel to spell DDL) — a K-native here, DDL
    // rendered from the compiled store model (com.legend.setup.Ddl). The
    // database argument types as the store METACLASS, exactly like real
    // pure (audit 17: Any[1] let string literals type-check).
    public static final NativeFunctionDefinition DDL_DROP_SCHEMA_STATEMENT__STRING_1 = signature("native function meta::relational::functions::toDDL::dropSchemaStatement(schema:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition DDL_CREATE_SCHEMA_STATEMENT__STRING_1 = signature("native function meta::relational::functions::toDDL::createSchemaStatement(schema:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition DDL_CREATE_TABLE_STATEMENT__DB_1__STRING_1__STRING_1 = signature("native function meta::relational::functions::toDDL::createTableStatement(database:meta::relational::metamodel::Database[1], schema:meta::pure::metamodel::type::String[1], tableName:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    // engine helperFunctions.pure:198-232 — the RENDER phase's CSV text
    // (F4.2): platform-owned lowerings, the DB constructs the text
    // engine toString.pure:19-24 — the '#TDS' relation text (F4.2c);
    // the RELATION overload also NARROWS toString(Any)'s leak for
    // relation args (overload resolution picks the specific one)
    public static final NativeFunctionDefinition TO_STRING__RELATION = signature("native function meta::pure::functions::relation::toString<T>(rel:meta::pure::metamodel::relation::Relation<T>[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition TO_STRING__RELATION_BOOL = signature("native function meta::pure::functions::relation::toString<T>(rel:meta::pure::metamodel::relation::Relation<T>[1], typesAndMuls:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition TO_CSV__TDS = signature("native function meta::relational::tests::csv::toCSV(t:meta::pure::tds::TabularDataSet[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition TO_CSV__TDS_BOOL = signature("native function meta::relational::tests::csv::toCSV(t:meta::pure::tds::TabularDataSet[1], renderTdsNull:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition TO_CSV__TDS_FMT = signature("native function meta::relational::tests::csv::toCSV(t:meta::pure::tds::TabularDataSet[1], dateTimeFormat:meta::pure::metamodel::type::String[1], dateFormat:meta::pure::metamodel::type::String[1], renderTdsNull:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::String[1];");

    // engine toDDL.pure:34-47 string-generator overloads — platform-owned
    // (the native IS the definition; the corpus bodies walk DbConfig)
    public static final NativeFunctionDefinition DDL_CREATE_TABLE_STATEMENT__DB_1__STRING_1 = signature("native function meta::relational::functions::toDDL::createTableStatement(database:meta::relational::metamodel::Database[1], tableName:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition DDL_DROP_TABLE_STATEMENT__DB_1__STRING_1 = signature("native function meta::relational::functions::toDDL::dropTableStatement(database:meta::relational::metamodel::Database[1], tableName:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition DDL_DROP_TABLE_STATEMENT__DB_1__STRING_1__STRING_1 = signature("native function meta::relational::functions::toDDL::dropTableStatement(database:meta::relational::metamodel::Database[1], schema:meta::pure::metamodel::type::String[1], tableName:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");

    public static final NativeFunctionDefinition DROP_AND_CREATE_TABLE_IN_DB__ANY_1__STRING_1__CONN_1 = signature("native function meta::relational::functions::toDDL::dropAndCreateTableInDb(database:meta::relational::metamodel::Database[1], tableName:meta::pure::metamodel::type::String[1], c:meta::external::store::relational::runtime::DatabaseConnection[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition DROP_AND_CREATE_TABLE_IN_DB__ANY_1__STRING_1__STRING_1__CONN_1 = signature("native function meta::relational::functions::toDDL::dropAndCreateTableInDb(database:meta::relational::metamodel::Database[1], schema:meta::pure::metamodel::type::String[1], tableName:meta::pure::metamodel::type::String[1], c:meta::external::store::relational::runtime::DatabaseConnection[1]):meta::pure::metamodel::type::Boolean[1];");
    // relationalExtension.pure's wrappers (2-arg AND the 3-arg debug
    // variant) are the corpus's OWN pure code — shared module sources in
    // the harness — and inline to the 4-arg native leaf. No natives here
    // (audit 17: a same-signature native would TIE with the corpus's own
    // function the day it compiles).
    public static final NativeFunctionDefinition DROP_AND_CREATE_SCHEMA_IN_DB__STRING_1__CONN_1 = signature("native function meta::relational::functions::toDDL::dropAndCreateSchemaInDb(schema:meta::pure::metamodel::type::String[1], c:meta::external::store::relational::runtime::DatabaseConnection[1]):meta::pure::metamodel::type::Boolean[1];");
    // real essential/io print surface — K-dispatched as NO-OPS: debug
    // output whose ARGUMENTS are never evaluated (they may introspect
    // ResultSets, which never materialize host-side)
    public static final NativeFunctionDefinition PRINT__ANY_M__INTEGER_1 = signature("native function meta::pure::functions::io::print(param:meta::pure::metamodel::type::Any[*], max:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Nil[0];");
    public static final NativeFunctionDefinition PRINT__ANY_M = signature("native function meta::pure::functions::io::print(param:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Nil[0];");
    public static final NativeFunctionDefinition PRINTLN__ANY_M__INTEGER_1 = signature("native function meta::pure::functions::io::println(param:meta::pure::metamodel::type::Any[*], max:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Nil[0];");
    public static final NativeFunctionDefinition PRINTLN__ANY_M = signature("native function meta::pure::functions::io::println(param:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Nil[0];");
    public static final NativeFunctionDefinition DROP_AND_CREATE_SCHEMA_IN_DB__STRING_1__CONN_1__BOOLEAN_1 = signature("native function meta::relational::functions::toDDL::dropAndCreateSchemaInDb(schema:meta::pure::metamodel::type::String[1], c:meta::external::store::relational::runtime::DatabaseConnection[1], debug:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::Boolean[1];");
    /** THE legacyAssocPredicate FQN — producers spell the bare name (the
     * checker resolves), the resolver matches THIS constant (audit 23
     * contract consolidation). */
    public static final String LEGACY_ASSOC_PREDICATE_FQN =
            "meta::legend::lite::legacyAssocPredicate";

    public static final NativeFunctionDefinition LEGACY_ASSOC_PREDICATE__A_1__B_1__RELATION_1__RELATION_1__FUNCTION_1 = signature("native function meta::legend::lite::legacyAssocPredicate<A,B,S,T>(a:A[1], b:B[1], src:meta::pure::metamodel::relation::Relation<S>[1], tgt:meta::pure::metamodel::relation::Relation<T>[1], cond:meta::pure::metamodel::function::Function<{S[1],T[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    /** PROPERTY-SPACE overload (XStore route A): a Pure-set end has no
     * relation at normalize time, so the emission pins the two SETS by id
     * and keeps the condition in property space over the END CLASSES —
     * the resolver substitutes it through the sets' composed bindings. */
    public static final NativeFunctionDefinition LEGACY_ASSOC_PREDICATE__A_1__B_1__STRING_1__STRING_1__FUNCTION_1 = signature("native function meta::legend::lite::legacyAssocPredicate<A,B>(a:A[1], b:B[1], srcSet:meta::pure::metamodel::type::String[1], tgtSet:meta::pure::metamodel::type::String[1], cond:meta::pure::metamodel::function::Function<{A[1],B[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    /** A set-LOCAL (+prop) read inside a property-space XStore condition:
     * locals are not class properties, so {@code $row.local} cannot type —
     * the emission spells {@code legacyLocalProperty($row, 'local')} and
     * the resolver substitutes the set's binding (conform-by-emission). */
    public static final String LEGACY_LOCAL_PROPERTY_FQN =
            "meta::legend::lite::legacyLocalProperty";
    public static final NativeFunctionDefinition LEGACY_LOCAL_PROPERTY__ANY_1__STRING_1 = signature("native function meta::legend::lite::legacyLocalProperty(row:meta::pure::metamodel::type::Any[1], prop:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Any[1];");
    public static final NativeFunctionDefinition LENGTH__STRING_1 = signature("native function meta::pure::functions::string::length(str:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition LESS_THAN_EQUAL__DATE_0_1__DATE_0_1 = signature("native function meta::pure::functions::boolean::lessThanEqual(left:meta::pure::metamodel::type::Date[0..1], right:meta::pure::metamodel::type::Date[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN_EQUAL__DATE_0_1__DATE_1 = signature("native function meta::pure::functions::boolean::lessThanEqual(left:meta::pure::metamodel::type::Date[0..1], right:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN_EQUAL__DATE_1__DATE_0_1 = signature("native function meta::pure::functions::boolean::lessThanEqual(left:meta::pure::metamodel::type::Date[1], right:meta::pure::metamodel::type::Date[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN_EQUAL__DATE_1__DATE_1 = signature("native function meta::pure::functions::boolean::lessThanEqual(left:meta::pure::metamodel::type::Date[1], right:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN_EQUAL__NUMBER_0_1__NUMBER_0_1 = signature("native function meta::pure::functions::boolean::lessThanEqual(left:meta::pure::metamodel::type::Number[0..1], right:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN_EQUAL__NUMBER_0_1__NUMBER_1 = signature("native function meta::pure::functions::boolean::lessThanEqual(left:meta::pure::metamodel::type::Number[0..1], right:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN_EQUAL__NUMBER_1__NUMBER_0_1 = signature("native function meta::pure::functions::boolean::lessThanEqual(left:meta::pure::metamodel::type::Number[1], right:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN_EQUAL__NUMBER_1__NUMBER_1 = signature("native function meta::pure::functions::boolean::lessThanEqual(left:meta::pure::metamodel::type::Number[1], right:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN_EQUAL__STRING_0_1__STRING_0_1 = signature("native function meta::pure::functions::boolean::lessThanEqual(left:meta::pure::metamodel::type::String[0..1], right:meta::pure::metamodel::type::String[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN_EQUAL__STRING_0_1__STRING_1 = signature("native function meta::pure::functions::boolean::lessThanEqual(left:meta::pure::metamodel::type::String[0..1], right:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN_EQUAL__STRING_1__STRING_0_1 = signature("native function meta::pure::functions::boolean::lessThanEqual(left:meta::pure::metamodel::type::String[1], right:meta::pure::metamodel::type::String[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN_EQUAL__STRING_1__STRING_1 = signature("native function meta::pure::functions::boolean::lessThanEqual(left:meta::pure::metamodel::type::String[1], right:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN__DATE_0_1__DATE_0_1 = signature("native function meta::pure::functions::boolean::lessThan(left:meta::pure::metamodel::type::Date[0..1], right:meta::pure::metamodel::type::Date[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN__BOOLEAN_0_1__BOOLEAN_0_1 = signature("native function meta::pure::functions::boolean::lessThan(left:meta::pure::metamodel::type::Boolean[0..1], right:meta::pure::metamodel::type::Boolean[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN_EQUAL__BOOLEAN_0_1__BOOLEAN_0_1 = signature("native function meta::pure::functions::boolean::lessThanEqual(left:meta::pure::metamodel::type::Boolean[0..1], right:meta::pure::metamodel::type::Boolean[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN__BOOLEAN_0_1__BOOLEAN_0_1 = signature("native function meta::pure::functions::boolean::greaterThan(left:meta::pure::metamodel::type::Boolean[0..1], right:meta::pure::metamodel::type::Boolean[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN_EQUAL__BOOLEAN_0_1__BOOLEAN_0_1 = signature("native function meta::pure::functions::boolean::greaterThanEqual(left:meta::pure::metamodel::type::Boolean[0..1], right:meta::pure::metamodel::type::Boolean[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN__DATE_0_1__DATE_1 = signature("native function meta::pure::functions::boolean::lessThan(left:meta::pure::metamodel::type::Date[0..1], right:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN__DATE_1__DATE_0_1 = signature("native function meta::pure::functions::boolean::lessThan(left:meta::pure::metamodel::type::Date[1], right:meta::pure::metamodel::type::Date[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN__DATE_1__DATE_1 = signature("native function meta::pure::functions::boolean::lessThan(left:meta::pure::metamodel::type::Date[1], right:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN__NUMBER_0_1__NUMBER_0_1 = signature("native function meta::pure::functions::boolean::lessThan(left:meta::pure::metamodel::type::Number[0..1], right:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN__NUMBER_0_1__NUMBER_1 = signature("native function meta::pure::functions::boolean::lessThan(left:meta::pure::metamodel::type::Number[0..1], right:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN__NUMBER_1__NUMBER_0_1 = signature("native function meta::pure::functions::boolean::lessThan(left:meta::pure::metamodel::type::Number[1], right:meta::pure::metamodel::type::Number[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN__NUMBER_1__NUMBER_1 = signature("native function meta::pure::functions::boolean::lessThan(left:meta::pure::metamodel::type::Number[1], right:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN__STRING_0_1__STRING_0_1 = signature("native function meta::pure::functions::boolean::lessThan(left:meta::pure::metamodel::type::String[0..1], right:meta::pure::metamodel::type::String[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN__STRING_0_1__STRING_1 = signature("native function meta::pure::functions::boolean::lessThan(left:meta::pure::metamodel::type::String[0..1], right:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN__STRING_1__STRING_0_1 = signature("native function meta::pure::functions::boolean::lessThan(left:meta::pure::metamodel::type::String[1], right:meta::pure::metamodel::type::String[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN__STRING_1__STRING_1 = signature("native function meta::pure::functions::boolean::lessThan(left:meta::pure::metamodel::type::String[1], right:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    // Real legend-pure: letFunction(String[1], T[m]):T[m] (mangled letFunction_String_1__T_m__T_m_) —
    // the multiplicity VARIABLE m is what makes a binding preserve its value's multiplicity through the
    // standard resolve→unify→resolveOutput pipeline (multi-valued let, `let xs = [1,2,3]`). engine-lite
    // flattened m→[1], which broke that and forced a bespoke checker; the mult var restores correctness.
    public static final NativeFunctionDefinition LET_FUNCTION__STRING_1__T_m = signature("native function meta::pure::functions::lang::letFunction<T|m>(left:meta::pure::metamodel::type::String[1], right:T[m]):T[m];");
    public static final NativeFunctionDefinition LEVENSHTEIN_DISTANCE__STRING_1__STRING_1 = signature("native function meta::pure::functions::string::levenshteinDistance(str1:meta::pure::metamodel::type::String[1], str2:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition LIMIT__RELATION_1__INTEGER_1 = signature("native function meta::pure::functions::relation::limit<T>(rel:meta::pure::metamodel::relation::Relation<T>[1], size:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::relation::Relation<T>[1];");
    // DIVERGENT (batch 5): upstream's relation limit takes Integer[1]; the optional
    // count is the legacy TDS limit over TabularDataSet — the TDS-erasure leg
    // declares it under its real signature and this row goes
    public static final NativeFunctionDefinition LIMIT__TDS_1__INTEGER_0_1 = signature("native function meta::pure::tds::limit(tds:meta::pure::tds::TabularDataSet[1], size:meta::pure::metamodel::type::Integer[0..1]):meta::pure::tds::TabularDataSet[1];");
    /** The LEGACY TDS surface's OPTIONAL-size overload (engine tds.pure:
     * 394 — limit(tds, size:Integer[0..1]); an empty size = no limit),
     * registered on the relation carrier's spelling. */
    public static final NativeFunctionDefinition LIMIT__T_MANY__INTEGER_1 = signature("native function meta::pure::functions::collection::limit<T>(set:T[*], count:meta::pure::metamodel::type::Integer[1]):T[*];");
    public static final NativeFunctionDefinition LIST__U_MANY = signature("native function meta::pure::functions::collection::list<U>(vals:U[*]):meta::pure::functions::collection::List<U>[1];");
    public static final NativeFunctionDefinition LOG10__NUMBER_1 = signature("native function meta::pure::functions::math::log10(value:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition LOG__NUMBER_1 = signature("native function meta::pure::functions::math::log(value:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition LPAD__STRING_1__INTEGER_1 = signature("native function meta::pure::functions::string::lpad(str:meta::pure::metamodel::type::String[1], length:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition LPAD__STRING_1__INTEGER_1__STRING_1 = signature("native function meta::pure::functions::string::lpad(str:meta::pure::metamodel::type::String[1], length:meta::pure::metamodel::type::Integer[1], char:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition LTRIM__STRING_1 = signature("native function meta::pure::functions::string::ltrim(str:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    // Real collection/iteration/map.pure:19-26 — the MULTIPLICITY-
    // PRESERVING overload (to-one body over T[m] yields V[m]; the corpus's
    // $cs.connection->cast(...)->map(x|^$x(...)) needs [1]·[1]→[1] so the
    // copy's connection:[1] property conformance holds).
    /** The RELATION map (engine core_functions_relation map.pure:18 —
     * verified against the real checkout): the ROW-lambda overload.
     * Registered at the Row-vs-Relation split: under the G-α erasure
     * the collection overload accidentally served relation sources
     * (bare struct = table = row, one spelling); with the wrapped
     * Relation<schema> table type, relation sources must bind T to the
     * ROW (the bare schema struct) — this signature is how. */
    public static final NativeFunctionDefinition MAP__RELATION_1__FUNCTION_1 = signature("native function meta::pure::functions::relation::map<T,V>(rel:meta::pure::metamodel::relation::Relation<T>[1], f:meta::pure::metamodel::function::Function<{T[1]->V[*]}>[1]):V[*];");
    public static final NativeFunctionDefinition MAP__T_M__FUNCTION_1 = signature("native function meta::pure::functions::collection::map<T,V|m>(value:T[m], func:meta::pure::metamodel::function::Function<{T[1]->V[1]}>[1]):V[m];");
    public static final NativeFunctionDefinition MAP__T_0_1__FUNCTION_1 = signature("native function meta::pure::functions::collection::map<T,V>(value:T[0..1], func:meta::pure::metamodel::function::Function<{T[1]->V[0..1]}>[1]):V[0..1];");
    public static final NativeFunctionDefinition MAP__T_MANY__FUNCTION_1 = signature("native function meta::pure::functions::collection::map<T,V>(value:T[*], func:meta::pure::metamodel::function::Function<{T[1]->V[*]}>[1]):V[*];");
    public static final NativeFunctionDefinition MATCHES__STRING_1__STRING_1 = signature("native function meta::pure::functions::string::matches(string:meta::pure::metamodel::type::String[1], regexp:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition REGEXP_LIKE__2 = signature("native function meta::pure::functions::string::regexpLike(string:meta::pure::metamodel::type::String[1], regexp:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition REGEXP_LIKE__3 = signature("native function meta::pure::functions::string::regexpLike(string:meta::pure::metamodel::type::String[1], regexp:meta::pure::metamodel::type::String[1], regexpParameters:meta::pure::functions::string::RegexpParameter[1..*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition REGEXP_COUNT__2 = signature("native function meta::pure::functions::string::regexpCount(string:meta::pure::metamodel::type::String[1], regexp:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition REGEXP_COUNT__3 = signature("native function meta::pure::functions::string::regexpCount(string:meta::pure::metamodel::type::String[1], regexp:meta::pure::metamodel::type::String[1], regexpParameters:meta::pure::functions::string::RegexpParameter[1..*]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition REGEXP_EXTRACT__3 = signature("native function meta::pure::functions::string::regexpExtract(string:meta::pure::metamodel::type::String[1], regexp:meta::pure::metamodel::type::String[1], extractAll:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::String[*];");
    public static final NativeFunctionDefinition REGEXP_EXTRACT__4 = signature("native function meta::pure::functions::string::regexpExtract(string:meta::pure::metamodel::type::String[1], regexp:meta::pure::metamodel::type::String[1], extractAll:meta::pure::metamodel::type::Boolean[1], groupNumber:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[*];");
    public static final NativeFunctionDefinition REGEXP_EXTRACT__4P = signature("native function meta::pure::functions::string::regexpExtract(string:meta::pure::metamodel::type::String[1], regexp:meta::pure::metamodel::type::String[1], extractAll:meta::pure::metamodel::type::Boolean[1], regexpParameters:meta::pure::functions::string::RegexpParameter[1..*]):meta::pure::metamodel::type::String[*];");
    public static final NativeFunctionDefinition REGEXP_EXTRACT__5 = signature("native function meta::pure::functions::string::regexpExtract(string:meta::pure::metamodel::type::String[1], regexp:meta::pure::metamodel::type::String[1], extractAll:meta::pure::metamodel::type::Boolean[1], groupNumber:meta::pure::metamodel::type::Integer[1], regexpParameters:meta::pure::functions::string::RegexpParameter[1..*]):meta::pure::metamodel::type::String[*];");
    public static final NativeFunctionDefinition REGEXP_INDEX_OF__2 = signature("native function meta::pure::functions::string::regexpIndexOf(string:meta::pure::metamodel::type::String[1], regexp:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition REGEXP_INDEX_OF__3 = signature("native function meta::pure::functions::string::regexpIndexOf(string:meta::pure::metamodel::type::String[1], regexp:meta::pure::metamodel::type::String[1], groupNumber:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition REGEXP_INDEX_OF__3P = signature("native function meta::pure::functions::string::regexpIndexOf(string:meta::pure::metamodel::type::String[1], regexp:meta::pure::metamodel::type::String[1], regexpParameters:meta::pure::functions::string::RegexpParameter[1..*]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition REGEXP_INDEX_OF__4 = signature("native function meta::pure::functions::string::regexpIndexOf(string:meta::pure::metamodel::type::String[1], regexp:meta::pure::metamodel::type::String[1], groupNumber:meta::pure::metamodel::type::Integer[1], regexpParameters:meta::pure::functions::string::RegexpParameter[1..*]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition REGEXP_REPLACE__4 = signature("native function meta::pure::functions::string::regexpReplace(string:meta::pure::metamodel::type::String[1], regexp:meta::pure::metamodel::type::String[1], replacement:meta::pure::metamodel::type::String[1], replaceAll:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition REGEXP_REPLACE__5 = signature("native function meta::pure::functions::string::regexpReplace(string:meta::pure::metamodel::type::String[1], regexp:meta::pure::metamodel::type::String[1], replacement:meta::pure::metamodel::type::String[1], replaceAll:meta::pure::metamodel::type::Boolean[1], regexpParameters:meta::pure::functions::string::RegexpParameter[1..*]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition BIT_NOT__INTEGER_1 = signature("native function meta::pure::functions::math::bitNot(arg:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition Z_SCORE__WINDOW = signature("native function meta::pure::functions::math::zScore<T>(partition:meta::pure::metamodel::relation::Relation<T>[1], window:meta::pure::functions::relation::_Window<T>[1], row:T[1], colToZScore:meta::pure::metamodel::relation::ColSpec<(?:meta::pure::metamodel::type::Number)⊆T>[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition FORMAT_DATE__STRICT_DATE = signature("native function meta::pure::functions::date::formatDate(date:meta::pure::metamodel::type::StrictDate[1], dateFormat:meta::pure::functions::date::StrictDateFormat[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition FORMAT_DATE__DATE_TIME = signature("native function meta::pure::functions::date::formatDate(dateTime:meta::pure::metamodel::type::DateTime[1], dateTimeFormat:meta::pure::functions::date::DateTimeFormat[1]):meta::pure::metamodel::type::String[1];");
    // VERBATIM real pure (platform/pure/essential/lang/flow/match.pure):
    // Nil branch params (bottom — the kernel's FunctionType arm skips them),
    // T[m] = the branch result; MatchChecker REFINES to the statically
    // selected branch's type (sound: a subtype of the signature's T[m]).
    public static final NativeFunctionDefinition MATCH__ANY_MANY__FUNCTION_1_MANY = signature("native function meta::pure::functions::lang::match<T|m,n>(var:meta::pure::metamodel::type::Any[*], functions:meta::pure::metamodel::function::Function<{meta::pure::metamodel::type::Nil[n]->T[m]}>[1..*]):T[m];");
    public static final NativeFunctionDefinition MATCH__ANY_MANY__FUNCTION_1_MANY__P_o = signature("native function meta::pure::functions::lang::match<T,P|m,n,o>(var:meta::pure::metamodel::type::Any[*], functions:meta::pure::metamodel::function::Function<{meta::pure::metamodel::type::Nil[n],P[o]->T[m]}>[1..*], with:P[o]):T[m];");
    public static final NativeFunctionDefinition MAX_BY__ROW_MAPPER_MANY = signature("native function meta::pure::functions::math::maxBy<T>(colRows:meta::pure::functions::math::mathUtility::RowMapper<T, meta::pure::metamodel::type::Number>[*]):T[0..1];");
    public static final NativeFunctionDefinition MAX_BY__T_MANY__NUMBER_MANY = signature("native function meta::pure::functions::math::maxBy<T>(col_to_return:T[*], col_containing_maximum:meta::pure::metamodel::type::Number[*]):T[0..1];");
    public static final NativeFunctionDefinition MAX_BY__T_MANY__NUMBER_MANY__INTEGER_1 = signature("native function meta::pure::functions::math::maxBy<T>(col_to_return:T[*], col_containing_maximum:meta::pure::metamodel::type::Number[*], n:meta::pure::metamodel::type::Integer[1]):T[*];");
    public static final NativeFunctionDefinition MAX__DATE_1__DATE_1 = signature("native function meta::pure::functions::date::max(left:meta::pure::metamodel::type::Date[1], right:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Date[1];");
    public static final NativeFunctionDefinition MAX__DATE_MANY = signature("native function meta::pure::functions::date::max(dates:meta::pure::metamodel::type::Date[*]):meta::pure::metamodel::type::Date[0..1];");
    public static final NativeFunctionDefinition MAX__DATE_TIME_1__DATE_TIME_1 = signature("native function meta::pure::functions::date::max(left:meta::pure::metamodel::type::DateTime[1], right:meta::pure::metamodel::type::DateTime[1]):meta::pure::metamodel::type::DateTime[1];");
    public static final NativeFunctionDefinition MAX__DATE_TIME_MANY = signature("native function meta::pure::functions::date::max(dates:meta::pure::metamodel::type::DateTime[*]):meta::pure::metamodel::type::DateTime[0..1];");
    public static final NativeFunctionDefinition MAX__FLOAT_1__FLOAT_1 = signature("native function meta::pure::functions::math::max(left:meta::pure::metamodel::type::Float[1], right:meta::pure::metamodel::type::Float[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition MAX__FLOAT_MANY = signature("native function meta::pure::functions::math::max(floats:meta::pure::metamodel::type::Float[*]):meta::pure::metamodel::type::Float[0..1];");
    public static final NativeFunctionDefinition MAX__FLOAT_1_MANY = signature("native function meta::pure::functions::math::max(floats:meta::pure::metamodel::type::Float[1..*]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition MAX__INTEGER_1__INTEGER_1 = signature("native function meta::pure::functions::math::max(left:meta::pure::metamodel::type::Integer[1], right:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition MAX__INTEGER_MANY = signature("native function meta::pure::functions::math::max(ints:meta::pure::metamodel::type::Integer[*]):meta::pure::metamodel::type::Integer[0..1];");
    public static final NativeFunctionDefinition MAX__INTEGER_1_MANY = signature("native function meta::pure::functions::math::max(ints:meta::pure::metamodel::type::Integer[1..*]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition MAX__NUMBER_1__NUMBER_1 = signature("native function meta::pure::functions::math::max(left:meta::pure::metamodel::type::Number[1], right:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Number[1];");
    public static final NativeFunctionDefinition MAX__NUMBER_MANY = signature("native function meta::pure::functions::math::max(numbers:meta::pure::metamodel::type::Number[*]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition MAX__NUMBER_1_MANY = signature("native function meta::pure::functions::math::max(numbers:meta::pure::metamodel::type::Number[1..*]):meta::pure::metamodel::type::Number[1];");
    public static final NativeFunctionDefinition MAX__STRICT_DATE_1__STRICT_DATE_1 = signature("native function meta::pure::functions::date::max(left:meta::pure::metamodel::type::StrictDate[1], right:meta::pure::metamodel::type::StrictDate[1]):meta::pure::metamodel::type::StrictDate[1];");
    public static final NativeFunctionDefinition MAX__STRICT_DATE_MANY = signature("native function meta::pure::functions::date::max(dates:meta::pure::metamodel::type::StrictDate[*]):meta::pure::metamodel::type::StrictDate[0..1];");
    public static final NativeFunctionDefinition MEAN__NUMBER_MANY = signature("native function meta::pure::functions::math::mean(numbers:meta::pure::metamodel::type::Number[*]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition MEDIAN__NUMBER_MANY = signature("native function meta::pure::functions::math::median(numbers:meta::pure::metamodel::type::Number[*]):meta::pure::metamodel::type::Float[1];");   // engine median.pure:17+:26 — BOTH overloads return Float[1]; Number[1] was a mis-transcription F5.3-B caught when the header overlay stopped concealing it
    public static final NativeFunctionDefinition MINUTE__DATE_1 = signature("native function meta::pure::functions::date::minute(d:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition MIN_BY__ROW_MAPPER_MANY = signature("native function meta::pure::functions::math::minBy<T>(colRows:meta::pure::functions::math::mathUtility::RowMapper<T, meta::pure::metamodel::type::Number>[*]):T[0..1];");
    public static final NativeFunctionDefinition MIN_BY__T_MANY__NUMBER_MANY = signature("native function meta::pure::functions::math::minBy<T>(col_to_return:T[*], col_containing_minimum:meta::pure::metamodel::type::Number[*]):T[0..1];");
    public static final NativeFunctionDefinition MIN_BY__T_MANY__NUMBER_MANY__INTEGER_1 = signature("native function meta::pure::functions::math::minBy<T>(col_to_return:T[*], col_containing_minimum:meta::pure::metamodel::type::Number[*], n:meta::pure::metamodel::type::Integer[1]):T[*];");
    public static final NativeFunctionDefinition MIN__DATE_1__DATE_1 = signature("native function meta::pure::functions::date::min(left:meta::pure::metamodel::type::Date[1], right:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Date[1];");
    public static final NativeFunctionDefinition MIN__DATE_MANY = signature("native function meta::pure::functions::date::min(dates:meta::pure::metamodel::type::Date[*]):meta::pure::metamodel::type::Date[0..1];");
    public static final NativeFunctionDefinition MIN__DATE_TIME_1__DATE_TIME_1 = signature("native function meta::pure::functions::date::min(left:meta::pure::metamodel::type::DateTime[1], right:meta::pure::metamodel::type::DateTime[1]):meta::pure::metamodel::type::DateTime[1];");
    public static final NativeFunctionDefinition MIN__DATE_TIME_MANY = signature("native function meta::pure::functions::date::min(dates:meta::pure::metamodel::type::DateTime[*]):meta::pure::metamodel::type::DateTime[0..1];");
    public static final NativeFunctionDefinition MIN__FLOAT_1__FLOAT_1 = signature("native function meta::pure::functions::math::min(left:meta::pure::metamodel::type::Float[1], right:meta::pure::metamodel::type::Float[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition MIN__FLOAT_MANY = signature("native function meta::pure::functions::math::min(floats:meta::pure::metamodel::type::Float[*]):meta::pure::metamodel::type::Float[0..1];");
    public static final NativeFunctionDefinition MIN__FLOAT_1_MANY = signature("native function meta::pure::functions::math::min(floats:meta::pure::metamodel::type::Float[1..*]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition MIN__INTEGER_1__INTEGER_1 = signature("native function meta::pure::functions::math::min(left:meta::pure::metamodel::type::Integer[1], right:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition MIN__INTEGER_MANY = signature("native function meta::pure::functions::math::min(ints:meta::pure::metamodel::type::Integer[*]):meta::pure::metamodel::type::Integer[0..1];");
    public static final NativeFunctionDefinition MIN__INTEGER_1_MANY = signature("native function meta::pure::functions::math::min(ints:meta::pure::metamodel::type::Integer[1..*]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition MIN__NUMBER_1__NUMBER_1 = signature("native function meta::pure::functions::math::min(left:meta::pure::metamodel::type::Number[1], right:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Number[1];");
    public static final NativeFunctionDefinition MIN__NUMBER_MANY = signature("native function meta::pure::functions::math::min(numbers:meta::pure::metamodel::type::Number[*]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition MIN__NUMBER_1_MANY = signature("native function meta::pure::functions::math::min(numbers:meta::pure::metamodel::type::Number[1..*]):meta::pure::metamodel::type::Number[1];");
    public static final NativeFunctionDefinition MIN__STRICT_DATE_1__STRICT_DATE_1 = signature("native function meta::pure::functions::date::min(left:meta::pure::metamodel::type::StrictDate[1], right:meta::pure::metamodel::type::StrictDate[1]):meta::pure::metamodel::type::StrictDate[1];");
    public static final NativeFunctionDefinition MIN__STRICT_DATE_MANY = signature("native function meta::pure::functions::date::min(dates:meta::pure::metamodel::type::StrictDate[*]):meta::pure::metamodel::type::StrictDate[0..1];");
    // mode: REAL pure has CONCRETE numeric overloads, result [1] (core_functions_standard/math/aggregator/mode.pure).
    public static final NativeFunctionDefinition MODE__INTEGER_MANY = signature("native function meta::pure::functions::math::mode(numbers:meta::pure::metamodel::type::Integer[*]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition MODE__FLOAT_MANY = signature("native function meta::pure::functions::math::mode(numbers:meta::pure::metamodel::type::Float[*]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition MODE__NUMBER_MANY = signature("native function meta::pure::functions::math::mode(numbers:meta::pure::metamodel::type::Number[*]):meta::pure::metamodel::type::Number[1];");
    public static final NativeFunctionDefinition MOD__INTEGER_1__INTEGER_1 = signature("native function meta::pure::functions::math::mod(dividend:meta::pure::metamodel::type::Integer[1], divisor:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition MONTH_NUMBER__DATE_1 = signature("native function meta::pure::functions::date::monthNumber(d:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition MONTH__DATE_1 = signature("native function meta::pure::functions::date::month(d:meta::pure::metamodel::type::Date[1]):meta::pure::functions::date::Month[1];");
    public static final NativeFunctionDefinition NEW_TDS_RELATION_ACCESSOR__TDS_1 = signature("native function meta::pure::metamodel::relation::newTDSRelationAccessor<T>(tds:meta::pure::metamodel::relation::TDS<T>[1]):meta::pure::metamodel::relation::TDSRelationAccessor<T>[1];");
    public static final NativeFunctionDefinition NOT_EQUAL_ANSI__ANY_1__ANY_1 = signature("native function meta::legend::lite::notEqualAnsi(left:meta::pure::metamodel::type::Any[1], right:meta::pure::metamodel::type::Any[1]):meta::pure::metamodel::type::Boolean[1];");
    // Any-typed ordering shims (ledger cluster 18 — DynaFunc join/filter
    // conditions; the engine leaves these operands untyped).
    // The lite dyna comparisons are the RELATIONAL lane's vocabulary:
    // SQL comparison over possibly-NULL columns null-propagates, so the
    // operands are [0..1] — mirroring real pure's own [0..1] inequality
    // overload families (legend-pure inequality/*.pure), which is what
    // the strict kernel (multiplicity audit slice 2) now demands.
    public static final NativeFunctionDefinition LESS_THAN_ANY__ANY_1__ANY_1 = signature("native function meta::legend::lite::lessThan(left:meta::pure::metamodel::type::Any[0..1], right:meta::pure::metamodel::type::Any[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN_EQUAL_ANY__ANY_1__ANY_1 = signature("native function meta::legend::lite::lessThanEqual(left:meta::pure::metamodel::type::Any[0..1], right:meta::pure::metamodel::type::Any[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN_ANY__ANY_1__ANY_1 = signature("native function meta::legend::lite::greaterThan(left:meta::pure::metamodel::type::Any[0..1], right:meta::pure::metamodel::type::Any[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN_EQUAL_ANY__ANY_1__ANY_1 = signature("native function meta::legend::lite::greaterThanEqual(left:meta::pure::metamodel::type::Any[0..1], right:meta::pure::metamodel::type::Any[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition NOT__BOOLEAN_1 = signature("native function meta::pure::functions::boolean::not(first:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition NOW = signature("native function meta::pure::functions::date::now():meta::pure::metamodel::type::DateTime[1];");
    public static final NativeFunctionDefinition NTH__RELATION_1__WINDOW_1__T_1__INTEGER_1 = signature("native function meta::pure::functions::relation::nth<T>(w:meta::pure::metamodel::relation::Relation<T>[1], f:meta::pure::functions::relation::_Window<T>[1], r:T[1], offset:meta::pure::metamodel::type::Integer[1]):T[0..1];");
    public static final NativeFunctionDefinition NTILE__RELATION_1__T_1__INTEGER_1 = signature("native function meta::pure::functions::relation::ntile<T>(rel:meta::pure::metamodel::relation::Relation<T>[1], row:T[1], tileCount:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition OBJECT_REFERENCE_IN__ANY_1__STRING_MANY = signature("native function meta::pure::functions::collection::objectReferenceIn(value:meta::pure::metamodel::type::Any[1], collection:meta::pure::metamodel::type::String[*]):meta::pure::metamodel::type::Boolean[1];");
    // The engine's store-object-reference GENERATORS (core/legend/objectReference/
    // objectReference.pure:20-28): a JSON-array string of ASOR references, one per
    // pk map. On this platform the value is never materialized — objectReferenceIn's
    // resolver arm reads the spelled pk maps straight off the typed call (batch 72b).
    public static final NativeFunctionDefinition GENERATE_OBJECT_REFERENCES__6 = signature("native function meta::alloy::objectReference::generateObjectReferences(clientVersion:meta::pure::metamodel::type::String[1], pathToMappingElement:meta::pure::metamodel::type::String[1], rootSetId:meta::pure::metamodel::type::String[1], pathToRuntimeFunction:meta::pure::metamodel::type::String[1], pkMaps:meta::pure::functions::collection::Map<meta::pure::metamodel::type::String, meta::pure::metamodel::type::Any>[*], extensions:meta::pure::extension::Extension[*]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition GENERATE_OBJECT_REFERENCES_FOR_GIVEN_SET_ID__7 = signature("native function meta::alloy::objectReference::generateObjectReferencesForGivenSetId(clientVersion:meta::pure::metamodel::type::String[1], pathToMappingElement:meta::pure::metamodel::type::String[1], rootSetId:meta::pure::metamodel::type::String[1], setId:meta::pure::metamodel::type::String[1], pathToRuntimeFunction:meta::pure::metamodel::type::String[1], pkMaps:meta::pure::functions::collection::Map<meta::pure::metamodel::type::String, meta::pure::metamodel::type::Any>[*], extensions:meta::pure::extension::Extension[*]):meta::pure::metamodel::type::String[1];");
    // The engine's reference DECODE (core_relational/legend/objectReference/objectReference.pure:
    // decodeObjectReferencesAndGetPkMap): {"pathToMapping","pkMap":{col:v},"setId"} per reference,
    // pk$_i keys resolved to the set's pk column names. Rewritten by the resolver
    // (ObjectReferenceDecode) to the lite reader over the frame's mapping facts.
    public static final NativeFunctionDefinition DECODE_OBJECT_REFERENCES__3 = signature("native function meta::alloy::objectReference::decodeObjectReferencesAndGetPkMap(clientVersion:meta::pure::metamodel::type::String[1], encodedObjectReferences:meta::pure::metamodel::type::String[1], extensions:meta::pure::extension::Extension[*]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition ASOR_PK_VALUE__STRING_1__INTEGER_1 = signature("native function meta::legend::lite::asorPkValue(ref:meta::pure::metamodel::type::String[1], index:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Any[1];");
    public static final NativeFunctionDefinition ASOR_DECODE_PK_MAP__STRING_1__STRING_1 = signature("native function meta::legend::lite::asorDecodePkMap(ref:meta::pure::metamodel::type::String[1], pkNames:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition OR__BOOLEAN_1__BOOLEAN_1 = signature("native function meta::pure::functions::boolean::or(first:meta::pure::metamodel::type::Boolean[1], second:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition OR__BOOLEAN_MANY = signature("native function meta::pure::functions::collection::or(vals:meta::pure::metamodel::type::Boolean[*]):meta::pure::metamodel::type::Boolean[1];");
    // otherwise (generic class-level structural merge): takes a partial
    // instance and a fallback instance of the same class and returns a
    // complete instance — partial's set fields win, fallback fills the
    // rest (docs/MAPPING_CLEAN_SHEET.md §4.3). Emitted by MappingNormalizer
    // for OtherwiseEmbedded PMs as otherwise(^Inner(<inline subs>),
    // $row.<slot>) where the fallback slot is a legacyNavigate'd
    // instance. partial is always constructed (T[1]); the fallback slot
    // may be optional (T[0..1]); the merge yields a complete T[1].
    public static final NativeFunctionDefinition OTHERWISE__T_1__T_0_1 = signature("native function meta::legend::lite::otherwise<T>(partial:T[1], fallback:T[0..1]):T[1];");
    public static final NativeFunctionDefinition OVER__COL_SPEC_1 = signature("native function meta::pure::functions::relation::over<T>(cols:meta::pure::metamodel::relation::ColSpec<(?:?)⊆T>[1]):meta::pure::functions::relation::_Window<T>[1];");
    public static final NativeFunctionDefinition OVER__COL_SPEC_1__SORT_INFO_MANY = signature("native function meta::pure::functions::relation::over<T>(cols:meta::pure::metamodel::relation::ColSpec<(?:?)⊆T>[1], sortInfo:meta::pure::functions::relation::SortInfo<(?:?)⊆T>[*]):meta::pure::functions::relation::_Window<T>[1];");
    public static final NativeFunctionDefinition OVER__COL_SPEC_1__SORT_INFO_1__RANGE_1 = signature("native function meta::pure::functions::relation::over<T>(cols:meta::pure::metamodel::relation::ColSpec<(?:?)⊆T>[1], sortInfo:meta::pure::functions::relation::SortInfo<(?:?)⊆T>[1], range:meta::pure::functions::relation::_Range[1]):meta::pure::functions::relation::_Window<T>[1];");
    public static final NativeFunctionDefinition OVER__COL_SPEC_1__SORT_INFO_MANY__ROWS_1 = signature("native function meta::pure::functions::relation::over<T>(cols:meta::pure::metamodel::relation::ColSpec<(?:?)⊆T>[1], sortInfo:meta::pure::functions::relation::SortInfo<(?:?)⊆T>[*], rows:meta::pure::functions::relation::Rows[1]):meta::pure::functions::relation::_Window<T>[1];");
    public static final NativeFunctionDefinition OVER__COL_SPEC_ARRAY_1 = signature("native function meta::pure::functions::relation::over<T>(cols:meta::pure::metamodel::relation::ColSpecArray<(?:?)⊆T>[1]):meta::pure::functions::relation::_Window<T>[1];");
    public static final NativeFunctionDefinition OVER__COL_SPEC_ARRAY_1__SORT_INFO_MANY = signature("native function meta::pure::functions::relation::over<T>(cols:meta::pure::metamodel::relation::ColSpecArray<(?:?)⊆T>[1], sortInfo:meta::pure::functions::relation::SortInfo<(?:?)⊆T>[*]):meta::pure::functions::relation::_Window<T>[1];");
    public static final NativeFunctionDefinition OVER__SORT_INFO_MANY = signature("native function meta::pure::functions::relation::over<T>(sortInfo:meta::pure::functions::relation::SortInfo<(?:?)⊆T>[*]):meta::pure::functions::relation::_Window<T>[1];");
    public static final NativeFunctionDefinition OVER__SORT_INFO_1__RANGE_1 = signature("native function meta::pure::functions::relation::over<T>(sortInfo:meta::pure::functions::relation::SortInfo<(?:?)⊆T>[1], range:meta::pure::functions::relation::_Range[1]):meta::pure::functions::relation::_Window<T>[1];");
    public static final NativeFunctionDefinition OVER__SORT_INFO_1__RANGE_INTERVAL_1 = signature("native function meta::pure::functions::relation::over<T>(sortInfo:meta::pure::functions::relation::SortInfo<(?:?)⊆T>[1], rangeInterval:meta::pure::functions::relation::_RangeInterval[1]):meta::pure::functions::relation::_Window<T>[1];");
    public static final NativeFunctionDefinition OVER__COL_SPEC_1__SORT_INFO_1__RANGE_INTERVAL_1 = signature("native function meta::pure::functions::relation::over<T>(cols:meta::pure::metamodel::relation::ColSpec<(?:?)⊆T>[1], sortInfo:meta::pure::functions::relation::SortInfo<(?:?)⊆T>[1], rangeInterval:meta::pure::functions::relation::_RangeInterval[1]):meta::pure::functions::relation::_Window<T>[1];");
    public static final NativeFunctionDefinition MAX_GENERIC__X_MANY = signature("native function meta::pure::functions::collection::max<X>(values:X[*]):X[0..1];");
    public static final NativeFunctionDefinition MAX_GENERIC__X_1_MANY = signature("native function meta::pure::functions::collection::max<X>(values:X[1..*]):X[1];");
    public static final NativeFunctionDefinition MIN_GENERIC__X_MANY = signature("native function meta::pure::functions::collection::min<X>(values:X[*]):X[0..1];");
    public static final NativeFunctionDefinition MIN_GENERIC__X_1_MANY = signature("native function meta::pure::functions::collection::min<X>(values:X[1..*]):X[1];");
    public static final NativeFunctionDefinition MAX_CMP__T_1_MANY = signature("native function meta::pure::functions::collection::max<T>(col:T[1..*], comp:meta::pure::metamodel::function::Function<{T[1],T[1]->meta::pure::metamodel::type::Integer[1]}>[1]):T[1];");
    public static final NativeFunctionDefinition MIN_CMP__T_1_MANY = signature("native function meta::pure::functions::collection::min<T>(col:T[1..*], comp:meta::pure::metamodel::function::Function<{T[1],T[1]->meta::pure::metamodel::type::Integer[1]}>[1]):T[1];");
    public static final NativeFunctionDefinition PAIR__U_1__V_1 = signature("native function meta::pure::functions::collection::pair<U,V>(first:U[1], second:V[1]):meta::pure::functions::collection::Pair<U, V>[1];");
    public static final NativeFunctionDefinition NEW_MAP__PAIRS = signature("native function meta::pure::functions::collection::newMap<U,V>(pairs:meta::pure::functions::collection::Pair<U, V>[*]):meta::pure::functions::collection::Map<U, V>[1];");
    // engine core collection.pure:145 verbatim (a Pure body there; ONE lowering
    // rule here — batch 54: toPostgresModel's `$s->defaultIfEmpty(SortDirection.ASC)`)
    public static final NativeFunctionDefinition DEFAULT_IF_EMPTY__T_MANY__T_ONEMANY = signature("native function meta::pure::functions::collection::defaultIfEmpty<T>(collection:T[*], default:T[1..*]):T[1..*];");
    // legend-pure lang/creation/dynamicNew.pure:24-25 verbatim (batch 54:
    // toPostgresModel's convertJoinTreeNode builds Join nodes from KeyValues;
    // over spelled keys the unroll folds it to the instance literal)
    public static final NativeFunctionDefinition DYNAMIC_NEW__CLASS_1__KEYVALUE_MANY = signature("native function meta::pure::functions::lang::dynamicNew(class:meta::pure::metamodel::type::Class<meta::pure::metamodel::type::Any>[1], keyExpressions:meta::pure::functions::lang::KeyValue[*]):meta::pure::metamodel::type::Any[1];");
    public static final NativeFunctionDefinition DYNAMIC_NEW__GENERICTYPE_1__KEYVALUE_MANY = signature("native function meta::pure::functions::lang::dynamicNew(genericType:meta::pure::metamodel::type::generics::GenericType[1], keyExpressions:meta::pure::functions::lang::KeyValue[*]):meta::pure::metamodel::type::Any[1];");
    // legend-pure boolean/isTrue.pure:15 verbatim (a Pure body there; ONE rule)
    public static final NativeFunctionDefinition IS_TRUE__BOOLEAN_01 = signature("native function meta::pure::functions::boolean::isTrue(value:meta::pure::metamodel::type::Boolean[0..1]):meta::pure::metamodel::type::Boolean[1];");
    // legend-pure collection/map/keyValues.pure:17 verbatim (batch 54)
    public static final NativeFunctionDefinition KEY_VALUES__MAP_1 = signature("native function meta::pure::functions::collection::keyValues<U,V>(m:meta::pure::functions::collection::Map<U, V>[1]):meta::pure::functions::collection::Pair<U, V>[*];");
    public static final NativeFunctionDefinition MAP_GET__MAP_1__U_1 = signature("native function meta::pure::functions::collection::get<U,V>(m:meta::pure::functions::collection::Map<U, V>[1], key:U[1]):V[0..1];");
    public static final NativeFunctionDefinition MAP_PUT__MAP_1__U_1__V_1 = signature("native function meta::pure::functions::collection::put<U,V>(m:meta::pure::functions::collection::Map<U, V>[1], key:U[1], value:V[1]):meta::pure::functions::collection::Map<U, V>[1];");
    public static final NativeFunctionDefinition MAP_PUT_ALL__MAP_1__PAIRS = signature("native function meta::pure::functions::collection::putAll<U,V>(m:meta::pure::functions::collection::Map<U, V>[1], pairs:meta::pure::functions::collection::Pair<U, V>[*]):meta::pure::functions::collection::Map<U, V>[1];");
    public static final NativeFunctionDefinition MAP_PUT_ALL__MAP_1__MAP_1 = signature("native function meta::pure::functions::collection::putAll<U,V>(m:meta::pure::functions::collection::Map<U, V>[1], o:meta::pure::functions::collection::Map<U, V>[1]):meta::pure::functions::collection::Map<U, V>[1];");
    public static final NativeFunctionDefinition MAP_KEYS__MAP_1 = signature("native function meta::pure::functions::collection::keys<U,V>(m:meta::pure::functions::collection::Map<U, V>[1]):U[*];");
    public static final NativeFunctionDefinition MAP_VALUES__MAP_1 = signature("native function meta::pure::functions::collection::values<U,V>(m:meta::pure::functions::collection::Map<U, V>[1]):V[*];");
    public static final NativeFunctionDefinition PARSE_BOOLEAN__STRING_1 = signature("native function meta::pure::functions::string::parseBoolean(string:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition PARSE_DATE__STRING_1 = signature("native function meta::pure::functions::string::parseDate(string:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Date[1];");
    public static final NativeFunctionDefinition PARSE_DECIMAL__STRING_1 = signature("native function meta::pure::functions::string::parseDecimal(string:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Decimal[1];");
    public static final NativeFunctionDefinition PARSE_DECIMAL__STRING_1__INTEGER_1__INTEGER_1 = signature("native function meta::pure::functions::string::parseDecimal(string:meta::pure::metamodel::type::String[1], precision:meta::pure::metamodel::type::Integer[1], scale:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Decimal[1];");
    public static final NativeFunctionDefinition PARSE_FLOAT__STRING_1 = signature("native function meta::pure::functions::string::parseFloat(string:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition PARSE_INTEGER__STRING_1 = signature("native function meta::pure::functions::string::parseInteger(string:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition PERCENTILE__NUMBER_MANY__FLOAT_1 = signature("native function meta::pure::functions::math::percentile(numbers:meta::pure::metamodel::type::Number[*], percentile:meta::pure::metamodel::type::Float[1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition PERCENTILE__NUMBER_MANY__FLOAT_1__BOOLEAN_1__BOOLEAN_1 = signature("native function meta::pure::functions::math::percentile(numbers:meta::pure::metamodel::type::Number[*], percentile:meta::pure::metamodel::type::Float[1], ascending:meta::pure::metamodel::type::Boolean[1], continuous:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::Number[0..1];");
    public static final NativeFunctionDefinition PERCENT_RANK__RELATION_1__WINDOW_1__T_1 = signature("native function meta::pure::functions::relation::percentRank<T>(rel:meta::pure::metamodel::relation::Relation<T>[1], w:meta::pure::functions::relation::_Window<T>[1], row:T[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition PI = signature("native function meta::pure::functions::math::pi():meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition RANDOM = signature("native function meta::pure::functions::math::random():meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition PIVOT__RELATION_1__COL_SPEC_1__AGG_COL_SPEC_1 = signature("native function meta::pure::functions::relation::pivot<T,Z,K,V,R>(r:meta::pure::metamodel::relation::Relation<T>[1], cols:meta::pure::metamodel::relation::ColSpec<Z⊆T>[1], agg:meta::pure::metamodel::relation::AggColSpec<{T[1]->K[0..1]}, {K[*]->V[0..1]}, R>[1]):meta::pure::metamodel::relation::Relation<meta::pure::metamodel::type::Any>[1];");
    public static final NativeFunctionDefinition PIVOT__RELATION_1__COL_SPEC_1__AGG_COL_SPEC_ARRAY_1 = signature("native function meta::pure::functions::relation::pivot<T,Z,K,V,R>(r:meta::pure::metamodel::relation::Relation<T>[1], cols:meta::pure::metamodel::relation::ColSpec<Z⊆T>[1], agg:meta::pure::metamodel::relation::AggColSpecArray<{T[1]->K[0..1]}, {K[*]->V[0..1]}, R>[1]):meta::pure::metamodel::relation::Relation<meta::pure::metamodel::type::Any>[1];");
    public static final NativeFunctionDefinition PIVOT__RELATION_1__COL_SPEC_1__ANY_1_MANY__AGG_COL_SPEC_1 = signature("native function meta::pure::functions::relation::pivot<T,Z,K,V,R>(r:meta::pure::metamodel::relation::Relation<T>[1], cols:meta::pure::metamodel::relation::ColSpec<Z⊆T>[1], values:meta::pure::metamodel::type::Any[1..*], agg:meta::pure::metamodel::relation::AggColSpec<{T[1]->K[0..1]}, {K[*]->V[0..1]}, R>[1]):meta::pure::metamodel::relation::Relation<meta::pure::metamodel::type::Any>[1];");
    public static final NativeFunctionDefinition PIVOT__RELATION_1__COL_SPEC_ARRAY_1__AGG_COL_SPEC_1 = signature("native function meta::pure::functions::relation::pivot<T,Z,K,V,R>(r:meta::pure::metamodel::relation::Relation<T>[1], cols:meta::pure::metamodel::relation::ColSpecArray<Z⊆T>[1], agg:meta::pure::metamodel::relation::AggColSpec<{T[1]->K[0..1]}, {K[*]->V[0..1]}, R>[1]):meta::pure::metamodel::relation::Relation<meta::pure::metamodel::type::Any>[1];");
    public static final NativeFunctionDefinition PIVOT__RELATION_1__COL_SPEC_ARRAY_1__AGG_COL_SPEC_ARRAY_1 = signature("native function meta::pure::functions::relation::pivot<T,Z,K,V,R>(r:meta::pure::metamodel::relation::Relation<T>[1], cols:meta::pure::metamodel::relation::ColSpecArray<Z⊆T>[1], agg:meta::pure::metamodel::relation::AggColSpecArray<{T[1]->K[0..1]}, {K[*]->V[0..1]}, R>[1]):meta::pure::metamodel::relation::Relation<meta::pure::metamodel::type::Any>[1];");
    public static final NativeFunctionDefinition POW__NUMBER_1__NUMBER_1 = signature("native function meta::pure::functions::math::pow(base:meta::pure::metamodel::type::Number[1], exponent:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Number[1];");
    public static final NativeFunctionDefinition PROJECT__C_MANY__FUNC_COL_SPEC_ARRAY_1 = signature("native function meta::pure::functions::relation::project<C,T>(cl:C[*], x:meta::pure::metamodel::relation::FuncColSpecArray<{C[1]->meta::pure::metamodel::type::Any[*]}, T>[1]):meta::pure::metamodel::relation::Relation<T>[1];");
    // real tds.pure spells getString as a TDSRow qualified property
    // ({$this.get($colName)->cast(@String)}:String[1]) — registered as the
    // 2-arg native the dot-call dispatch resolves; the tdsContains
    // cross-operation rewrite substitutes it to a column/outer read
    // real platform assertEqWithinTolerance.pure:17 — numeric tolerance
    // assert; compiles inside collection lambdas (forAll), so it needs a
    // catalog entry (the harness's statement-level arm serves top-level
    // spellings only)
    // assert (REAL essential/asserts/assert.pure): TRUE or raises — in
    // VALUE position (inside a map lambda) it lowers to CASE WHEN cond
    // THEN TRUE ELSE error(...) END; top-level asserts stay the harness's
    // assertion vocabulary.
    public static final NativeFunctionDefinition ASSERT__BOOLEAN_1 = signature("native function meta::pure::functions::asserts::assert(condition:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT__BOOLEAN_1__STRING_1 = signature("native function meta::pure::functions::asserts::assert(condition:meta::pure::metamodel::type::Boolean[1], message:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    // real essential/tests/assert.pure:17 — the message-LAMBDA form (135
    // corpus call sites)
    public static final NativeFunctionDefinition ASSERT__BOOLEAN_1__FN_1 = signature("native function meta::pure::functions::asserts::assert(condition:meta::pure::metamodel::type::Boolean[1], messageFunction:meta::pure::metamodel::function::Function<{->meta::pure::metamodel::type::String[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    // Real essential/tests/fail.pure:17/:22 — always-throwing asserts;
    // host evaluation stays loud-unknown, SQL lowering walls (a fail in
    // a reachable branch is typed at the branch value's type — bottom
    // spirit; see IfChecker.thunkBody)
    public static final NativeFunctionDefinition FAIL = signature("native function meta::pure::functions::asserts::fail():meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition FAIL__STRING_1 = signature("native function meta::pure::functions::asserts::fail(message:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    // toRepresentation (REAL essential/string/toString/toRepresentation.pure)
    // — the pure-source spelling of a value. A PLATFORM NATIVE (Phase 4:
    // the pure body is m3-reflective — match over PackageableElement/
    // elementToPath — and cannot compile in our model; PureAsserts.repr
    // is the host owner, the Scalars rule the SQL owner). Platform-owned:
    // parsed/corpus pure definitions suppress.
    // chunk (REAL core_functions_unclassified string/split/chunk.pure:
    // declared native there, called by the relation suite): fixed-size
    // string chunking — SQL owner is the regexp engine.
    public static final NativeFunctionDefinition CHUNK__STRING_1__INTEGER_1 = signature("native function meta::pure::functions::string::chunk(source:meta::pure::metamodel::type::String[1], val:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[*];");

    public static final NativeFunctionDefinition TO_REPRESENTATION__ANY_1 = signature("native function meta::pure::functions::string::toRepresentation(any:meta::pure::metamodel::type::Any[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition ASSERT_EQ_WITHIN_TOLERANCE__NUMBER_1__NUMBER_1__NUMBER_1 = signature("native function meta::pure::functions::asserts::assertEqWithinTolerance(expected:meta::pure::metamodel::type::Number[1], actual:meta::pure::metamodel::type::Number[1], delta:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Boolean[1];");
    // assertError (REAL essential/tests/assertError.pure:21/:30 — the
    // message forms; the matcher-lambda native at :18 is PCT.platformOnly
    // and needs a SourceInformation VALUE our model does not carry, so
    // the message forms ARE the platform natives). PLATFORM natives
    // (Phase 4): run f in the database, the K-orchestrator catches the
    // database error and adjudicates message + line/column against the
    // error's embedded source-info channel — the interpreted
    // AssertError.java contract. Platform-owned: the parsed pure bodies
    // (which call the matcher native) suppress.
    public static final NativeFunctionDefinition ASSERT_ERROR__FN_1__STRING_1 = signature("native function meta::pure::functions::asserts::assertError(f:meta::pure::metamodel::function::Function<{->meta::pure::metamodel::type::Any[*]}>[1], message:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_ERROR__FN_1__STRING_1__INTEGER_01__INTEGER_01 = signature("native function meta::pure::functions::asserts::assertError(f:meta::pure::metamodel::function::Function<{->meta::pure::metamodel::type::Any[*]}>[1], message:meta::pure::metamodel::type::String[1], line:meta::pure::metamodel::type::Integer[0..1], column:meta::pure::metamodel::type::Integer[0..1]):meta::pure::metamodel::type::Boolean[1];");

    // assertInstanceOf (REAL essential/tests/assertInstanceOf.pure:17/:22,
    // signatures verbatim): PLATFORM natives on the assertError pattern —
    // the parsed pure body needs elementToPath (m3 reflection, unportable),
    // so the K-arm adjudicates the RUNTIME carrier kind against the named
    // type host-side (PureAsserts.assertInstanceOf, the m3 value lattice).
    // Platform-owned: the parsed bodies suppress; a value-position use
    // walls loudly (no lowering — verdicts never compute in SQL).
    public static final NativeFunctionDefinition ASSERT_INSTANCE_OF__ANY_1__TYPE_1 = signature("native function meta::pure::functions::asserts::assertInstanceOf(instance:meta::pure::metamodel::type::Any[1], type:meta::pure::metamodel::type::Type[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_INSTANCE_OF__ANY_1__TYPE_1__STRING_1 = signature("native function meta::pure::functions::asserts::assertInstanceOf(instance:meta::pure::metamodel::type::Any[1], type:meta::pure::metamodel::type::Type[1], message:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");

    // THE ASSERT FAMILY, WHOLESALE (V7 tenet correction 2026-08-28:
    // asserts are verdicts ALWAYS — AssertVerdicts/the K-arm IS the
    // implementation; the REAL essential/tests/*.pure signatures below
    // are copied VERBATIM as the spec, verified against the checkout,
    // NEVER loaded from it. Platform-owned: parsed twins (PCT trees,
    // any corpus source) suppress loudly — the reference implementation
    // is spec, never a runtime component. Value-position uses wall
    // loudly (no lowering — verdicts never compute in SQL).
    public static final NativeFunctionDefinition ASSERT__BOOLEAN_1__STRING_1__ANY_MANY = signature("native function meta::pure::functions::asserts::assert(condition:meta::pure::metamodel::type::Boolean[1], formatString:meta::pure::metamodel::type::String[1], formatArgs:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_FALSE__BOOLEAN_1 = signature("native function meta::pure::functions::asserts::assertFalse(condition:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_FALSE__BOOLEAN_1__STRING_1 = signature("native function meta::pure::functions::asserts::assertFalse(condition:meta::pure::metamodel::type::Boolean[1], message:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_FALSE__BOOLEAN_1__STRING_1__ANY_MANY = signature("native function meta::pure::functions::asserts::assertFalse(condition:meta::pure::metamodel::type::Boolean[1], formatString:meta::pure::metamodel::type::String[1], formatArgs:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_FALSE__BOOLEAN_1__FN_1 = signature("native function meta::pure::functions::asserts::assertFalse(condition:meta::pure::metamodel::type::Boolean[1], message:meta::pure::metamodel::function::Function<{->meta::pure::metamodel::type::String[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_EQUALS__ANY_MANY__ANY_MANY = signature("native function meta::pure::functions::asserts::assertEquals(expected:meta::pure::metamodel::type::Any[*], actual:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_EQUALS__ANY_MANY__ANY_MANY__STRING_1 = signature("native function meta::pure::functions::asserts::assertEquals(expected:meta::pure::metamodel::type::Any[*], actual:meta::pure::metamodel::type::Any[*], message:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_EQUALS__ANY_MANY__ANY_MANY__STRING_1__ANY_MANY = signature("native function meta::pure::functions::asserts::assertEquals(expected:meta::pure::metamodel::type::Any[*], actual:meta::pure::metamodel::type::Any[*], formatString:meta::pure::metamodel::type::String[1], formatArgs:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_EQUALS__ANY_MANY__ANY_MANY__FN_1 = signature("native function meta::pure::functions::asserts::assertEquals(expected:meta::pure::metamodel::type::Any[*], actual:meta::pure::metamodel::type::Any[*], message:meta::pure::metamodel::function::Function<{->meta::pure::metamodel::type::String[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_NOT_EQUALS__ANY_MANY__ANY_MANY = signature("native function meta::pure::functions::asserts::assertNotEquals(notExpected:meta::pure::metamodel::type::Any[*], actual:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_NOT_EQUALS__ANY_MANY__ANY_MANY__STRING_1 = signature("native function meta::pure::functions::asserts::assertNotEquals(notExpected:meta::pure::metamodel::type::Any[*], actual:meta::pure::metamodel::type::Any[*], message:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_NOT_EQUALS__ANY_MANY__ANY_MANY__STRING_1__ANY_MANY = signature("native function meta::pure::functions::asserts::assertNotEquals(notExpected:meta::pure::metamodel::type::Any[*], actual:meta::pure::metamodel::type::Any[*], formatString:meta::pure::metamodel::type::String[1], formatArgs:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_NOT_EQUALS__ANY_MANY__ANY_MANY__FN_1 = signature("native function meta::pure::functions::asserts::assertNotEquals(notExpected:meta::pure::metamodel::type::Any[*], actual:meta::pure::metamodel::type::Any[*], message:meta::pure::metamodel::function::Function<{->meta::pure::metamodel::type::String[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_SAME_ELEMENTS__ANY_MANY__ANY_MANY = signature("native function meta::pure::functions::asserts::assertSameElements(expected:meta::pure::metamodel::type::Any[*], actual:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_SAME_ELEMENTS__ANY_MANY__ANY_MANY__STRING_1 = signature("native function meta::pure::functions::asserts::assertSameElements(expected:meta::pure::metamodel::type::Any[*], actual:meta::pure::metamodel::type::Any[*], message:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_SAME_ELEMENTS__ANY_MANY__ANY_MANY__STRING_1__ANY_MANY = signature("native function meta::pure::functions::asserts::assertSameElements(expected:meta::pure::metamodel::type::Any[*], actual:meta::pure::metamodel::type::Any[*], formatString:meta::pure::metamodel::type::String[1], formatArgs:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_SAME_ELEMENTS__ANY_MANY__ANY_MANY__FN_1 = signature("native function meta::pure::functions::asserts::assertSameElements(expected:meta::pure::metamodel::type::Any[*], actual:meta::pure::metamodel::type::Any[*], message:meta::pure::metamodel::function::Function<{->meta::pure::metamodel::type::String[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_SIZE__ANY_MANY__INTEGER_1 = signature("native function meta::pure::functions::asserts::assertSize(collection:meta::pure::metamodel::type::Any[*], size:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_SIZE__ANY_MANY__INTEGER_1__STRING_1 = signature("native function meta::pure::functions::asserts::assertSize(collection:meta::pure::metamodel::type::Any[*], size:meta::pure::metamodel::type::Integer[1], message:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_SIZE__ANY_MANY__INTEGER_1__STRING_1__ANY_MANY = signature("native function meta::pure::functions::asserts::assertSize(collection:meta::pure::metamodel::type::Any[*], size:meta::pure::metamodel::type::Integer[1], formatString:meta::pure::metamodel::type::String[1], formatArgs:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_SIZE__ANY_MANY__INTEGER_1__FN_1 = signature("native function meta::pure::functions::asserts::assertSize(collection:meta::pure::metamodel::type::Any[*], size:meta::pure::metamodel::type::Integer[1], message:meta::pure::metamodel::function::Function<{->meta::pure::metamodel::type::String[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_EQ__ANY_1__ANY_1 = signature("native function meta::pure::functions::asserts::assertEq(expected:meta::pure::metamodel::type::Any[1], actual:meta::pure::metamodel::type::Any[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_EQ__ANY_1__ANY_1__STRING_1 = signature("native function meta::pure::functions::asserts::assertEq(expected:meta::pure::metamodel::type::Any[1], actual:meta::pure::metamodel::type::Any[1], message:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_EQ__ANY_1__ANY_1__STRING_1__ANY_MANY = signature("native function meta::pure::functions::asserts::assertEq(expected:meta::pure::metamodel::type::Any[1], actual:meta::pure::metamodel::type::Any[1], formatString:meta::pure::metamodel::type::String[1], formatArgs:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_EQ__ANY_1__ANY_1__FN_1 = signature("native function meta::pure::functions::asserts::assertEq(expected:meta::pure::metamodel::type::Any[1], actual:meta::pure::metamodel::type::Any[1], message:meta::pure::metamodel::function::Function<{->meta::pure::metamodel::type::String[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_EMPTY__ANY_MANY = signature("native function meta::pure::functions::asserts::assertEmpty(collection:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_EMPTY__ANY_MANY__STRING_1 = signature("native function meta::pure::functions::asserts::assertEmpty(collection:meta::pure::metamodel::type::Any[*], message:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_EMPTY__ANY_MANY__STRING_1__ANY_MANY = signature("native function meta::pure::functions::asserts::assertEmpty(collection:meta::pure::metamodel::type::Any[*], formatString:meta::pure::metamodel::type::String[1], formatArgs:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_EMPTY__ANY_MANY__FN_1 = signature("native function meta::pure::functions::asserts::assertEmpty(collection:meta::pure::metamodel::type::Any[*], message:meta::pure::metamodel::function::Function<{->meta::pure::metamodel::type::String[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_NOT_EMPTY__ANY_MANY = signature("native function meta::pure::functions::asserts::assertNotEmpty(collection:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_NOT_EMPTY__ANY_MANY__STRING_1 = signature("native function meta::pure::functions::asserts::assertNotEmpty(collection:meta::pure::metamodel::type::Any[*], message:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_NOT_EMPTY__ANY_MANY__STRING_1__ANY_MANY = signature("native function meta::pure::functions::asserts::assertNotEmpty(collection:meta::pure::metamodel::type::Any[*], formatString:meta::pure::metamodel::type::String[1], formatArgs:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_NOT_EMPTY__ANY_MANY__FN_1 = signature("native function meta::pure::functions::asserts::assertNotEmpty(collection:meta::pure::metamodel::type::Any[*], message:meta::pure::metamodel::function::Function<{->meta::pure::metamodel::type::String[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_INSTANCE_OF__ANY_1__TYPE_1__STRING_1__ANY_MANY = signature("native function meta::pure::functions::asserts::assertInstanceOf(instance:meta::pure::metamodel::type::Any[1], type:meta::pure::metamodel::type::Type[1], formatString:meta::pure::metamodel::type::String[1], formatArgs:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_INSTANCE_OF__ANY_1__TYPE_1__FN_1 = signature("native function meta::pure::functions::asserts::assertInstanceOf(instance:meta::pure::metamodel::type::Any[1], type:meta::pure::metamodel::type::Type[1], message:meta::pure::metamodel::function::Function<{->meta::pure::metamodel::type::String[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_IS__ANY_1__ANY_1 = signature("native function meta::pure::functions::asserts::assertIs(expected:meta::pure::metamodel::type::Any[1], actual:meta::pure::metamodel::type::Any[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_IS__ANY_1__ANY_1__STRING_1 = signature("native function meta::pure::functions::asserts::assertIs(expected:meta::pure::metamodel::type::Any[1], actual:meta::pure::metamodel::type::Any[1], message:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_IS__ANY_1__ANY_1__STRING_1__ANY_MANY = signature("native function meta::pure::functions::asserts::assertIs(expected:meta::pure::metamodel::type::Any[1], actual:meta::pure::metamodel::type::Any[1], formatString:meta::pure::metamodel::type::String[1], formatArgs:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_IS__ANY_1__ANY_1__FN_1 = signature("native function meta::pure::functions::asserts::assertIs(expected:meta::pure::metamodel::type::Any[1], actual:meta::pure::metamodel::type::Any[1], message:meta::pure::metamodel::function::Function<{->meta::pure::metamodel::type::String[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_CONTAINS__ANY_MANY__ANY_1 = signature("native function meta::pure::functions::asserts::assertContains(collection:meta::pure::metamodel::type::Any[*], value:meta::pure::metamodel::type::Any[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_CONTAINS__ANY_MANY__ANY_1__STRING_1 = signature("native function meta::pure::functions::asserts::assertContains(collection:meta::pure::metamodel::type::Any[*], value:meta::pure::metamodel::type::Any[1], message:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_CONTAINS__ANY_MANY__ANY_1__STRING_1__ANY_MANY = signature("native function meta::pure::functions::asserts::assertContains(collection:meta::pure::metamodel::type::Any[*], value:meta::pure::metamodel::type::Any[1], formatString:meta::pure::metamodel::type::String[1], formatArgs:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_CONTAINS__ANY_MANY__ANY_1__FN_1 = signature("native function meta::pure::functions::asserts::assertContains(collection:meta::pure::metamodel::type::Any[*], value:meta::pure::metamodel::type::Any[1], message:meta::pure::metamodel::function::Function<{->meta::pure::metamodel::type::String[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_EQ_WITHIN_TOLERANCE__N_1__N_1__N_1__STRING_1 = signature("native function meta::pure::functions::asserts::assertEqWithinTolerance(expected:meta::pure::metamodel::type::Number[1], actual:meta::pure::metamodel::type::Number[1], delta:meta::pure::metamodel::type::Number[1], message:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_EQ_WITHIN_TOLERANCE__N_1__N_1__N_1__STRING_1__ANY_MANY = signature("native function meta::pure::functions::asserts::assertEqWithinTolerance(expected:meta::pure::metamodel::type::Number[1], actual:meta::pure::metamodel::type::Number[1], delta:meta::pure::metamodel::type::Number[1], formatString:meta::pure::metamodel::type::String[1], formatArgs:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_EQ_WITHIN_TOLERANCE__N_1__N_1__N_1__FN_1 = signature("native function meta::pure::functions::asserts::assertEqWithinTolerance(expected:meta::pure::metamodel::type::Number[1], actual:meta::pure::metamodel::type::Number[1], delta:meta::pure::metamodel::type::Number[1], message:meta::pure::metamodel::function::Function<{->meta::pure::metamodel::type::String[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    // assertJsonStringsEqual (REAL engine-core corefunctions/
    // testExtension.pure:38 — same asserts package): the JSON verdict
    // arm (JsonCompare) is the implementation.
    public static final NativeFunctionDefinition ASSERT_JSON_STRINGS_EQUAL__STRING_1__STRING_1 = signature("native function meta::pure::functions::asserts::assertJsonStringsEqual(expected:meta::pure::metamodel::type::String[1], actual:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");

    public static final NativeFunctionDefinition PARSE_JSON__STRING_1 = signature("native function meta::json::parseJSON(string:meta::pure::metamodel::type::String[1]):meta::json::JSONElement[1];");
    // Real core/external/format/json/toJSON.pure:54 (the Any[*]
    // overload — TDS/instance serialization the datatype tests assert).
    public static final NativeFunctionDefinition TO_JSON__ANY_M = signature("native function meta::json::toJSON(obj:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::String[1];");
    // REAL toJSON.pure:231 — the TDS as a JSON array of row objects (String[*]: the engine streams fragments); emitted by the database (TdsJsonChecker.checkKeyValue / JsonEmission TDS_JSON_KV)
    public static final NativeFunctionDefinition TDS_TO_JSON_KEY_VALUE_OBJECT_STRING__TDS_1 = signature("native function meta::json::tdsToJSONKeyValueObjectString(t:meta::pure::tds::TabularDataSet[1]):meta::pure::metamodel::type::String[*];");
    // Real core/external/format/json/toJSON.pure — the JSONElement
    // pretty-printer the graphFetch subType tests compare with.
    public static final NativeFunctionDefinition TO_PRETTY_JSON_STRING = signature("native function meta::json::toPrettyJSONString(json:meta::json::JSONElement[1]):meta::pure::metamodel::type::String[1];");
    // Real core/external/format/json/jsonExtension.pure:37 (getValue = the
    // keyValuePairs->filter(key)->value member read) and json.pure:62
    // (toCompactJSONString); signatures verbatim, lowered on the variant
    // lane (Scalars: VARIANT_GET / the JSON text).
    public static final NativeFunctionDefinition GET_VALUE__JSON_OBJECT_1__STRING_1 = signature("native function meta::json::getValue(json:meta::json::JSONObject[1], key:meta::pure::metamodel::type::String[1]):meta::json::JSONElement[0..1];");
    public static final NativeFunctionDefinition TO_COMPACT_JSON_STRING = signature("native function meta::json::toCompactJSONString(json:meta::json::JSONElement[1]):meta::pure::metamodel::type::String[1];");

    // columns (REAL core_functions_relation columns.pure-adjacent
    // declaration, PCT.platformOnly): relation COLUMN METADATA — the
    // schema is STATIC at compile time, so the checker FOLDS the call
    // to a literal collection of Column instances (ColumnsChecker);
    // witnesses testGenerateGuidWithRelation, testHashCodeAggregate.
    public static final NativeFunctionDefinition COLUMNS__REL_1 = signature("native function meta::pure::functions::relation::columns<T>(rel:meta::pure::metamodel::relation::Relation<T>[1]):meta::pure::metamodel::relation::Column<meta::pure::metamodel::type::Nil, meta::pure::metamodel::type::Any|*>[*];");

    // assertTdsEquivalent (REAL core_functions_relation
    // relation/functions/tdsEquivalent.pure:26/:31, signatures verbatim;
    // stereotyped PCT.platformOnly there): the GRID VERDICT — Clause 2c's
    // chartered TdsCompare route. The pure body is m3-reflective
    // (columns(), classifierGenericType); the K-arm executes both
    // relations IN THE DATABASE and cell-zips host-side with the spec's
    // numeric-delta + temporal-seconds policies (TdsCompare, one owner).
    public static final NativeFunctionDefinition ASSERT_TDS_EQUIVALENT__REL_1__REL_1__NUMBER_1 = signature("native function meta::pure::functions::relation::assertTdsEquivalent(one:meta::pure::metamodel::relation::Relation<meta::pure::metamodel::type::Any>[1], two:meta::pure::metamodel::relation::Relation<meta::pure::metamodel::type::Any>[1], delta:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_TDS_EQUIVALENT__REL_1__REL_1__NUMBER_1__NUMBER_1 = signature("native function meta::pure::functions::relation::assertTdsEquivalent(one:meta::pure::metamodel::relation::Relation<meta::pure::metamodel::type::Any>[1], two:meta::pure::metamodel::relation::Relation<meta::pure::metamodel::type::Any>[1], delta:meta::pure::metamodel::type::Number[1], timeDeltaInSeconds:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Boolean[1];");

    // Real core/pure/tds/tds.pure:83 (getNumber qualified property, the
    // getString idiom — the tds outlier tests' read spelling).
    // Real core/pure/tds/tds.pure:84-114 — the remaining TDSRow typed
    // getters (qualified properties in real pure; the getString idiom).
    // A let-bound `{a:TDSRow[1], b:TDSRow[1] | $a.getInteger('eID') == ...}`
    // types at its OWN let against the declared TDSRow class (the
    // consuming join re-types the reads against its rows).

    // real tds.pure declares tdsContains over TabularDataSet[1]; our TDS
    // carrier is Relation (same divergence as project<K> above) — the
    // relational route rewrites the call to EXISTS over the projected
    // relation (engine pureToSQLQuery tdsContains processor)
    public static final NativeFunctionDefinition TDS_CONTAINS__T_1__FUNCTION_MANY__TDS_1 = signature("native function meta::pure::tds::tdsContains<T>(object:T[1], functions:meta::pure::metamodel::function::Function<{T[1]->meta::pure::metamodel::type::Any[0..1]}>[*], tds:meta::pure::tds::TabularDataSet[1]):meta::pure::metamodel::type::Boolean[1];");

    public static final NativeFunctionDefinition TDS_CONTAINS__T_1__FUNCTION_MANY__STRING_MANY__TDS_1__FUNCTION_1 = signature("native function meta::pure::tds::tdsContains<T>(object:T[1], functions:meta::pure::metamodel::function::Function<{T[1]->meta::pure::metamodel::type::Any[0..1]}>[*], ids:meta::pure::metamodel::type::String[*], tds:meta::pure::tds::TabularDataSet[1], crossOperation:meta::pure::metamodel::function::Function<{meta::pure::tds::TDSRow[1],meta::pure::tds::TDSRow[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");

    public static final NativeFunctionDefinition PROJECT__K_MANY__FUNCTION_MANY__STRING_MANY = signature("native function meta::pure::tds::project<K>(set:K[*], functions:meta::pure::metamodel::function::Function<{K[1]->meta::pure::metamodel::type::Any[*]}>[*], ids:meta::pure::metamodel::type::String[*]):meta::pure::tds::TabularDataSet[1];");
    public static final NativeFunctionDefinition PROJECT__RELATION_1__FUNC_COL_SPEC_ARRAY_1 = signature("native function meta::pure::functions::relation::project<T,Z>(r:meta::pure::metamodel::relation::Relation<T>[1], fs:meta::pure::metamodel::relation::FuncColSpecArray<{T[1]->meta::pure::metamodel::type::Any[*]}, Z>[1]):meta::pure::metamodel::relation::Relation<Z>[1];");
    public static final NativeFunctionDefinition QUARTER_NUMBER__DATE_1 = signature("native function meta::pure::functions::date::quarterNumber(d:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition QUARTER__DATE_1 = signature("native function meta::pure::functions::date::quarter(d:meta::pure::metamodel::type::Date[1]):meta::pure::functions::date::Quarter[1];");
    // legend-pure collection/repeat.pure verbatim: n copies of one value
    public static final NativeFunctionDefinition REPEAT__T_1__INTEGER_1 = signature("native function meta::pure::functions::collection::repeat<T>(element:T[1], n:meta::pure::metamodel::type::Integer[1]):T[*];");
    public static final NativeFunctionDefinition RANGE__INTEGER_1 = signature("native function meta::pure::functions::collection::range(stop:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Integer[*];");
    public static final NativeFunctionDefinition RANGE__INTEGER_1__INTEGER_1 = signature("native function meta::pure::functions::collection::range(start:meta::pure::metamodel::type::Integer[1], stop:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Integer[*];");
    public static final NativeFunctionDefinition RANGE__INTEGER_1__INTEGER_1__INTEGER_1 = signature("native function meta::pure::functions::collection::range(start:meta::pure::metamodel::type::Integer[1], stop:meta::pure::metamodel::type::Integer[1], step:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Integer[*];");
    public static final NativeFunctionDefinition RANK__RELATION_1__WINDOW_1__T_1 = signature("native function meta::pure::functions::relation::rank<T>(rel:meta::pure::metamodel::relation::Relation<T>[1], w:meta::pure::functions::relation::_Window<T>[1], row:T[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition REMOVE_DUPLICATES_BY__T_MANY__FUNCTION_1 = signature("native function meta::pure::functions::collection::removeDuplicatesBy<T>(col:T[*], key:meta::pure::metamodel::function::Function<{T[1]->meta::pure::metamodel::type::Any[1]}>[1]):T[*];");
    public static final NativeFunctionDefinition REMOVE_DUPLICATES__T_MANY = signature("native function meta::pure::functions::collection::removeDuplicates<T>(col:T[*]):T[*];");
    public static final NativeFunctionDefinition DISTINCT__T_MANY = signature("native function meta::pure::functions::collection::distinct<T>(s:T[*]):T[*];");



    public static final NativeFunctionDefinition REMOVE_DUPLICATES__T_MANY__FUNCTION_0_1__FUNCTION_0_1 = signature("native function meta::pure::functions::collection::removeDuplicates<T,V>(col:T[*], key:meta::pure::metamodel::function::Function<{T[1]->V[1]}>[0..1], eql:meta::pure::metamodel::function::Function<{V[1],V[1]->meta::pure::metamodel::type::Boolean[1]}>[0..1]):T[*];");
    public static final NativeFunctionDefinition REMOVE_DUPLICATES__T_MANY__FUNCTION_1 = signature("native function meta::pure::functions::collection::removeDuplicates<T>(col:T[*], eql:meta::pure::metamodel::function::Function<{T[1],T[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):T[*];");
    public static final NativeFunctionDefinition REM__NUMBER_1__NUMBER_1 = signature("native function meta::pure::functions::math::rem(dividend:meta::pure::metamodel::type::Number[1], divisor:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Number[1];");
    public static final NativeFunctionDefinition RENAME__RELATION_1__COL_SPEC_1__COL_SPEC_1 = signature("native function meta::pure::functions::relation::rename<T,Z,K,V>(r:meta::pure::metamodel::relation::Relation<T>[1], old:meta::pure::metamodel::relation::ColSpec<Z=(?:K)⊆T>[1], new:meta::pure::metamodel::relation::ColSpec<V=(?:K)>[1]):meta::pure::metamodel::relation::Relation<T-Z+V>[1];");
    public static final NativeFunctionDefinition REPEAT_STRING__STRING_0_1__INTEGER_1 = signature("native function meta::pure::functions::string::repeatString(str:meta::pure::metamodel::type::String[0..1], times:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[0..1];");
    public static final NativeFunctionDefinition REPLACE__STRING_1__STRING_1__STRING_1 = signature("native function meta::pure::functions::string::replace(source:meta::pure::metamodel::type::String[1], toReplace:meta::pure::metamodel::type::String[1], replacement:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition REVERSE_STRING__STRING_1 = signature("native function meta::pure::functions::string::reverseString(str:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition REVERSE__T_m = signature("native function meta::pure::functions::collection::reverse<T|m>(set:T[m]):T[m];");
    public static final NativeFunctionDefinition RIGHT__STRING_1__INTEGER_1 = signature("native function meta::pure::functions::string::right(string:meta::pure::metamodel::type::String[1], length:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition ROUND__DECIMAL_1__INTEGER_1 = signature("native function meta::pure::functions::math::round(decimal:meta::pure::metamodel::type::Decimal[1], scale:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Decimal[1];");
    public static final NativeFunctionDefinition ROUND__FLOAT_1__INTEGER_1 = signature("native function meta::pure::functions::math::round(float:meta::pure::metamodel::type::Float[1], scale:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition ROUND__NUMBER_1 = signature("native function meta::pure::functions::math::round(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition ROWS__INTEGER_1__INTEGER_1 = signature("native function meta::pure::functions::relation::rows(offsetFrom:meta::pure::metamodel::type::Integer[1], offsetTo:meta::pure::metamodel::type::Integer[1]):meta::pure::functions::relation::Rows[1];");
    // over(frame) — real over.pure line 21's (cols:String[*], sortInfo:[*],
    // frame:Frame[0..1]) admits the frame-only call through empty varargs;
    // our arity-exact matching registers the collapsed form.
    public static final NativeFunctionDefinition OVER__COL_SPEC_1__ROWS_1 = signature("native function meta::pure::functions::relation::over<T>(cols:meta::pure::metamodel::relation::ColSpec<(?:?)⊆T>[1], rows:meta::pure::functions::relation::Rows[1]):meta::pure::functions::relation::_Window<T>[1];");
    public static final NativeFunctionDefinition OVER__COL_SPEC_ARRAY_1__ROWS_1 = signature("native function meta::pure::functions::relation::over<T>(cols:meta::pure::metamodel::relation::ColSpecArray<(?:?)⊆T>[1], rows:meta::pure::functions::relation::Rows[1]):meta::pure::functions::relation::_Window<T>[1];");
    public static final NativeFunctionDefinition OVER__COL_SPEC_ARRAY_1__SORT_INFO_MANY__ROWS_1 = signature("native function meta::pure::functions::relation::over<T>(cols:meta::pure::metamodel::relation::ColSpecArray<(?:?)⊆T>[1], sortInfo:meta::pure::functions::relation::SortInfo<(?:?)⊆T>[*], rows:meta::pure::functions::relation::Rows[1]):meta::pure::functions::relation::_Window<T>[1];");
    public static final NativeFunctionDefinition OVER__COL_SPEC_ARRAY_1__SORT_INFO_1__RANGE_1 = signature("native function meta::pure::functions::relation::over<T>(cols:meta::pure::metamodel::relation::ColSpecArray<(?:?)⊆T>[1], sortInfo:meta::pure::functions::relation::SortInfo<(?:?)⊆T>[1], range:meta::pure::functions::relation::_Range[1]):meta::pure::functions::relation::_Window<T>[1];");
    public static final NativeFunctionDefinition OVER__COL_SPEC_ARRAY_1__SORT_INFO_1__RANGE_INTERVAL_1 = signature("native function meta::pure::functions::relation::over<T>(cols:meta::pure::metamodel::relation::ColSpecArray<(?:?)⊆T>[1], sortInfo:meta::pure::functions::relation::SortInfo<(?:?)⊆T>[1], rangeInterval:meta::pure::functions::relation::_RangeInterval[1]):meta::pure::functions::relation::_Window<T>[1];");
    // read (Lite.READ, lite surface, 2026-10-27): a row's column through a column spec, as $row.name is
    public static final NativeFunctionDefinition READ__T_1__COL_SPEC_1 = signature("native function meta::legend::lite::read<T,Z,V>(row:T[1], column:meta::pure::metamodel::relation::ColSpec<Z=(?:V)⊆T>[1]):V[0..1];");
    // read over several columns (2026-11-02, the user: "Yes array read"): the row's values in the columns, a list --
    // a column with no value contributes none, as [$r.a, $r.b] would if Pure took a [0..1] element in a literal
    public static final NativeFunctionDefinition READ__T_1__COL_SPEC_ARRAY_1 = signature("native function meta::legend::lite::read<T,Z>(row:T[1], columns:meta::pure::metamodel::relation::ColSpecArray<Z⊆T>[1]):meta::pure::metamodel::type::Any[*];");
    public static final NativeFunctionDefinition REDUCE__RELATION_1__WINDOW_1__T_1__FUNCTION_1__FUNCTION_1 = signature("native function meta::pure::functions::relation::reduce<T,V,U|m>(rel:meta::pure::metamodel::relation::Relation<T>[1], w:meta::pure::functions::relation::_Window<T>[1], row:T[1], map:meta::pure::metamodel::function::Function<{T[1]->V[*]}>[1], agg:meta::pure::metamodel::function::Function<{V[*]->U[m]}>[1]):U[m];");
    public static final NativeFunctionDefinition FROM_JSON__STRING_1 = signature("native function meta::pure::functions::variant::convert::fromJson(json:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::variant::Variant[1];");
    public static final NativeFunctionDefinition LATERAL__RELATION_1__FUNCTION_1 = signature("native function meta::pure::functions::relation::lateral<T,V>(rel:meta::pure::metamodel::relation::Relation<T>[1], f:meta::pure::metamodel::function::Function<{T[1]->meta::pure::metamodel::relation::Relation<V>[1]}>[1]):meta::pure::metamodel::relation::Relation<T+V>[1];");
    public static final NativeFunctionDefinition ROWS__UNBOUNDED_1__UNBOUNDED_1 = signature("native function meta::pure::functions::relation::rows(offsetFrom:meta::pure::functions::relation::UnboundedFrameValue[1], offsetTo:meta::pure::functions::relation::UnboundedFrameValue[1]):meta::pure::functions::relation::Rows[1];");
    public static final NativeFunctionDefinition ROWS__UNBOUNDED_1__INTEGER_1 = signature("native function meta::pure::functions::relation::rows(offsetFrom:meta::pure::functions::relation::UnboundedFrameValue[1], offsetTo:meta::pure::metamodel::type::Integer[1]):meta::pure::functions::relation::Rows[1];");
    public static final NativeFunctionDefinition ROWS__INTEGER_1__UNBOUNDED_1 = signature("native function meta::pure::functions::relation::rows(offsetFrom:meta::pure::metamodel::type::Integer[1], offsetTo:meta::pure::functions::relation::UnboundedFrameValue[1]):meta::pure::functions::relation::Rows[1];");
    public static final NativeFunctionDefinition ROW_MAPPER__T_0_1__U_0_1 = signature("native function meta::pure::functions::math::mathUtility::rowMapper<T,U>(rowA:T[0..1], rowB:U[0..1]):meta::pure::functions::math::mathUtility::RowMapper<T, U>[1];");
    public static final NativeFunctionDefinition ROW_NUMBER__RELATION_1__T_1 = signature("native function meta::pure::functions::relation::rowNumber<T>(rel:meta::pure::metamodel::relation::Relation<T>[1], row:T[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition RPAD__STRING_1__INTEGER_1 = signature("native function meta::pure::functions::string::rpad(str:meta::pure::metamodel::type::String[1], length:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition RPAD__STRING_1__INTEGER_1__STRING_1 = signature("native function meta::pure::functions::string::rpad(str:meta::pure::metamodel::type::String[1], length:meta::pure::metamodel::type::Integer[1], char:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition RTRIM__STRING_1 = signature("native function meta::pure::functions::string::rtrim(str:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    // hasSameElements (Lite.HAS_SAME_ELEMENTS, lite surface, 2026-11-27): two lists' elements or two tables' rows, the same in any order
    public static final NativeFunctionDefinition HAS_SAME_ELEMENTS__ANY_MANY__ANY_MANY = signature("native function meta::legend::lite::hasSameElements(left:meta::pure::metamodel::type::Any[*], right:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition SECOND__DATE_1 = signature("native function meta::pure::functions::date::second(d:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition SELECT__RELATION_1 = signature("native function meta::pure::functions::relation::select<T>(r:meta::pure::metamodel::relation::Relation<T>[1]):meta::pure::metamodel::relation::Relation<T>[1];");
    public static final NativeFunctionDefinition SELECT__RELATION_1__COL_SPEC_1 = signature("native function meta::pure::functions::relation::select<T,Z>(r:meta::pure::metamodel::relation::Relation<T>[1], cols:meta::pure::metamodel::relation::ColSpec<Z⊆T>[1]):meta::pure::metamodel::relation::Relation<Z>[1];");
    public static final NativeFunctionDefinition SELECT__RELATION_1__COL_SPEC_ARRAY_1 = signature("native function meta::pure::functions::relation::select<T,Z>(r:meta::pure::metamodel::relation::Relation<T>[1], cols:meta::pure::metamodel::relation::ColSpecArray<Z⊆T>[1]):meta::pure::metamodel::relation::Relation<Z>[1];");
    public static final NativeFunctionDefinition SERIALIZE__T_MANY__ROOT_GRAPH_FETCH_TREE_1 = signature("native function meta::pure::graphFetch::execution::serialize<T>(collection:T[*], graphFetchTree:meta::pure::graphFetch::RootGraphFetchTree<T>[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition SERIALIZE__T_MANY__ROOT_GRAPH_FETCH_TREE_1__CONFIG_1 = signature("native function meta::pure::graphFetch::execution::serialize<T>(collection:T[*], graphFetchTree:meta::pure::graphFetch::RootGraphFetchTree<T>[1], config:meta::pure::graphFetch::execution::AlloySerializationConfig[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition SIGN__NUMBER_1 = signature("native function meta::pure::functions::math::sign(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition SINH__NUMBER_1 = signature("native function meta::pure::functions::math::sinh(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition SIN__NUMBER_1 = signature("native function meta::pure::functions::math::sin(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition SIZE__RELATION_1 = signature("native function meta::pure::functions::relation::size<T>(rel:meta::pure::metamodel::relation::Relation<T>[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition SIZE__ANY_MANY = signature("native function meta::pure::functions::collection::size(p:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition SLICE__RELATION_1__INTEGER_1__INTEGER_1 = signature("native function meta::pure::functions::relation::slice<T>(rel:meta::pure::metamodel::relation::Relation<T>[1], start:meta::pure::metamodel::type::Integer[1], stop:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::relation::Relation<T>[1];");
    public static final NativeFunctionDefinition SLICE__T_MANY__INTEGER_1__INTEGER_1 = signature("native function meta::pure::functions::collection::slice<T>(set:T[*], start:meta::pure::metamodel::type::Integer[1], end:meta::pure::metamodel::type::Integer[1]):T[*];");
    public static final NativeFunctionDefinition SORT_BY_REVERSED__T_m__FUNCTION_0_1 = signature("native function meta::pure::functions::collection::sortByReversed<T,U|m>(col:T[m], key:meta::pure::metamodel::function::Function<{T[1]->U[1]}>[0..1]):T[m];");
    public static final NativeFunctionDefinition SORT_BY__T_m__FUNCTION_0_1 = signature("native function meta::pure::functions::collection::sortBy<T,U|m>(col:T[m], key:meta::pure::metamodel::function::Function<{T[1]->U[1]}>[0..1]):T[m];");
    public static final NativeFunctionDefinition SORT__RELATION_1__SORT_INFO_MANY = signature("native function meta::pure::functions::relation::sort<X,T>(rel:meta::pure::metamodel::relation::Relation<T>[1], sortInfo:meta::pure::functions::relation::SortInfo<X⊆T>[*]):meta::pure::metamodel::relation::Relation<T>[1];");
    public static final NativeFunctionDefinition SORT__TDS_1__STRING_1__SORT_DIRECTION_1 = signature("native function meta::pure::tds::sort(tds:meta::pure::tds::TabularDataSet[1], column:meta::pure::metamodel::type::String[1], direction:meta::pure::tds::SortDirection[1]):meta::pure::tds::TabularDataSet[1];");
    public static final NativeFunctionDefinition SORT__TDS_1__STRING_MANY = signature("native function meta::pure::tds::sort(tds:meta::pure::tds::TabularDataSet[1], columns:meta::pure::metamodel::type::String[*]):meta::pure::tds::TabularDataSet[1];");
    public static final NativeFunctionDefinition SORT__T_m = signature("native function meta::pure::functions::collection::sort<T|m>(col:T[m]):T[m];");
    public static final NativeFunctionDefinition SORT__T_m__FUNCTION_0_1 = signature("native function meta::pure::functions::collection::sort<T|m>(col:T[m], comp:meta::pure::metamodel::function::Function<{T[1],T[1]->meta::pure::metamodel::type::Integer[1]}>[0..1]):T[m];");
    public static final NativeFunctionDefinition SORT__T_m__FUNCTION_0_1__FUNCTION_0_1 = signature("native function meta::pure::functions::collection::sort<T,U|m>(col:T[m], key:meta::pure::metamodel::function::Function<{T[1]->U[1]}>[0..1], comp:meta::pure::metamodel::function::Function<{U[1],U[1]->meta::pure::metamodel::type::Integer[1]}>[0..1]):T[m];");
    public static final NativeFunctionDefinition SOURCE_URL__STRING_1 = signature("native function meta::legend::lite::sourceUrl(url:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::relation::Relation<meta::pure::metamodel::type::Any>[1];");
    public static final NativeFunctionDefinition SPLIT_PART__STRING_0_1__STRING_1__INTEGER_1 = signature("native function meta::pure::functions::string::splitPart(str:meta::pure::metamodel::type::String[0..1], token:meta::pure::metamodel::type::String[1], part:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[0..1];");
    public static final NativeFunctionDefinition SPLIT__STRING_1__STRING_1 = signature("native function meta::pure::functions::string::split(str:meta::pure::metamodel::type::String[1], token:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[*];");
    public static final NativeFunctionDefinition SQL_FALSE = signature("native function meta::relational::functions::sqlQueryToString::sqlFalse():meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition SQL_NULL = signature("native function meta::relational::functions::sqlQueryToString::sqlNull():meta::relational::metamodel::SQLNull[1];");
    public static final NativeFunctionDefinition SQL_TRUE = signature("native function meta::relational::functions::sqlQueryToString::sqlTrue():meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition SQRT__NUMBER_1 = signature("native function meta::pure::functions::math::sqrt(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition STARTS_WITH__STRING_1__STRING_1 = signature("native function meta::pure::functions::string::startsWith(source:meta::pure::metamodel::type::String[1], val:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    /** REAL engine overloads (core stringExtension.pure:26/31): the
     * [0..1]-source forms — isNotEmpty && startsWith/endsWith, the
     * null-guarded comparison NullSemantics.optionalOperandGuards
     * already emits. The strict kernel demands the registration exist. */
    public static final NativeFunctionDefinition STARTS_WITH__STRING_0_1__STRING_1 = signature("native function meta::pure::functions::string::startsWith(source:meta::pure::metamodel::type::String[0..1], val:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition STD_DEV_POPULATION__NUMBER_MANY = signature("native function meta::pure::functions::math::stdDevPopulation(numbers:meta::pure::metamodel::type::Number[*]):meta::pure::metamodel::type::Number[1];");
    public static final NativeFunctionDefinition STD_DEV_POPULATION__RELATION_1__WINDOW_1__T_1__COL_SPEC_1 = signature("native function meta::pure::functions::math::stdDevPopulation<T>(partition:meta::pure::metamodel::relation::Relation<T>[1], window:meta::pure::functions::relation::_Window<T>[1], row:T[1], colToAgg:meta::pure::metamodel::relation::ColSpec<(?:meta::pure::metamodel::type::Number)⊆T>[1]):meta::pure::metamodel::type::Number[1];");
    public static final NativeFunctionDefinition STD_DEV_SAMPLE__NUMBER_MANY = signature("native function meta::pure::functions::math::stdDevSample(numbers:meta::pure::metamodel::type::Number[*]):meta::pure::metamodel::type::Number[1];");
    // CORPUS-SHAPE window overload — see VARIANCE__RELATION_1__WINDOW_1__T_1.
    public static final NativeFunctionDefinition SUBSTRING__STRING_1__INTEGER_1 = signature("native function meta::pure::functions::string::substring(str:meta::pure::metamodel::type::String[1], start:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition SUBSTRING__STRING_1__INTEGER_1__INTEGER_1 = signature("native function meta::pure::functions::string::substring(str:meta::pure::metamodel::type::String[1], start:meta::pure::metamodel::type::Integer[1], end:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition SUM__FLOAT_MANY = signature("native function meta::pure::functions::math::sum(numbers:meta::pure::metamodel::type::Float[*]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition SUM__INTEGER_MANY = signature("native function meta::pure::functions::math::sum(numbers:meta::pure::metamodel::type::Integer[*]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition SUM__NUMBER_MANY = signature("native function meta::pure::functions::math::sum(numbers:meta::pure::metamodel::type::Number[*]):meta::pure::metamodel::type::Number[1];");
    // tableToTDS (REAL: meta::pure::tds::tableToTDS(table:Table[1]):TableTDS[1],
    // tableToTDS.pure:22) — over OUR relation carrier the table reference IS
    // the TDS value; the checker validates and emits identity.
    // tableReference(database, schemaName, tableName): the #>{db.T}# desugar validates against THIS
    public static final NativeFunctionDefinition TABLE_REFERENCE__DATABASE_1__STRING_1__STRING_1 = signature("native function meta::relational::functions::database::tableReference(database:meta::relational::metamodel::Database[1], schemaName:meta::pure::metamodel::type::String[1], tableName:meta::pure::metamodel::type::String[1]):meta::relational::metamodel::relation::Table[1];");
    public static final NativeFunctionDefinition TABLE_TO_TDS__TABLE_1 = signature("native function meta::pure::tds::tableToTDS(table:meta::relational::metamodel::relation::Table[1]):meta::relational::mapping::TableTDS[1];");
    // REAL engine form (storeContract.pure: tableReference_Database_1__String_1__String_1__Table_1_):
    // (db, SCHEMA, table) — the corpus calls it directly with a schema name.
    public static final NativeFunctionDefinition TAIL__T_MANY = signature("native function meta::pure::functions::collection::tail<T>(set:T[*]):T[*];");
    public static final NativeFunctionDefinition TAKE__T_MANY__INTEGER_1 = signature("native function meta::pure::functions::collection::take<T>(set:T[*], count:meta::pure::metamodel::type::Integer[1]):T[*];");
    public static final NativeFunctionDefinition TANH__NUMBER_1 = signature("native function meta::pure::functions::math::tanh(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition TAN__NUMBER_1 = signature("native function meta::pure::functions::math::tan(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition TDS__STRING_1__STRING_1 = signature("native function meta::legend::lite::tds(tag:meta::pure::metamodel::type::String[1], raw:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::relation::Relation<meta::pure::metamodel::type::Any>[1];");
    // timeBucket: REAL pure has CONCRETE overloads (core_functions_standard/date/operation/timeBucket.pure)
    // — the abstract Date form was ours, and it broke lattice-kind recovery (midnight buckets).
    public static final NativeFunctionDefinition TIME_BUCKET__DATETIME_1__INTEGER_1__DURATION_UNIT_1 = signature("native function meta::pure::functions::date::timeBucket(date:meta::pure::metamodel::type::DateTime[1], quantity:meta::pure::metamodel::type::Integer[1], unit:meta::pure::functions::date::DurationUnit[1]):meta::pure::metamodel::type::DateTime[1];");
    public static final NativeFunctionDefinition TIME_BUCKET__STRICTDATE_1__INTEGER_1__DURATION_UNIT_1 = signature("native function meta::pure::functions::date::timeBucket(date:meta::pure::metamodel::type::StrictDate[1], quantity:meta::pure::metamodel::type::Integer[1], unit:meta::pure::functions::date::DurationUnit[1]):meta::pure::metamodel::type::StrictDate[1];");
    public static final NativeFunctionDefinition TODAY = signature("native function meta::pure::functions::date::today():meta::pure::metamodel::type::StrictDate[1];");
    public static final NativeFunctionDefinition TO_DECIMAL__NUMBER_1 = signature("native function meta::pure::functions::math::toDecimal(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Decimal[1];");
    public static final NativeFunctionDefinition TO_DEGREES__NUMBER_1 = signature("native function meta::pure::functions::math::toDegrees(radians:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition TO_EPOCH_VALUE__DATE_1 = signature("native function meta::pure::functions::date::toEpochValue(d:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition TO_EPOCH_VALUE__DATE_1__DURATION_UNIT_1 = signature("native function meta::pure::functions::date::toEpochValue(d:meta::pure::metamodel::type::Date[1], unit:meta::pure::functions::date::DurationUnit[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition TO_FLOAT__NUMBER_1 = signature("native function meta::pure::functions::math::toFloat(number:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition TO_LOWER_FIRST_CHARACTER__STRING_1 = signature("native function meta::pure::functions::string::toLowerFirstCharacter(str:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition TO_LOWER__STRING_1 = signature("native function meta::pure::functions::string::toLower(source:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition TO_MANY__VARIANT_0_1__T_0_1 = signature("native function meta::pure::functions::variant::convert::toMany<T>(variant:meta::pure::metamodel::variant::Variant[0..1], type:T[0..1]):T[*];");
    public static final NativeFunctionDefinition TO_ONE_MANY__T_MANY = signature("native function meta::pure::functions::multiplicity::toOneMany<T>(values:T[*]):T[1..*];");
    public static final NativeFunctionDefinition TO_ONE_MANY__T_MANY__STRING_1 = signature("native function meta::pure::functions::multiplicity::toOneMany<T>(values:T[*], message:meta::pure::metamodel::type::String[1]):T[1..*];");
    public static final NativeFunctionDefinition TO_ONE__T_MANY = signature("native function meta::pure::functions::multiplicity::toOne<T>(values:T[*]):T[1];");
    public static final NativeFunctionDefinition TO_ONE__T_MANY__STRING_1 = signature("native function meta::pure::functions::multiplicity::toOne<T>(values:T[*], message:meta::pure::metamodel::type::String[1]):T[1];");
    public static final NativeFunctionDefinition TO_RADIANS__NUMBER_1 = signature("native function meta::pure::functions::math::toRadians(degrees:meta::pure::metamodel::type::Number[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition TO_STRING__ANY_1 = signature("native function meta::pure::functions::string::toString(any:meta::pure::metamodel::type::Any[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition TO_UPPER_FIRST_CHARACTER__STRING_1 = signature("native function meta::pure::functions::string::toUpperFirstCharacter(str:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition TO_UPPER__STRING_1 = signature("native function meta::pure::functions::string::toUpper(source:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition TO_VARIANT__ANY_MANY = signature("native function meta::pure::functions::variant::convert::toVariant(value:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::variant::Variant[1];");
    public static final NativeFunctionDefinition TO__VARIANT_0_1__T_0_1 = signature("native function meta::pure::functions::variant::convert::to<T>(variant:meta::pure::metamodel::variant::Variant[0..1], type:T[0..1]):T[0..1];");
    public static final NativeFunctionDefinition TRIM__STRING_1 = signature("native function meta::pure::functions::string::trim(str:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    // real pure essential/meta/type/type.pure:18 — any:Any[*], NOT [1]
    // (the [1] port broke testConcatenateTypeInference's type([*]) call)
    public static final NativeFunctionDefinition TYPE__ANY_1 = signature("native function meta::pure::functions::meta::type(any:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Type[1];");
    public static final NativeFunctionDefinition UNBOUNDED = signature("native function meta::pure::functions::relation::unbounded():meta::pure::functions::relation::UnboundedFrameValue[1];");
    public static final NativeFunctionDefinition VARIANCE_POPULATION__NUMBER_MANY = signature("native function meta::pure::functions::math::variancePopulation(numbers:meta::pure::metamodel::type::Number[*]):meta::pure::metamodel::type::Number[1];");
    public static final NativeFunctionDefinition VARIANCE_SAMPLE__NUMBER_MANY = signature("native function meta::pure::functions::math::varianceSample(numbers:meta::pure::metamodel::type::Number[*]):meta::pure::metamodel::type::Number[1];");
    // CORPUS-SHAPE window overload (no real-pure counterpart): the
    // first/last 3-arg spelling with the column named by the wrapping
    // property access — conform-by-emission, VARIANCE(col) OVER (...).
    // stdDev(numbers, isBiasCorrected): upstream's flagged form (true = sample) — the lowering's aggFlavor
    public static final NativeFunctionDefinition STD_DEV__NUMBER_1_MANY__BOOLEAN_1 = signature("native function meta::pure::functions::math::stdDev(numbers:meta::pure::metamodel::type::Number[1..*], isBiasCorrected:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::Number[1];");
    public static final NativeFunctionDefinition VARIANCE__NUMBER_MANY__BOOLEAN_1 = signature("native function meta::pure::functions::math::variance(numbers:meta::pure::metamodel::type::Number[*], isBiasCorrected:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::Number[1];");
    // lite spelling of REAL pure meta::pure::functions::variant::convert::to/toMany.
    public static final NativeFunctionDefinition WAVG__ROW_MAPPER_MANY = signature("native function meta::pure::functions::math::wavg(wavgRows:meta::pure::functions::math::mathUtility::RowMapper<meta::pure::metamodel::type::Number, meta::pure::metamodel::type::Number>[*]):meta::pure::metamodel::type::Float[1];");
    // wavgRowMapper (REAL math/wavgUtility spelling, handlers:464 —
    // wavgRowMapper(Number[0..1], Number[0..1]):WavgRowMapper[1]): the
    // corpus's receiver-style pair builder ($x.quantity->wavgRowMapper(
    // $x.weight)); carried as the SAME RowMapper family (the aggregate
    // decompose reads (value, weight) positionally either way).
    public static final NativeFunctionDefinition WAVG_ROW_MAPPER__NUMBER_0_1__NUMBER_0_1 = signature("native function meta::pure::functions::math::wavgUtility::wavgRowMapper(quantity:meta::pure::metamodel::type::Number[0..1], weight:meta::pure::metamodel::type::Number[0..1]):meta::pure::functions::math::wavgUtility::WavgRowMapper[1];");
    public static final NativeFunctionDefinition WEEK_OF_YEAR__DATE_1 = signature("native function meta::pure::functions::date::weekOfYear(d:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Integer[1];");
    // without (Lite.WITHOUT, lite surface, 2026-10-27): select's two shapes, the result the relation less the columns
    public static final NativeFunctionDefinition WITHOUT__RELATION_1__COL_SPEC_1 = signature("native function meta::legend::lite::without<T,Z>(r:meta::pure::metamodel::relation::Relation<T>[1], cols:meta::pure::metamodel::relation::ColSpec<Z⊆T>[1]):meta::pure::metamodel::relation::Relation<T-Z>[1];");
    public static final NativeFunctionDefinition WITHOUT__RELATION_1__COL_SPEC_ARRAY_1 = signature("native function meta::legend::lite::without<T,Z>(r:meta::pure::metamodel::relation::Relation<T>[1], cols:meta::pure::metamodel::relation::ColSpecArray<Z⊆T>[1]):meta::pure::metamodel::relation::Relation<T-Z>[1];");
    public static final NativeFunctionDefinition WRITE__RELATION_1__ACCESSOR_1 = signature("native function meta::pure::functions::relation::write<T>(rel:meta::pure::metamodel::relation::Relation<T>[1], relationElementAccessor:meta::pure::metamodel::relation::RelationElementAccessor<T>[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition XOR__BOOLEAN_1__BOOLEAN_1 = signature("native function meta::pure::functions::boolean::xor(first:meta::pure::metamodel::type::Boolean[1], second:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition YEAR__DATE_1 = signature("native function meta::pure::functions::date::year(d:meta::pure::metamodel::type::Date[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition ZIP__T_MANY__U_MANY = signature("native function meta::pure::functions::collection::zip<T,U>(set1:T[*], set2:U[*]):meta::pure::functions::collection::Pair<T, U>[*];");
    public static final NativeFunctionDefinition _RANGE__NUMBER_1__NUMBER_1 = signature("native function meta::pure::functions::relation::_range(offsetFrom:meta::pure::metamodel::type::Number[1], offsetTo:meta::pure::metamodel::type::Number[1]):meta::pure::functions::relation::_Range[1];");
    public static final NativeFunctionDefinition _RANGE__UNBOUNDED_1__NUMBER_1 = signature("native function meta::pure::functions::relation::_range(offsetFrom:meta::pure::functions::relation::UnboundedFrameValue[1], offsetTo:meta::pure::metamodel::type::Number[1]):meta::pure::functions::relation::_Range[1];");
    public static final NativeFunctionDefinition _RANGE__NUMBER_1__UNBOUNDED_1 = signature("native function meta::pure::functions::relation::_range(offsetFrom:meta::pure::metamodel::type::Number[1], offsetTo:meta::pure::functions::relation::UnboundedFrameValue[1]):meta::pure::functions::relation::_Range[1];");
    public static final NativeFunctionDefinition _RANGE__INT_1__DU_1__INT_1__DU_1 = signature("native function meta::pure::functions::relation::_range(offsetFrom:meta::pure::metamodel::type::Integer[1], offsetFromDurationUnit:meta::pure::functions::date::DurationUnit[1], offsetTo:meta::pure::metamodel::type::Integer[1], offsetToDurationUnit:meta::pure::functions::date::DurationUnit[1]):meta::pure::functions::relation::_RangeInterval[1];");
    public static final NativeFunctionDefinition _RANGE__UNBOUNDED_1__INT_1__DU_1 = signature("native function meta::pure::functions::relation::_range(offsetFrom:meta::pure::functions::relation::UnboundedFrameValue[1], offsetTo:meta::pure::metamodel::type::Integer[1], offsetToDurationUnit:meta::pure::functions::date::DurationUnit[1]):meta::pure::functions::relation::_RangeInterval[1];");
    public static final NativeFunctionDefinition _RANGE__INT_1__DU_1__UNBOUNDED_1 = signature("native function meta::pure::functions::relation::_range(offsetFrom:meta::pure::metamodel::type::Integer[1], offsetFromDurationUnit:meta::pure::functions::date::DurationUnit[1], offsetTo:meta::pure::functions::relation::UnboundedFrameValue[1]):meta::pure::functions::relation::_RangeInterval[1];");
    public static final NativeFunctionDefinition _RANGE__UNBOUNDED_1__UNBOUNDED_1 = signature("native function meta::pure::functions::relation::_range(offsetFrom:meta::pure::functions::relation::UnboundedFrameValue[1], offsetTo:meta::pure::functions::relation::UnboundedFrameValue[1]):meta::pure::functions::relation::_Range[1];");
    public static final NativeFunctionDefinition IS_NOT_EMPTY__ANY_0_1 = signature("native function meta::pure::functions::collection::isNotEmpty(p:meta::pure::metamodel::type::Any[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ABS__INTEGER_1 = signature("native function meta::pure::functions::math::abs(int:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Integer[1];");
    public static final NativeFunctionDefinition ABS__FLOAT_1 = signature("native function meta::pure::functions::math::abs(float:meta::pure::metamodel::type::Float[1]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition ABS__DECIMAL_1 = signature("native function meta::pure::functions::math::abs(decimal:meta::pure::metamodel::type::Decimal[1]):meta::pure::metamodel::type::Decimal[1];");
    public static final NativeFunctionDefinition EXECUTION_PLAN__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__EXECUTION_CONTEXT_1__EXTENSION_MANY = signature("native function meta::pure::executionPlan::executionPlan(f:meta::pure::metamodel::function::FunctionDefinition<meta::pure::metamodel::type::Any>[1], m:meta::pure::mapping::Mapping[1], runtime:meta::core::runtime::Runtime[1], context:meta::pure::runtime::ExecutionContext[1], extensions:meta::pure::extension::Extension[*]):meta::pure::executionPlan::ExecutionPlan[1];");
    public static final NativeFunctionDefinition FROM__T_m__MAPPING_1__RUNTIME_1 = signature("native function meta::pure::mapping::from<T|m>(t:T[m], m:meta::pure::mapping::Mapping[1], runtime:meta::core::runtime::Runtime[1]):T[m];");
    public static final NativeFunctionDefinition FROM__FN_1__PACKAGEABLE_RUNTIME_1 = signature("native function meta::pure::mapping::from<T|m>(func:meta::pure::metamodel::function::FunctionDefinition<{->T[m]}>[1], packageableRuntime:meta::pure::runtime::PackageableRuntime[1]):T[m];");
    public static final NativeFunctionDefinition FROM__FN_1__RUNTIME_1 = signature("native function meta::pure::mapping::from<T|m>(func:meta::pure::metamodel::function::FunctionDefinition<{->T[m]}>[1], runtime:meta::core::runtime::Runtime[1]):T[m];");
    public static final NativeFunctionDefinition FROM__T_m__RUNTIME_1 = signature("native function meta::pure::mapping::from<T|m>(t:T[m], runtime:meta::core::runtime::Runtime[1]):T[m];");
    public static final NativeFunctionDefinition TO_SQL_STRING_PRETTY__FN_1__MAPPING_1__RUNTIME_1__EXTENSION_MANY = signature("native function meta::relational::functions::sqlstring::toSQLStringPretty(f:meta::pure::metamodel::function::FunctionDefinition<{->meta::pure::metamodel::type::Any[*]}>[1], mapping:meta::pure::mapping::Mapping[1], runtime:meta::core::runtime::Runtime[1], extensions:meta::pure::extension::Extension[*]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition OVER__STRING_MANY__SORT_INFO_MANY__FRAME_0_1 = signature("native function meta::pure::functions::relation::over<T>(cols:meta::pure::metamodel::type::String[*], sortInfo:meta::pure::functions::relation::SortInfo<(?:?)⊆T>[*], frame:meta::pure::functions::relation::Frame[0..1]):meta::pure::functions::relation::_Window<T>[1];");
    public static final NativeFunctionDefinition EQUAL_ALL__U_0_1__RELATION_1 = signature("native function meta::pure::functions::relation::equalAll<U,Z>(value:U[0..1], rel:meta::pure::metamodel::relation::Relation<Z=(?:U)>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition EQUAL_ANY__U_0_1__RELATION_1 = signature("native function meta::pure::functions::relation::equalAny<U,Z>(value:U[0..1], rel:meta::pure::metamodel::relation::Relation<Z=(?:U)>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition EXISTS__RELATION_1__FUNCTION_1 = signature("native function meta::pure::functions::relation::exists<T>(rel:meta::pure::metamodel::relation::Relation<T>[1], f:meta::pure::metamodel::function::Function<{T[1]->meta::pure::metamodel::type::Boolean[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN_ALL__U_0_1__RELATION_1 = signature("native function meta::pure::functions::relation::greaterThanAll<U,Z>(value:U[0..1], rel:meta::pure::metamodel::relation::Relation<Z=(?:U)>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN_ANY__U_0_1__RELATION_1 = signature("native function meta::pure::functions::relation::greaterThanAny<U,Z>(value:U[0..1], rel:meta::pure::metamodel::relation::Relation<Z=(?:U)>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN_EQUAL_ALL__U_0_1__RELATION_1 = signature("native function meta::pure::functions::relation::greaterThanEqualAll<U,Z>(value:U[0..1], rel:meta::pure::metamodel::relation::Relation<Z=(?:U)>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN_EQUAL_ANY__U_0_1__RELATION_1 = signature("native function meta::pure::functions::relation::greaterThanEqualAny<U,Z>(value:U[0..1], rel:meta::pure::metamodel::relation::Relation<Z=(?:U)>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition IN__U_0_1__RELATION_1 = signature("native function meta::pure::functions::relation::in<U,Z>(value:U[0..1], rel:meta::pure::metamodel::relation::Relation<Z=(?:U)>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN_ALL__U_0_1__RELATION_1 = signature("native function meta::pure::functions::relation::lessThanAll<U,Z>(value:U[0..1], rel:meta::pure::metamodel::relation::Relation<Z=(?:U)>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN_ANY__U_0_1__RELATION_1 = signature("native function meta::pure::functions::relation::lessThanAny<U,Z>(value:U[0..1], rel:meta::pure::metamodel::relation::Relation<Z=(?:U)>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN_EQUAL_ALL__U_0_1__RELATION_1 = signature("native function meta::pure::functions::relation::lessThanEqualAll<U,Z>(value:U[0..1], rel:meta::pure::metamodel::relation::Relation<Z=(?:U)>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN_EQUAL_ANY__U_0_1__RELATION_1 = signature("native function meta::pure::functions::relation::lessThanEqualAny<U,Z>(value:U[0..1], rel:meta::pure::metamodel::relation::Relation<Z=(?:U)>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASCENDING__COL_SPEC_1__NULL_ORDER_1 = signature("native function meta::pure::functions::relation::ascending<T>(column:meta::pure::metamodel::relation::ColSpec<T>[1], nullOrder:meta::pure::functions::relation::NullOrder[1]):meta::pure::functions::relation::SortInfo<T>[1];");
    public static final NativeFunctionDefinition DESCENDING__COL_SPEC_1__NULL_ORDER_1 = signature("native function meta::pure::functions::relation::descending<T>(column:meta::pure::metamodel::relation::ColSpec<T>[1], nullOrder:meta::pure::functions::relation::NullOrder[1]):meta::pure::functions::relation::SortInfo<T>[1];");
    public static final NativeFunctionDefinition EMPTY_FIRST__SORT_INFO_1 = signature("native function meta::pure::functions::relation::emptyFirst<T>(sortInfo:meta::pure::functions::relation::SortInfo<T>[1]):meta::pure::functions::relation::SortInfo<T>[1];");
    public static final NativeFunctionDefinition EMPTY_LAST__SORT_INFO_1 = signature("native function meta::pure::functions::relation::emptyLast<T>(sortInfo:meta::pure::functions::relation::SortInfo<T>[1]):meta::pure::functions::relation::SortInfo<T>[1];");
    public static final NativeFunctionDefinition AGGREGATE__RELATION_1__FUNC_COL_SPEC_1 = signature("native function meta::pure::functions::relation::aggregate<T,R>(r:meta::pure::metamodel::relation::Relation<T>[1], agg:meta::pure::metamodel::relation::FuncColSpec<{meta::pure::metamodel::relation::Relation<T>[1]->meta::pure::metamodel::type::Any[0..1]}, R>[1]):meta::pure::metamodel::relation::Relation<R>[1];");
    public static final NativeFunctionDefinition AGGREGATE__RELATION_1__FUNC_COL_SPEC_ARRAY_1 = signature("native function meta::pure::functions::relation::aggregate<T,R>(r:meta::pure::metamodel::relation::Relation<T>[1], agg:meta::pure::metamodel::relation::FuncColSpecArray<{meta::pure::metamodel::relation::Relation<T>[1]->meta::pure::metamodel::type::Any[*]}, R>[1]):meta::pure::metamodel::relation::Relation<R>[1];");
    public static final NativeFunctionDefinition GROUP_BY__RELATION_1__COL_SPEC_1__FUNC_COL_SPEC_1 = signature("native function meta::pure::functions::relation::groupBy<T,Z,R>(r:meta::pure::metamodel::relation::Relation<T>[1], cols:meta::pure::metamodel::relation::ColSpec<Z⊆T>[1], agg:meta::pure::metamodel::relation::FuncColSpec<{meta::pure::metamodel::relation::Relation<T>[1]->meta::pure::metamodel::type::Any[0..1]}, R>[1]):meta::pure::metamodel::relation::Relation<Z+R>[1];");
    public static final NativeFunctionDefinition GROUP_BY__RELATION_1__COL_SPEC_1__FUNC_COL_SPEC_ARRAY_1 = signature("native function meta::pure::functions::relation::groupBy<T,Z,R>(r:meta::pure::metamodel::relation::Relation<T>[1], cols:meta::pure::metamodel::relation::ColSpec<Z⊆T>[1], agg:meta::pure::metamodel::relation::FuncColSpecArray<{meta::pure::metamodel::relation::Relation<T>[1]->meta::pure::metamodel::type::Any[*]}, R>[1]):meta::pure::metamodel::relation::Relation<Z+R>[1];");
    public static final NativeFunctionDefinition GROUP_BY__RELATION_1__COL_SPEC_ARRAY_1__FUNC_COL_SPEC_1 = signature("native function meta::pure::functions::relation::groupBy<T,Z,R>(r:meta::pure::metamodel::relation::Relation<T>[1], cols:meta::pure::metamodel::relation::ColSpecArray<Z⊆T>[1], agg:meta::pure::metamodel::relation::FuncColSpec<{meta::pure::metamodel::relation::Relation<T>[1]->meta::pure::metamodel::type::Any[0..1]}, R>[1]):meta::pure::metamodel::relation::Relation<Z+R>[1];");
    public static final NativeFunctionDefinition GROUP_BY__RELATION_1__COL_SPEC_ARRAY_1__FUNC_COL_SPEC_ARRAY_1 = signature("native function meta::pure::functions::relation::groupBy<T,Z,R>(r:meta::pure::metamodel::relation::Relation<T>[1], cols:meta::pure::metamodel::relation::ColSpecArray<Z⊆T>[1], agg:meta::pure::metamodel::relation::FuncColSpecArray<{meta::pure::metamodel::relation::Relation<T>[1]->meta::pure::metamodel::type::Any[*]}, R>[1]):meta::pure::metamodel::relation::Relation<Z+R>[1];");
    public static final NativeFunctionDefinition JOIN_STRINGS__RELATION_1__FUNCTION_1__STRING_1 = signature("native function meta::pure::functions::relation::joinStrings<T>(rel:meta::pure::metamodel::relation::Relation<T>[1], f:meta::pure::metamodel::function::Function<{T[1]->meta::pure::metamodel::type::String[1]}>[1], separator:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition JOIN_STRINGS__RELATION_1__FUNCTION_1__STRING_1__SORT_INFO_MANY = signature("native function meta::pure::functions::relation::joinStrings<T,X>(rel:meta::pure::metamodel::relation::Relation<T>[1], f:meta::pure::metamodel::function::Function<{T[1]->meta::pure::metamodel::type::String[1]}>[1], separator:meta::pure::metamodel::type::String[1], sortInfo:meta::pure::functions::relation::SortInfo<X⊆T>[*]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition JOIN_STRINGS__RELATION_1__COL_SPEC_1__STRING_1 = signature("native function meta::pure::functions::relation::joinStrings<T>(rel:meta::pure::metamodel::relation::Relation<T>[1], col:meta::pure::metamodel::relation::ColSpec<(?:meta::pure::metamodel::type::String)⊆T>[1], separator:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition JOIN_STRINGS__RELATION_1__COL_SPEC_1__STRING_1__SORT_INFO_MANY = signature("native function meta::pure::functions::relation::joinStrings<T,X>(rel:meta::pure::metamodel::relation::Relation<T>[1], col:meta::pure::metamodel::relation::ColSpec<(?:meta::pure::metamodel::type::String)⊆T>[1], separator:meta::pure::metamodel::type::String[1], sortInfo:meta::pure::functions::relation::SortInfo<X⊆T>[*]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition SUBSTR__STRING_1__INTEGER_1 = signature("native function meta::pure::functions::string::substr(str:meta::pure::metamodel::type::String[1], start:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition SUBSTR__STRING_1__INTEGER_1__INTEGER_1 = signature("native function meta::pure::functions::string::substr(str:meta::pure::metamodel::type::String[1], start:meta::pure::metamodel::type::Integer[1], end:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::String[1];");
    public static final NativeFunctionDefinition IS_DISTINCT__T_MANY__ROOT_GRAPH_FETCH_TREE_1 = signature("native function meta::pure::functions::collection::isDistinct<T>(collection:T[*], graphFetchTree:meta::pure::graphFetch::RootGraphFetchTree<T>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition IS_ALPHA_NUMERIC__STRING_1 = signature("native function meta::pure::functions::string::isAlphaNumeric(string:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition CONTAINS__STRING_0_1__STRING_1 = signature("native function meta::pure::functions::string::contains(source:meta::pure::metamodel::type::String[0..1], val:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition IS_EMPTY__ANY_0_1 = signature("native function meta::pure::functions::collection::isEmpty(p:meta::pure::metamodel::type::Any[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition OR__BOOLEAN_1_MANY = signature("native function meta::pure::functions::collection::or(vals:meta::pure::metamodel::type::Boolean[1..*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition MAX__DATE_TIME_1_MANY = signature("native function meta::pure::functions::date::max(dates:meta::pure::metamodel::type::DateTime[1..*]):meta::pure::metamodel::type::DateTime[1];");
    public static final NativeFunctionDefinition MAX__DATE_1_MANY = signature("native function meta::pure::functions::date::max(dates:meta::pure::metamodel::type::Date[1..*]):meta::pure::metamodel::type::Date[1];");
    public static final NativeFunctionDefinition MAX__STRICT_DATE_1_MANY = signature("native function meta::pure::functions::date::max(dates:meta::pure::metamodel::type::StrictDate[1..*]):meta::pure::metamodel::type::StrictDate[1];");
    public static final NativeFunctionDefinition MIN__DATE_TIME_1_MANY = signature("native function meta::pure::functions::date::min(dates:meta::pure::metamodel::type::DateTime[1..*]):meta::pure::metamodel::type::DateTime[1];");
    public static final NativeFunctionDefinition MIN__DATE_1_MANY = signature("native function meta::pure::functions::date::min(dates:meta::pure::metamodel::type::Date[1..*]):meta::pure::metamodel::type::Date[1];");
    public static final NativeFunctionDefinition MIN__STRICT_DATE_1_MANY = signature("native function meta::pure::functions::date::min(dates:meta::pure::metamodel::type::StrictDate[1..*]):meta::pure::metamodel::type::StrictDate[1];");
    public static final NativeFunctionDefinition AVERAGE__FLOAT_MANY = signature("native function meta::pure::functions::math::average(numbers:meta::pure::metamodel::type::Float[*]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition AVERAGE__INTEGER_MANY = signature("native function meta::pure::functions::math::average(numbers:meta::pure::metamodel::type::Integer[*]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition MEDIAN__FLOAT_MANY = signature("native function meta::pure::functions::math::median(numbers:meta::pure::metamodel::type::Float[*]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition MEDIAN__INTEGER_MANY = signature("native function meta::pure::functions::math::median(numbers:meta::pure::metamodel::type::Integer[*]):meta::pure::metamodel::type::Float[1];");
    public static final NativeFunctionDefinition STD_DEV_POPULATION__NUMBER_1_MANY = signature("native function meta::pure::functions::math::stdDevPopulation(numbers:meta::pure::metamodel::type::Number[1..*]):meta::pure::metamodel::type::Number[1];");
    public static final NativeFunctionDefinition STD_DEV_SAMPLE__NUMBER_1_MANY = signature("native function meta::pure::functions::math::stdDevSample(numbers:meta::pure::metamodel::type::Number[1..*]):meta::pure::metamodel::type::Number[1];");
    public static final NativeFunctionDefinition GREATER_THAN__BOOLEAN_0_1__BOOLEAN_1 = signature("native function meta::pure::functions::boolean::greaterThan(left:meta::pure::metamodel::type::Boolean[0..1], right:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN__BOOLEAN_1__BOOLEAN_0_1 = signature("native function meta::pure::functions::boolean::greaterThan(left:meta::pure::metamodel::type::Boolean[1], right:meta::pure::metamodel::type::Boolean[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN__BOOLEAN_1__BOOLEAN_1 = signature("native function meta::pure::functions::boolean::greaterThan(left:meta::pure::metamodel::type::Boolean[1], right:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN_EQUAL__BOOLEAN_0_1__BOOLEAN_1 = signature("native function meta::pure::functions::boolean::greaterThanEqual(left:meta::pure::metamodel::type::Boolean[0..1], right:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN_EQUAL__BOOLEAN_1__BOOLEAN_0_1 = signature("native function meta::pure::functions::boolean::greaterThanEqual(left:meta::pure::metamodel::type::Boolean[1], right:meta::pure::metamodel::type::Boolean[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition GREATER_THAN_EQUAL__BOOLEAN_1__BOOLEAN_1 = signature("native function meta::pure::functions::boolean::greaterThanEqual(left:meta::pure::metamodel::type::Boolean[1], right:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN__BOOLEAN_0_1__BOOLEAN_1 = signature("native function meta::pure::functions::boolean::lessThan(left:meta::pure::metamodel::type::Boolean[0..1], right:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN__BOOLEAN_1__BOOLEAN_0_1 = signature("native function meta::pure::functions::boolean::lessThan(left:meta::pure::metamodel::type::Boolean[1], right:meta::pure::metamodel::type::Boolean[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN__BOOLEAN_1__BOOLEAN_1 = signature("native function meta::pure::functions::boolean::lessThan(left:meta::pure::metamodel::type::Boolean[1], right:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN_EQUAL__BOOLEAN_0_1__BOOLEAN_1 = signature("native function meta::pure::functions::boolean::lessThanEqual(left:meta::pure::metamodel::type::Boolean[0..1], right:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN_EQUAL__BOOLEAN_1__BOOLEAN_0_1 = signature("native function meta::pure::functions::boolean::lessThanEqual(left:meta::pure::metamodel::type::Boolean[1], right:meta::pure::metamodel::type::Boolean[0..1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition LESS_THAN_EQUAL__BOOLEAN_1__BOOLEAN_1 = signature("native function meta::pure::functions::boolean::lessThanEqual(left:meta::pure::metamodel::type::Boolean[1], right:meta::pure::metamodel::type::Boolean[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition EXECUTE_IN_DB__STRING_1__CONNECTION_STORE_1 = signature("native function meta::relational::metamodel::execute::executeInDb(sql:meta::pure::metamodel::type::String[1], connectionStore:meta::core::runtime::ConnectionStore[1]):meta::relational::metamodel::execute::ResultSet[1];");
    public static final NativeFunctionDefinition ASSERT_IS_NOT__ANY_1__ANY_1 = signature("native function meta::pure::functions::asserts::assertIsNot(notExpected:meta::pure::metamodel::type::Any[1], actual:meta::pure::metamodel::type::Any[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_IS_NOT__ANY_1__ANY_1__FN_1 = signature("native function meta::pure::functions::asserts::assertIsNot(notExpected:meta::pure::metamodel::type::Any[1], actual:meta::pure::metamodel::type::Any[1], message:meta::pure::metamodel::function::Function<{->meta::pure::metamodel::type::String[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_IS_NOT__ANY_1__ANY_1__STRING_1 = signature("native function meta::pure::functions::asserts::assertIsNot(notExpected:meta::pure::metamodel::type::Any[1], actual:meta::pure::metamodel::type::Any[1], message:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_IS_NOT__ANY_1__ANY_1__STRING_1__ANY_MANY = signature("native function meta::pure::functions::asserts::assertIsNot(notExpected:meta::pure::metamodel::type::Any[1], actual:meta::pure::metamodel::type::Any[1], formatString:meta::pure::metamodel::type::String[1], formatArgs:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_NOT_CONTAINS__ANY_MANY__ANY_1 = signature("native function meta::pure::functions::asserts::assertNotContains(collection:meta::pure::metamodel::type::Any[*], value:meta::pure::metamodel::type::Any[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_NOT_CONTAINS__ANY_MANY__ANY_1__FN_1 = signature("native function meta::pure::functions::asserts::assertNotContains(collection:meta::pure::metamodel::type::Any[*], value:meta::pure::metamodel::type::Any[1], message:meta::pure::metamodel::function::Function<{->meta::pure::metamodel::type::String[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_NOT_CONTAINS__ANY_MANY__ANY_1__STRING_1 = signature("native function meta::pure::functions::asserts::assertNotContains(collection:meta::pure::metamodel::type::Any[*], value:meta::pure::metamodel::type::Any[1], message:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_NOT_CONTAINS__ANY_MANY__ANY_1__STRING_1__ANY_MANY = signature("native function meta::pure::functions::asserts::assertNotContains(collection:meta::pure::metamodel::type::Any[*], value:meta::pure::metamodel::type::Any[1], formatString:meta::pure::metamodel::type::String[1], formatArgs:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_NOT_EQ__ANY_1__ANY_1 = signature("native function meta::pure::functions::asserts::assertNotEq(notExpected:meta::pure::metamodel::type::Any[1], actual:meta::pure::metamodel::type::Any[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_NOT_EQ__ANY_1__ANY_1__FN_1 = signature("native function meta::pure::functions::asserts::assertNotEq(notExpected:meta::pure::metamodel::type::Any[1], actual:meta::pure::metamodel::type::Any[1], message:meta::pure::metamodel::function::Function<{->meta::pure::metamodel::type::String[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_NOT_EQ__ANY_1__ANY_1__STRING_1 = signature("native function meta::pure::functions::asserts::assertNotEq(notExpected:meta::pure::metamodel::type::Any[1], actual:meta::pure::metamodel::type::Any[1], message:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_NOT_EQ__ANY_1__ANY_1__STRING_1__ANY_MANY = signature("native function meta::pure::functions::asserts::assertNotEq(notExpected:meta::pure::metamodel::type::Any[1], actual:meta::pure::metamodel::type::Any[1], formatString:meta::pure::metamodel::type::String[1], formatArgs:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_NOT_SIZE__ANY_MANY__INTEGER_1 = signature("native function meta::pure::functions::asserts::assertNotSize(collection:meta::pure::metamodel::type::Any[*], size:meta::pure::metamodel::type::Integer[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_NOT_SIZE__ANY_MANY__INTEGER_1__FN_1 = signature("native function meta::pure::functions::asserts::assertNotSize(collection:meta::pure::metamodel::type::Any[*], size:meta::pure::metamodel::type::Integer[1], message:meta::pure::metamodel::function::Function<{->meta::pure::metamodel::type::String[1]}>[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_NOT_SIZE__ANY_MANY__INTEGER_1__STRING_1 = signature("native function meta::pure::functions::asserts::assertNotSize(collection:meta::pure::metamodel::type::Any[*], size:meta::pure::metamodel::type::Integer[1], message:meta::pure::metamodel::type::String[1]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition ASSERT_NOT_SIZE__ANY_MANY__INTEGER_1__STRING_1__ANY_MANY = signature("native function meta::pure::functions::asserts::assertNotSize(collection:meta::pure::metamodel::type::Any[*], size:meta::pure::metamodel::type::Integer[1], formatString:meta::pure::metamodel::type::String[1], formatArgs:meta::pure::metamodel::type::Any[*]):meta::pure::metamodel::type::Boolean[1];");
    public static final NativeFunctionDefinition IS__ANY_1__ANY_1 = signature("native function meta::pure::functions::boolean::is(left:meta::pure::metamodel::type::Any[1], right:meta::pure::metamodel::type::Any[1]):meta::pure::metamodel::type::Boolean[1];");
    // ---- OVERLOAD GROUPS, generated: the IDENTITIES of every constant declared at one FQN, in constant order, computed once here. A lowering rule registers against these, never a bare name ----
    public static final List<com.legend.model.FunctionId> AT_ALLOY_OBJECT_REFERENCE_DECODE_OBJECT_REFERENCES_AND_GET_PK_MAP = com.legend.model.FunctionId.ofAll(DECODE_OBJECT_REFERENCES__3);
    public static final List<com.legend.model.FunctionId> AT_ALLOY_OBJECT_REFERENCE_GENERATE_OBJECT_REFERENCES = com.legend.model.FunctionId.ofAll(GENERATE_OBJECT_REFERENCES__6);
    public static final List<com.legend.model.FunctionId> AT_ALLOY_OBJECT_REFERENCE_GENERATE_OBJECT_REFERENCES_FOR_GIVEN_SET_ID = com.legend.model.FunctionId.ofAll(GENERATE_OBJECT_REFERENCES_FOR_GIVEN_SET_ID__7);
    public static final List<com.legend.model.FunctionId> AT_ALLOY_SERVICE_EXECUTION_SET_UP_DATA_SQLS = com.legend.model.FunctionId.ofAll(SET_UP_DATA_SQLS__LIST_MANY__ANY_MANY__ANY_1, SET_UP_DATA_SQLS__STRING_1__DATABASE_MANY, SET_UP_DATA_SQLS__STRING_1__ANY_MANY__ANY_1);
    public static final List<com.legend.model.FunctionId> AT_ALLOY_SERVICE_EXECUTION_SET_UP_DATA_SQLS_V2 = com.legend.model.FunctionId.ofAll(SET_UP_DATA_SQLS_V2__STRING_1__ANY_1__ANY_1);
    public static final List<com.legend.model.FunctionId> AT_ALLOY_TEST_MAY_EXECUTE_ALLOY_TEST = com.legend.model.FunctionId.ofAll(MAY_EXECUTE_ALLOY_TEST);
    public static final List<com.legend.model.FunctionId> AT_CORE_RUNTIME_CONNECTION_BY_ELEMENT = com.legend.model.FunctionId.ofAll(CONNECTION_BY_ELEMENT__RUNTIME_1__STORE_1);
    public static final List<com.legend.model.FunctionId> AT_CORE_RUNTIME_CURRENT_USER_ID = com.legend.model.FunctionId.ofAll(CORE_CURRENT_USER_ID__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_JSON_GET_VALUE = com.legend.model.FunctionId.ofAll(GET_VALUE__JSON_OBJECT_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_JSON_PARSE_JSON = com.legend.model.FunctionId.ofAll(PARSE_JSON__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_JSON_TDS_TO_JSONKEY_VALUE_OBJECT_STRING = com.legend.model.FunctionId.ofAll(TDS_TO_JSON_KEY_VALUE_OBJECT_STRING__TDS_1);
    public static final List<com.legend.model.FunctionId> AT_JSON_TO_COMPACT_JSONSTRING = com.legend.model.FunctionId.ofAll(TO_COMPACT_JSON_STRING);
    public static final List<com.legend.model.FunctionId> AT_JSON_TO_JSON = com.legend.model.FunctionId.ofAll(TO_JSON__ANY_M);
    public static final List<com.legend.model.FunctionId> AT_JSON_TO_PRETTY_JSONSTRING = com.legend.model.FunctionId.ofAll(TO_PRETTY_JSON_STRING);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_EXECUTE_LEGEND_QUERY = com.legend.model.FunctionId.ofAll(EXECUTE_LEGEND_QUERY__FN_1__PAIR_MANY__EXTENSION_MANY, EXECUTE_LEGEND_QUERY__FN_1__PAIR_MANY__EXECUTION_CONTEXT_1__EXTENSION_MANY);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_ACOS_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(ACOS_AS_THE_DATABASE__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_ADJUST_TEMPORAL = com.legend.model.FunctionId.ofAll(ADJUST_TEMPORAL__DATE_1__INTEGER_1__DURATION_UNIT_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_AS_OF_JOIN_WITH_PREFIX = com.legend.model.FunctionId.ofAll(AS_OF_JOIN_WITH_PREFIX__RELATION_1__RELATION_1__FUNCTION_1__FUNCTION_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_ASIN_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(ASIN_AS_THE_DATABASE__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_ASOR_DECODE_PK_MAP = com.legend.model.FunctionId.ofAll(ASOR_DECODE_PK_MAP__STRING_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_ASOR_PK_VALUE = com.legend.model.FunctionId.ofAll(ASOR_PK_VALUE__STRING_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_ASSERT_RAISE = com.legend.model.FunctionId.ofAll(ASSERT_RAISE__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_AT_TIME = com.legend.model.FunctionId.ofAll(AT_TIME__DATE_1__STRICT_TIME_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_BARE_DECIMAL_OF_THE_DATABASE = com.legend.model.FunctionId.ofAll(BARE_DECIMAL_OF_THE_DATABASE__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_BIT_SHIFT_LEFT_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(BIT_SHIFT_LEFT_AS_THE_DATABASE__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_BIT_SHIFT_RIGHT_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(BIT_SHIFT_RIGHT_AS_THE_DATABASE__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_CAST_AS_DECLARED = com.legend.model.FunctionId.ofAll(CAST_AS_DECLARED__ANY_01__T_1, CAST_AS_DECLARED__ANY_01);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_CAST_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(CAST_AS_THE_DATABASE__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_CELL_TEXT = com.legend.model.FunctionId.ofAll(CELL_TEXT__STRING_0_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_CELL_TEXT_WRITING_EMPTY = com.legend.model.FunctionId.ofAll(CELL_TEXT_WRITING_EMPTY__STRING_0_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_CONTAINS_AS_WRITTEN = com.legend.model.FunctionId.ofAll(CONTAINS_AS_WRITTEN__ANY_MANY__ANY_1, CONTAINS_AS_WRITTEN__Z_MANY__Z_1__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_CONTAINS_AS_WRITTEN_IN_PLACE = com.legend.model.FunctionId.ofAll(CONTAINS_AS_WRITTEN_IN_PLACE__ANY_MANY__ANY_1, CONTAINS_AS_WRITTEN_IN_PLACE__Z_MANY__Z_1__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_CONVERT_DATE_FORMAT = com.legend.model.FunctionId.ofAll(CONVERT_DATE_FORMAT__STRING_0_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_CONVERT_DATE_TIME_FORMAT = com.legend.model.FunctionId.ofAll(CONVERT_DATE_TIME_FORMAT__STRING_0_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_CONVERT_TIME_ZONE_FORMAT = com.legend.model.FunctionId.ofAll(CONVERT_TIME_ZONE_FORMAT__DATE_0_1__STRING_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_DATE_DIFF_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(DATE_DIFF_AS_THE_DATABASE__DATE_1__DATE_1__DURATION_UNIT_1, DATE_DIFF_AS_THE_DATABASE__DATE_0_1__DATE_0_1__DURATION_UNIT_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_DATE_DIFF_OF_THE_DATABASE = com.legend.model.FunctionId.ofAll(DATE_DIFF_OF_THE_DATABASE__DATE_1__DATE_1__DURATION_UNIT_1, DATE_DIFF_OF_THE_DATABASE__DATE_0_1__DATE_0_1__DURATION_UNIT_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_DATE_TIME_OF_TEXT = com.legend.model.FunctionId.ofAll(DATE_TIME_OF_TEXT__STRING_0_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_DATE_TIME_TEXT_AS_PURE = com.legend.model.FunctionId.ofAll(DATE_TIME_TEXT_AS_PURE__DATE_TIME_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_DATE_TIME_TEXT_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(DATE_TIME_TEXT_AS_THE_DATABASE__DATE_TIME_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_DATE_TIME_TEXT_OF_THE_DATABASE = com.legend.model.FunctionId.ofAll(DATE_TIME_TEXT_OF_THE_DATABASE__DATE_TIME_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_DELETE = com.legend.model.FunctionId.ofAll(DELETE__ACCESSOR_1__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_DELETE_INSTANCES = com.legend.model.FunctionId.ofAll(DELETE_INSTANCES__RELATION_1__CLASS_1__COL_SPEC_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_DIVIDE_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(DIVIDE_AS_THE_DATABASE__NUMBER_1__NUMBER_1, DIVIDE_AS_THE_DATABASE__DECIMAL_1__DECIMAL_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_DIVIDE_ROUND = com.legend.model.FunctionId.ofAll(DIVIDE_ROUND__NUMBER_1__NUMBER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_ELEMENT_ID = com.legend.model.FunctionId.ofAll(ELEMENT_ID__ANY_0_1, ELEMENT_ID__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_EMA = com.legend.model.FunctionId.ofAll(LITE_EMA__NUMBER_MANY__FLOAT_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_EQ_AS_WRITTEN = com.legend.model.FunctionId.ofAll(EQ_AS_WRITTEN__ANY_1__ANY_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_EQUAL_AS_WRITTEN = com.legend.model.FunctionId.ofAll(EQUAL_AS_WRITTEN__ANY_MANY__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_EQUAL_AS_WRITTEN_IN_PLACE = com.legend.model.FunctionId.ofAll(EQUAL_AS_WRITTEN_IN_PLACE__ANY_MANY__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_EQUAL_OF_THE_DATABASE = com.legend.model.FunctionId.ofAll(EQUAL_OF_THE_DATABASE__ANY_MANY__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS = com.legend.model.FunctionId.ofAll(EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS__STRING_1__CONN_1__INTEGER_1__INTEGER_1, EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS__STRING_1__CONN_1, EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS__STRING_1__CONNECTION_STORE_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_FLOAT_CAST_OF_THE_DATABASE = com.legend.model.FunctionId.ofAll(FLOAT_CAST_OF_THE_DATABASE__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_FLOAT_TEXT_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(FLOAT_TEXT_AS_THE_DATABASE__FLOAT_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_FLOAT_TEXT_OF_THE_DATABASE = com.legend.model.FunctionId.ofAll(FLOAT_TEXT_OF_THE_DATABASE__FLOAT_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_FLOAT_TEXT_OF_THE_DATABASES_DOUBLE = com.legend.model.FunctionId.ofAll(FLOAT_TEXT_OF_THE_DATABASES_DOUBLE__FLOAT_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_FORMAT_AS_PURE = com.legend.model.FunctionId.ofAll(FORMAT_AS_PURE__STRING_1__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_GREATER_THAN = com.legend.model.FunctionId.ofAll(GREATER_THAN_ANY__ANY_1__ANY_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_GREATER_THAN_AS_WRITTEN = com.legend.model.FunctionId.ofAll(GREATER_THAN_AS_WRITTEN__ANY_0_1__ANY_0_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_GREATER_THAN_EQUAL = com.legend.model.FunctionId.ofAll(GREATER_THAN_EQUAL_ANY__ANY_1__ANY_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_GREATER_THAN_EQUAL_AS_WRITTEN = com.legend.model.FunctionId.ofAll(GREATER_THAN_EQUAL_AS_WRITTEN__ANY_0_1__ANY_0_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_GREATEST_KEEPING_TIES = com.legend.model.FunctionId.ofAll(GREATEST_KEEPING_TIES__T_MANY, GREATEST_KEEPING_TIES__T_1_MANY);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_GROUP_BY_COMPUTED_KEYS = com.legend.model.FunctionId.ofAll(GROUP_BY_COMPUTED_KEYS__RELATION_1__FUNC_COL_SPEC_ARRAY_1__AGG_COL_SPEC_1, GROUP_BY_COMPUTED_KEYS__RELATION_1__FUNC_COL_SPEC_ARRAY_1__AGG_COL_SPEC_ARRAY_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_GROUP_BY_OVER_INSTANCES = com.legend.model.FunctionId.ofAll(GROUP_BY_OVER_INSTANCES__C_MANY__FUNC_COL_SPEC_ARRAY_1__AGG_COL_SPEC_1, GROUP_BY_OVER_INSTANCES__C_MANY__FUNC_COL_SPEC_ARRAY_1__AGG_COL_SPEC_ARRAY_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_HAS_SAME_ELEMENTS = com.legend.model.FunctionId.ofAll(HAS_SAME_ELEMENTS__ANY_MANY__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_IN_AS_WRITTEN = com.legend.model.FunctionId.ofAll(IN_AS_WRITTEN__ANY_1__ANY_MANY, IN_AS_WRITTEN__ANY_0_1__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_IN_AS_WRITTEN_IN_PLACE = com.legend.model.FunctionId.ofAll(IN_AS_WRITTEN_IN_PLACE__ANY_1__ANY_MANY, IN_AS_WRITTEN_IN_PLACE__ANY_0_1__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_IN_RELATION_AS_WRITTEN = com.legend.model.FunctionId.ofAll(IN_RELATION_AS_WRITTEN__U_0_1__RELATION_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_IN_RELATION_AS_WRITTEN_IN_PLACE = com.legend.model.FunctionId.ofAll(IN_RELATION_AS_WRITTEN_IN_PLACE__U_0_1__RELATION_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_INDEX_OF_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(INDEX_OF_AS_THE_DATABASE__STRING_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_INDEX_OF_AS_WRITTEN = com.legend.model.FunctionId.ofAll(INDEX_OF_AS_WRITTEN__T_MANY__T_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_INLINE_VIEW = com.legend.model.FunctionId.ofAll(INLINE_VIEW__RELATION_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_INSTANT_IN = com.legend.model.FunctionId.ofAll(INSTANT_IN__DATE_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_INTEGER_CAST_OF_THE_DATABASE = com.legend.model.FunctionId.ofAll(INTEGER_CAST_OF_THE_DATABASE__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_IS_DISTINCT_FROM = com.legend.model.FunctionId.ofAll(IS_DISTINCT_FROM__ANY_1__ANY_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_IS_KIND = com.legend.model.FunctionId.ofAll(IS_KIND__VARIANT_0_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_IS_NUMERIC = com.legend.model.FunctionId.ofAll(IS_NUMERIC__STRING_0_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_IS_NUMERIC_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(IS_NUMERIC_AS_THE_DATABASE__STRING_0_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_JOIN_SLOT = com.legend.model.FunctionId.ofAll(JOIN_SLOT__RELATION_1__FUNC_COL_SPEC_1__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_JOIN_WITH_PREFIX = com.legend.model.FunctionId.ofAll(JOIN_WITH_PREFIX__RELATION_1__RELATION_1__JOIN_KIND_1__FUNCTION_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_LEAST_KEEPING_TIES = com.legend.model.FunctionId.ofAll(LEAST_KEEPING_TIES__T_MANY, LEAST_KEEPING_TIES__T_1_MANY);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_LEGACY_ASSOC_PREDICATE = com.legend.model.FunctionId.ofAll(LEGACY_ASSOC_PREDICATE__A_1__B_1__RELATION_1__RELATION_1__FUNCTION_1, LEGACY_ASSOC_PREDICATE__A_1__B_1__STRING_1__STRING_1__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_LEGACY_LOCAL_PROPERTY = com.legend.model.FunctionId.ofAll(LEGACY_LOCAL_PROPERTY__ANY_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_LEGACY_NAVIGATE = com.legend.model.FunctionId.ofAll(LEGACY_NAVIGATE__RELATION_1__FUNC_COL_SPEC_1__RELATION_1__FUNCTION_1, LEGACY_NAVIGATE__RELATION_1__FUNC_COL_SPEC_1__RELATION_1__FUNCTION_1__FUNCTION_1, LEGACY_NAVIGATE__RELATION_1__FUNC_COL_SPEC_1__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_LESS_THAN = com.legend.model.FunctionId.ofAll(LESS_THAN_ANY__ANY_1__ANY_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_LESS_THAN_AS_WRITTEN = com.legend.model.FunctionId.ofAll(LESS_THAN_AS_WRITTEN__ANY_0_1__ANY_0_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_LESS_THAN_EQUAL = com.legend.model.FunctionId.ofAll(LESS_THAN_EQUAL_ANY__ANY_1__ANY_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_LESS_THAN_EQUAL_AS_WRITTEN = com.legend.model.FunctionId.ofAll(LESS_THAN_EQUAL_AS_WRITTEN__ANY_0_1__ANY_0_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_LINK = com.legend.model.FunctionId.ofAll(LINK__RELATION_1__CLASS_1__COL_SPEC_1__COL_SPEC_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_LOCAL_IN = com.legend.model.FunctionId.ofAll(LOCAL_IN__DATE_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_MAKE_STRING_WRITING_EMPTY = com.legend.model.FunctionId.ofAll(MAKE_STRING_WRITING_EMPTY__ANY_MANY__STRING_1, MAKE_STRING_WRITING_EMPTY__ANY_MANY__STRING_1__STRING_1, MAKE_STRING_WRITING_EMPTY__ANY_MANY__STRING_1__STRING_1__STRING_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_MAX_BY = com.legend.model.FunctionId.ofAll(LITE_MAX_BY__ROW_MAPPER_MANY);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_MAX_KEEPING_TIES = com.legend.model.FunctionId.ofAll(MAX_KEEPING_TIES__T_MANY, MAX_KEEPING_TIES__T_1_MANY, MAX_KEEPING_TIES__T_1__T_1, MAX_KEEPING_TIES__T_1_MANY__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_MAX_OF_TWO_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(MAX_OF_TWO_AS_THE_DATABASE__NUMBER_1__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_MERGE = com.legend.model.FunctionId.ofAll(MERGE__RELATION_1__ACCESSOR_1__COL_SPEC_ARRAY_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_MERGE_INSTANCES = com.legend.model.FunctionId.ofAll(MERGE_INSTANCES__RELATION_1__CLASS_1__COL_SPEC_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_MIN_AS_AFOLD = com.legend.model.FunctionId.ofAll(MIN_AS_A_FOLD__T_MANY, MIN_AS_A_FOLD__T_1_MANY, MIN_AS_A_FOLD__T_1__T_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_MIN_AS_ASORT = com.legend.model.FunctionId.ofAll(MIN_AS_A_SORT__T_MANY, MIN_AS_A_SORT__T_1_MANY, MIN_AS_A_SORT__T_1_MANY__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_MIN_BY = com.legend.model.FunctionId.ofAll(LITE_MIN_BY__ROW_MAPPER_MANY);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_MIN_OF_TWO_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(MIN_OF_TWO_AS_THE_DATABASE__NUMBER_1__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_NAVIGATE = com.legend.model.FunctionId.ofAll(NAVIGATE__RELATION_1__FUNC_COL_SPEC_1__FUNCTION_1, NAVIGATE__C_MANY__FUNC_COL_SPEC_1__FUNCTION_1, NAVIGATE__T_MANY__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_NOT_EQUAL_ANSI = com.legend.model.FunctionId.ofAll(NOT_EQUAL_ANSI__ANY_1__ANY_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_OTHERWISE = com.legend.model.FunctionId.ofAll(OTHERWISE__T_1__T_0_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_PARSE_DATE_FORMAT = com.legend.model.FunctionId.ofAll(PARSE_DATE_FORMAT__STRING_0_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_PARSE_FLOAT_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(PARSE_FLOAT_AS_THE_DATABASE__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_PARSE_INTEGER_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(PARSE_INTEGER_AS_THE_DATABASE__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_PARSE_JSON_LENIENTLY = com.legend.model.FunctionId.ofAll(PARSE_JSON_LENIENTLY__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_POSITION_OF_THE_DATABASE = com.legend.model.FunctionId.ofAll(POSITION_OF_THE_DATABASE__STRING_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_QUOTIENT = com.legend.model.FunctionId.ofAll(QUOTIENT__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_QUOTIENT_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(QUOTIENT_AS_THE_DATABASE__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_RANGE_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(RANGE_AS_THE_DATABASE__INTEGER_1__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_READ = com.legend.model.FunctionId.ofAll(READ__T_1__COL_SPEC_1, READ__T_1__COL_SPEC_ARRAY_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_RECURSE = com.legend.model.FunctionId.ofAll(RECURSE__RELATION_1__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_REM_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(REM_AS_THE_DATABASE__NUMBER_1__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_REMOVE_DUPLICATES_AS_WRITTEN = com.legend.model.FunctionId.ofAll(REMOVE_DUPLICATES_AS_WRITTEN__T_MANY, REMOVE_DUPLICATES_AS_WRITTEN__T_MANY__FUNCTION_0_1__FUNCTION_0_1, REMOVE_DUPLICATES_AS_WRITTEN__T_MANY__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_ROUND_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(ROUND_AS_THE_DATABASE__DECIMAL_1__INTEGER_1, ROUND_AS_THE_DATABASE__FLOAT_1__INTEGER_1, ROUND_AS_THE_DATABASE__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_ROUND_OF_THE_DATABASE = com.legend.model.FunctionId.ofAll(ROUND_OF_THE_DATABASE__DECIMAL_1__INTEGER_1, ROUND_OF_THE_DATABASE__FLOAT_1__INTEGER_1, ROUND_OF_THE_DATABASE__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_ROUTE = com.legend.model.FunctionId.ofAll(ROUTE__C_MANY__RELATION_1__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_SLICE_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(SLICE_AS_THE_DATABASE__T_MANY__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_SORT_KEEPING_TIES = com.legend.model.FunctionId.ofAll(SORT_KEEPING_TIES__T_m);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_SOURCE_URL = com.legend.model.FunctionId.ofAll(SOURCE_URL__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_SPLIT_PART_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(SPLIT_PART_AS_THE_DATABASE__STRING_0_1__STRING_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_SPLIT_PART_OF_THE_DATABASE = com.legend.model.FunctionId.ofAll(SPLIT_PART_OF_THE_DATABASE__STRING_0_1__STRING_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_SQL_POSITION = com.legend.model.FunctionId.ofAll(SQL_POSITION__STRING_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_SQL_SUBSTRING = com.legend.model.FunctionId.ofAll(SQL_SUBSTRING__STRING_1__INTEGER_1, SQL_SUBSTRING__STRING_1__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_SQL_TRIM = com.legend.model.FunctionId.ofAll(SQL_TRIM__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_SQRT_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(SQRT_AS_THE_DATABASE__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_STAGE = com.legend.model.FunctionId.ofAll(STAGE__RELATION_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_SUBSTR_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(SUBSTR_AS_THE_DATABASE__STRING_1__INTEGER_1, SUBSTR_AS_THE_DATABASE__STRING_1__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_SUBSTR_OF_THE_DATABASE = com.legend.model.FunctionId.ofAll(SUBSTR_OF_THE_DATABASE__STRING_1__INTEGER_1, SUBSTR_OF_THE_DATABASE__STRING_1__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_SUBSTRING_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(SUBSTRING_AS_THE_DATABASE__STRING_1__INTEGER_1, SUBSTRING_AS_THE_DATABASE__STRING_1__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_SUBSTRING_OF_THE_DATABASE = com.legend.model.FunctionId.ofAll(SUBSTRING_OF_THE_DATABASE__STRING_1__INTEGER_1, SUBSTRING_OF_THE_DATABASE__STRING_1__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_TDS = com.legend.model.FunctionId.ofAll(TDS__STRING_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_TDS_CONTAINS_AS_WRITTEN = com.legend.model.FunctionId.ofAll(TDS_CONTAINS_AS_WRITTEN__T_1__FUNCTION_MANY__TDS_1, TDS_CONTAINS_AS_WRITTEN__T_1__FUNCTION_MANY__STRING_MANY__TDS_1__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_TDS_CONTAINS_AS_WRITTEN_IN_PLACE = com.legend.model.FunctionId.ofAll(TDS_CONTAINS_AS_WRITTEN_IN_PLACE__T_1__FUNCTION_MANY__TDS_1, TDS_CONTAINS_AS_WRITTEN_IN_PLACE__T_1__FUNCTION_MANY__STRING_MANY__TDS_1__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_TEXT_HAS_NO_CASED_LETTER = com.legend.model.FunctionId.ofAll(TEXT_HAS_NO_CASED_LETTER__STRING_0_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_TEXT_IS_PLAIN_DECIMAL = com.legend.model.FunctionId.ofAll(TEXT_IS_PLAIN_DECIMAL__STRING_0_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_TIME_OF = com.legend.model.FunctionId.ofAll(TIME_OF__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_TIME_OF_TEXT = com.legend.model.FunctionId.ofAll(TIME_OF_TEXT__STRING_0_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_TO_DECIMAL_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(TO_DECIMAL_AS_THE_DATABASE__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_TO_ONE_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(TO_ONE_AS_THE_DATABASE__T_MANY, TO_ONE_AS_THE_DATABASE__T_MANY__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_TO_ONE_OF_EMPTY_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(TO_ONE_OF_EMPTY_AS_THE_DATABASE__T_MANY);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_TRIM_AS_THE_DATABASE = com.legend.model.FunctionId.ofAll(TRIM_AS_THE_DATABASE__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_TRIM_OF_THE_DATABASE = com.legend.model.FunctionId.ofAll(TRIM_OF_THE_DATABASE__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_TRUST_ONE = com.legend.model.FunctionId.ofAll(TRUST_ONE__T_MANY);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_TUPLE = com.legend.model.FunctionId.ofAll(TUPLE__ANY_1__ANY_1, TUPLE__ANY_1__ANY_1__ANY_1, TUPLE__ANY_1__ANY_1__ANY_1__ANY_1, TUPLE__ANY_1__ANY_1__ANY_1__ANY_1__ANY_1, TUPLE__ANY_1__ANY_1__ANY_1__ANY_1__ANY_1__ANY_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_TYPE_AS_DECLARED = com.legend.model.FunctionId.ofAll(TYPE_AS_DECLARED__ANY_01__T_1, TYPE_AS_DECLARED__ANY_01);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_TYPE_RAISE = com.legend.model.FunctionId.ofAll(TYPE_RAISE__STRING_1__STRING_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_UNLINK = com.legend.model.FunctionId.ofAll(UNLINK__RELATION_1__CLASS_1__COL_SPEC_1__COL_SPEC_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_UPDATE = com.legend.model.FunctionId.ofAll(UPDATE__ACCESSOR_1__FUNCTION_1__FUNC_COL_SPEC_ARRAY_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_WITHOUT = com.legend.model.FunctionId.ofAll(WITHOUT__RELATION_1__COL_SPEC_1, WITHOUT__RELATION_1__COL_SPEC_ARRAY_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_LITE_WRITE_INSTANCES = com.legend.model.FunctionId.ofAll(WRITE_INSTANCES__RELATION_1__CLASS_1__COL_SPEC_1);
    public static final List<com.legend.model.FunctionId> AT_LEGEND_TEST_MAY_EXECUTE_LEGEND_TEST = com.legend.model.FunctionId.ofAll(MAY_EXECUTE_LEGEND_TEST);
    public static final List<com.legend.model.FunctionId> AT_ALLOY_CONNECTIONS_RELATIONAL_MAPPER_POST_PROCESSOR = com.legend.model.FunctionId.ofAll(RELATIONAL_MAPPER_PP);
    public static final List<com.legend.model.FunctionId> AT_EXECUTION_PLAN_EXECUTE = com.legend.model.FunctionId.ofAll(EXECUTION_PLAN_EXECUTE__EXECUTION_PLAN_1__ANY_MANY__EXTENSION_MANY);
    public static final List<com.legend.model.FunctionId> AT_EXECUTION_PLAN_EXECUTION_PLAN = com.legend.model.FunctionId.ofAll(EXECUTION_PLAN__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__EXTENSION_MANY, EXECUTION_PLAN__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__BOOLEAN_1__EXTENSION_MANY, EXECUTION_PLAN__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__EXTENSION_MANY__DEBUG_CONTEXT_1, EXECUTION_PLAN__FUNCTION_DEFINITION_1__EXTENSION_MANY, EXECUTION_PLAN__FUNCTION_DEFINITION_1__EXECUTION_CONTEXT_1__EXTENSION_MANY, EXECUTION_PLAN__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__EXECUTION_CONTEXT_1__EXTENSION_MANY);
    public static final List<com.legend.model.FunctionId> AT_EXECUTION_PLAN_FEATURE_FLAG_WITH_FEATURE_FLAGS = com.legend.model.FunctionId.ofAll(WITH_FEATURE_FLAGS__T_MANY__ENUM_MANY);
    public static final List<com.legend.model.FunctionId> AT_EXECUTION_PLAN_TO_STRING_PLAN_TO_STRING = com.legend.model.FunctionId.ofAll(PLAN_TO_STRING__EXECUTION_PLAN_1__EXTENSION_MANY);
    public static final List<com.legend.model.FunctionId> AT_EXECUTION_PLAN_TO_STRING_PLAN_TO_STRING_WITHOUT_FORMATTING = com.legend.model.FunctionId.ofAll(PLAN_TO_STRING_WITHOUT_FORMATTING__EXECUTION_PLAN_1__EXTENSION_MANY);
    public static final List<com.legend.model.FunctionId> AT_ASSERTS_ASSERT = com.legend.model.FunctionId.ofAll(ASSERT__BOOLEAN_1, ASSERT__BOOLEAN_1__STRING_1, ASSERT__BOOLEAN_1__FN_1, ASSERT__BOOLEAN_1__STRING_1__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_ASSERTS_ASSERT_CONTAINS = com.legend.model.FunctionId.ofAll(ASSERT_CONTAINS__ANY_MANY__ANY_1, ASSERT_CONTAINS__ANY_MANY__ANY_1__STRING_1, ASSERT_CONTAINS__ANY_MANY__ANY_1__STRING_1__ANY_MANY, ASSERT_CONTAINS__ANY_MANY__ANY_1__FN_1);
    public static final List<com.legend.model.FunctionId> AT_ASSERTS_ASSERT_EMPTY = com.legend.model.FunctionId.ofAll(ASSERT_EMPTY__ANY_MANY, ASSERT_EMPTY__ANY_MANY__STRING_1, ASSERT_EMPTY__ANY_MANY__STRING_1__ANY_MANY, ASSERT_EMPTY__ANY_MANY__FN_1);
    public static final List<com.legend.model.FunctionId> AT_ASSERTS_ASSERT_EQ = com.legend.model.FunctionId.ofAll(ASSERT_EQ__ANY_1__ANY_1, ASSERT_EQ__ANY_1__ANY_1__STRING_1, ASSERT_EQ__ANY_1__ANY_1__STRING_1__ANY_MANY, ASSERT_EQ__ANY_1__ANY_1__FN_1);
    public static final List<com.legend.model.FunctionId> AT_ASSERTS_ASSERT_EQ_WITHIN_TOLERANCE = com.legend.model.FunctionId.ofAll(ASSERT_EQ_WITHIN_TOLERANCE__NUMBER_1__NUMBER_1__NUMBER_1, ASSERT_EQ_WITHIN_TOLERANCE__N_1__N_1__N_1__STRING_1, ASSERT_EQ_WITHIN_TOLERANCE__N_1__N_1__N_1__STRING_1__ANY_MANY, ASSERT_EQ_WITHIN_TOLERANCE__N_1__N_1__N_1__FN_1);
    public static final List<com.legend.model.FunctionId> AT_ASSERTS_ASSERT_EQUALS = com.legend.model.FunctionId.ofAll(ASSERT_EQUALS__ANY_MANY__ANY_MANY, ASSERT_EQUALS__ANY_MANY__ANY_MANY__STRING_1, ASSERT_EQUALS__ANY_MANY__ANY_MANY__STRING_1__ANY_MANY, ASSERT_EQUALS__ANY_MANY__ANY_MANY__FN_1);
    public static final List<com.legend.model.FunctionId> AT_ASSERTS_ASSERT_ERROR = com.legend.model.FunctionId.ofAll(ASSERT_ERROR__MATCHER, ASSERT_ERROR__FN_1__STRING_1, ASSERT_ERROR__FN_1__STRING_1__INTEGER_01__INTEGER_01);
    public static final List<com.legend.model.FunctionId> AT_ASSERTS_ASSERT_FALSE = com.legend.model.FunctionId.ofAll(ASSERT_FALSE__BOOLEAN_1, ASSERT_FALSE__BOOLEAN_1__STRING_1, ASSERT_FALSE__BOOLEAN_1__STRING_1__ANY_MANY, ASSERT_FALSE__BOOLEAN_1__FN_1);
    public static final List<com.legend.model.FunctionId> AT_ASSERTS_ASSERT_INSTANCE_OF = com.legend.model.FunctionId.ofAll(ASSERT_INSTANCE_OF__ANY_1__TYPE_1, ASSERT_INSTANCE_OF__ANY_1__TYPE_1__STRING_1, ASSERT_INSTANCE_OF__ANY_1__TYPE_1__STRING_1__ANY_MANY, ASSERT_INSTANCE_OF__ANY_1__TYPE_1__FN_1);
    public static final List<com.legend.model.FunctionId> AT_ASSERTS_ASSERT_IS = com.legend.model.FunctionId.ofAll(ASSERT_IS__ANY_1__ANY_1, ASSERT_IS__ANY_1__ANY_1__STRING_1, ASSERT_IS__ANY_1__ANY_1__STRING_1__ANY_MANY, ASSERT_IS__ANY_1__ANY_1__FN_1);
    public static final List<com.legend.model.FunctionId> AT_ASSERTS_ASSERT_IS_NOT = com.legend.model.FunctionId.ofAll(ASSERT_IS_NOT__ANY_1__ANY_1, ASSERT_IS_NOT__ANY_1__ANY_1__FN_1, ASSERT_IS_NOT__ANY_1__ANY_1__STRING_1, ASSERT_IS_NOT__ANY_1__ANY_1__STRING_1__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_ASSERTS_ASSERT_JSON_STRINGS_EQUAL = com.legend.model.FunctionId.ofAll(ASSERT_JSON_STRINGS_EQUAL__STRING_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_ASSERTS_ASSERT_NOT_CONTAINS = com.legend.model.FunctionId.ofAll(ASSERT_NOT_CONTAINS__ANY_MANY__ANY_1, ASSERT_NOT_CONTAINS__ANY_MANY__ANY_1__FN_1, ASSERT_NOT_CONTAINS__ANY_MANY__ANY_1__STRING_1, ASSERT_NOT_CONTAINS__ANY_MANY__ANY_1__STRING_1__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_ASSERTS_ASSERT_NOT_EMPTY = com.legend.model.FunctionId.ofAll(ASSERT_NOT_EMPTY__ANY_MANY, ASSERT_NOT_EMPTY__ANY_MANY__STRING_1, ASSERT_NOT_EMPTY__ANY_MANY__STRING_1__ANY_MANY, ASSERT_NOT_EMPTY__ANY_MANY__FN_1);
    public static final List<com.legend.model.FunctionId> AT_ASSERTS_ASSERT_NOT_EQ = com.legend.model.FunctionId.ofAll(ASSERT_NOT_EQ__ANY_1__ANY_1, ASSERT_NOT_EQ__ANY_1__ANY_1__FN_1, ASSERT_NOT_EQ__ANY_1__ANY_1__STRING_1, ASSERT_NOT_EQ__ANY_1__ANY_1__STRING_1__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_ASSERTS_ASSERT_NOT_EQUALS = com.legend.model.FunctionId.ofAll(ASSERT_NOT_EQUALS__ANY_MANY__ANY_MANY, ASSERT_NOT_EQUALS__ANY_MANY__ANY_MANY__STRING_1, ASSERT_NOT_EQUALS__ANY_MANY__ANY_MANY__STRING_1__ANY_MANY, ASSERT_NOT_EQUALS__ANY_MANY__ANY_MANY__FN_1);
    public static final List<com.legend.model.FunctionId> AT_ASSERTS_ASSERT_NOT_SIZE = com.legend.model.FunctionId.ofAll(ASSERT_NOT_SIZE__ANY_MANY__INTEGER_1, ASSERT_NOT_SIZE__ANY_MANY__INTEGER_1__FN_1, ASSERT_NOT_SIZE__ANY_MANY__INTEGER_1__STRING_1, ASSERT_NOT_SIZE__ANY_MANY__INTEGER_1__STRING_1__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_ASSERTS_ASSERT_SAME_ELEMENTS = com.legend.model.FunctionId.ofAll(ASSERT_SAME_ELEMENTS__ANY_MANY__ANY_MANY, ASSERT_SAME_ELEMENTS__ANY_MANY__ANY_MANY__STRING_1, ASSERT_SAME_ELEMENTS__ANY_MANY__ANY_MANY__STRING_1__ANY_MANY, ASSERT_SAME_ELEMENTS__ANY_MANY__ANY_MANY__FN_1);
    public static final List<com.legend.model.FunctionId> AT_ASSERTS_ASSERT_SIZE = com.legend.model.FunctionId.ofAll(ASSERT_SIZE__ANY_MANY__INTEGER_1, ASSERT_SIZE__ANY_MANY__INTEGER_1__STRING_1, ASSERT_SIZE__ANY_MANY__INTEGER_1__STRING_1__ANY_MANY, ASSERT_SIZE__ANY_MANY__INTEGER_1__FN_1);
    public static final List<com.legend.model.FunctionId> AT_ASSERTS_FAIL = com.legend.model.FunctionId.ofAll(FAIL, FAIL__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_BOOLEAN_AND = com.legend.model.FunctionId.ofAll(AND__BOOLEAN_1__BOOLEAN_1);
    public static final List<com.legend.model.FunctionId> AT_BOOLEAN_BETWEEN = com.legend.model.FunctionId.ofAll(BETWEEN__NUMBER, BETWEEN__STRING, BETWEEN__DATE);
    public static final List<com.legend.model.FunctionId> AT_BOOLEAN_EQ = com.legend.model.FunctionId.ofAll(EQ__ANY_1__ANY_1);
    public static final List<com.legend.model.FunctionId> AT_BOOLEAN_EQUAL = com.legend.model.FunctionId.ofAll(EQUAL__ANY_MANY__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_BOOLEAN_GREATER_THAN = com.legend.model.FunctionId.ofAll(GREATER_THAN__DATE_0_1__DATE_0_1, GREATER_THAN__DATE_0_1__DATE_1, GREATER_THAN__DATE_1__DATE_0_1, GREATER_THAN__DATE_1__DATE_1, GREATER_THAN__NUMBER_0_1__NUMBER_0_1, GREATER_THAN__NUMBER_0_1__NUMBER_1, GREATER_THAN__NUMBER_1__NUMBER_0_1, GREATER_THAN__NUMBER_1__NUMBER_1, GREATER_THAN__STRING_0_1__STRING_0_1, GREATER_THAN__STRING_0_1__STRING_1, GREATER_THAN__STRING_1__STRING_0_1, GREATER_THAN__STRING_1__STRING_1, GREATER_THAN__BOOLEAN_0_1__BOOLEAN_0_1, GREATER_THAN__BOOLEAN_0_1__BOOLEAN_1, GREATER_THAN__BOOLEAN_1__BOOLEAN_0_1, GREATER_THAN__BOOLEAN_1__BOOLEAN_1);
    public static final List<com.legend.model.FunctionId> AT_BOOLEAN_GREATER_THAN_EQUAL = com.legend.model.FunctionId.ofAll(GREATER_THAN_EQUAL__DATE_0_1__DATE_0_1, GREATER_THAN_EQUAL__DATE_0_1__DATE_1, GREATER_THAN_EQUAL__DATE_1__DATE_0_1, GREATER_THAN_EQUAL__DATE_1__DATE_1, GREATER_THAN_EQUAL__NUMBER_0_1__NUMBER_0_1, GREATER_THAN_EQUAL__NUMBER_0_1__NUMBER_1, GREATER_THAN_EQUAL__NUMBER_1__NUMBER_0_1, GREATER_THAN_EQUAL__NUMBER_1__NUMBER_1, GREATER_THAN_EQUAL__STRING_0_1__STRING_0_1, GREATER_THAN_EQUAL__STRING_0_1__STRING_1, GREATER_THAN_EQUAL__STRING_1__STRING_0_1, GREATER_THAN_EQUAL__STRING_1__STRING_1, GREATER_THAN_EQUAL__BOOLEAN_0_1__BOOLEAN_0_1, GREATER_THAN_EQUAL__BOOLEAN_0_1__BOOLEAN_1, GREATER_THAN_EQUAL__BOOLEAN_1__BOOLEAN_0_1, GREATER_THAN_EQUAL__BOOLEAN_1__BOOLEAN_1);
    public static final List<com.legend.model.FunctionId> AT_BOOLEAN_IS = com.legend.model.FunctionId.ofAll(IS__ANY_1__ANY_1);
    public static final List<com.legend.model.FunctionId> AT_BOOLEAN_IS_TRUE = com.legend.model.FunctionId.ofAll(IS_TRUE__BOOLEAN_01);
    public static final List<com.legend.model.FunctionId> AT_BOOLEAN_LESS_THAN = com.legend.model.FunctionId.ofAll(LESS_THAN__DATE_0_1__DATE_0_1, LESS_THAN__BOOLEAN_0_1__BOOLEAN_0_1, LESS_THAN__DATE_0_1__DATE_1, LESS_THAN__DATE_1__DATE_0_1, LESS_THAN__DATE_1__DATE_1, LESS_THAN__NUMBER_0_1__NUMBER_0_1, LESS_THAN__NUMBER_0_1__NUMBER_1, LESS_THAN__NUMBER_1__NUMBER_0_1, LESS_THAN__NUMBER_1__NUMBER_1, LESS_THAN__STRING_0_1__STRING_0_1, LESS_THAN__STRING_0_1__STRING_1, LESS_THAN__STRING_1__STRING_0_1, LESS_THAN__STRING_1__STRING_1, LESS_THAN__BOOLEAN_0_1__BOOLEAN_1, LESS_THAN__BOOLEAN_1__BOOLEAN_0_1, LESS_THAN__BOOLEAN_1__BOOLEAN_1);
    public static final List<com.legend.model.FunctionId> AT_BOOLEAN_LESS_THAN_EQUAL = com.legend.model.FunctionId.ofAll(LESS_THAN_EQUAL__DATE_0_1__DATE_0_1, LESS_THAN_EQUAL__DATE_0_1__DATE_1, LESS_THAN_EQUAL__DATE_1__DATE_0_1, LESS_THAN_EQUAL__DATE_1__DATE_1, LESS_THAN_EQUAL__NUMBER_0_1__NUMBER_0_1, LESS_THAN_EQUAL__NUMBER_0_1__NUMBER_1, LESS_THAN_EQUAL__NUMBER_1__NUMBER_0_1, LESS_THAN_EQUAL__NUMBER_1__NUMBER_1, LESS_THAN_EQUAL__STRING_0_1__STRING_0_1, LESS_THAN_EQUAL__STRING_0_1__STRING_1, LESS_THAN_EQUAL__STRING_1__STRING_0_1, LESS_THAN_EQUAL__STRING_1__STRING_1, LESS_THAN_EQUAL__BOOLEAN_0_1__BOOLEAN_0_1, LESS_THAN_EQUAL__BOOLEAN_0_1__BOOLEAN_1, LESS_THAN_EQUAL__BOOLEAN_1__BOOLEAN_0_1, LESS_THAN_EQUAL__BOOLEAN_1__BOOLEAN_1);
    public static final List<com.legend.model.FunctionId> AT_BOOLEAN_NOT = com.legend.model.FunctionId.ofAll(NOT__BOOLEAN_1);
    public static final List<com.legend.model.FunctionId> AT_BOOLEAN_OR = com.legend.model.FunctionId.ofAll(OR__BOOLEAN_1__BOOLEAN_1);
    public static final List<com.legend.model.FunctionId> AT_BOOLEAN_XOR = com.legend.model.FunctionId.ofAll(XOR__BOOLEAN_1__BOOLEAN_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_ADD = com.legend.model.FunctionId.ofAll(ADD__T_MANY__INTEGER_1__T_1, ADD__T_MANY__T_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_AND = com.legend.model.FunctionId.ofAll(AND__BOOLEAN_MANY);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_AT = com.legend.model.FunctionId.ofAll(AT__T_MANY__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_CONCATENATE = com.legend.model.FunctionId.ofAll(CONCATENATE__T_MANY__T_MANY);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_CONTAINS = com.legend.model.FunctionId.ofAll(CONTAINS__ANY_MANY__ANY_1, CONTAINS__Z_MANY__Z_1__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_COUNT = com.legend.model.FunctionId.ofAll(COUNT__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_DEFAULT_IF_EMPTY = com.legend.model.FunctionId.ofAll(DEFAULT_IF_EMPTY__T_MANY__T_ONEMANY);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_DISTINCT = com.legend.model.FunctionId.ofAll(DISTINCT__T_MANY);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_DROP = com.legend.model.FunctionId.ofAll(DROP__T_MANY__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_EXISTS = com.legend.model.FunctionId.ofAll(EXISTS__T_MANY__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_FILTER = com.legend.model.FunctionId.ofAll(FILTER__T_MANY__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_FIND = com.legend.model.FunctionId.ofAll(FIND__T_MANY__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_FIRST = com.legend.model.FunctionId.ofAll(FIRST__T_MANY);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_FOLD = com.legend.model.FunctionId.ofAll(FOLD__T_MANY__FUNCTION_1__V_m);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_FOR_ALL = com.legend.model.FunctionId.ofAll(FOR_ALL__T_MANY__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_GET = com.legend.model.FunctionId.ofAll(MAP_GET__MAP_1__U_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_GET_ALL = com.legend.model.FunctionId.ofAll(GET_ALL__CLASS_1, GET_ALL__CLASS_1__DATE_1, GET_ALL__CLASS_1__DATE_1__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_GET_ALL_FOR_EACH_DATE = com.legend.model.FunctionId.ofAll(GET_ALL_FOR_EACH_DATE__CLASS_1__DATE_MANY);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_GET_ALL_VERSIONS = com.legend.model.FunctionId.ofAll(GET_ALL_VERSIONS__CLASS_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_GET_ALL_VERSIONS_IN_RANGE = com.legend.model.FunctionId.ofAll(GET_ALL_VERSIONS_IN_RANGE__CLASS_1__DATE_1__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_GREATEST = com.legend.model.FunctionId.ofAll(GREATEST__X_MANY, GREATEST__X_1_MANY);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_GROUP_BY = com.legend.model.FunctionId.ofAll(GROUP_BY__X_MANY__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_HEAD = com.legend.model.FunctionId.ofAll(HEAD__T_MANY);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_IN = com.legend.model.FunctionId.ofAll(IN__ANY_1__ANY_MANY, IN__ANY_0_1__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_INDEX_OF = com.legend.model.FunctionId.ofAll(INDEX_OF__T_MANY__T_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_INIT = com.legend.model.FunctionId.ofAll(INIT__T_MANY);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_IS_DISTINCT = com.legend.model.FunctionId.ofAll(IS_DISTINCT__T_MANY, IS_DISTINCT__T_MANY__ROOT_GRAPH_FETCH_TREE_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_IS_EMPTY = com.legend.model.FunctionId.ofAll(IS_EMPTY__T_MANY, IS_EMPTY__ANY_0_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_IS_NOT_EMPTY = com.legend.model.FunctionId.ofAll(IS_NOT_EMPTY__ANY_MANY, IS_NOT_EMPTY__ANY_0_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_KEY_VALUES = com.legend.model.FunctionId.ofAll(KEY_VALUES__MAP_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_KEYS = com.legend.model.FunctionId.ofAll(MAP_KEYS__MAP_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_LAST = com.legend.model.FunctionId.ofAll(LAST__T_MANY);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_LEAST = com.legend.model.FunctionId.ofAll(LEAST__X_MANY, LEAST__X_1_MANY);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_LIMIT = com.legend.model.FunctionId.ofAll(LIMIT__T_MANY__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_LIST = com.legend.model.FunctionId.ofAll(LIST__U_MANY);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_MAP = com.legend.model.FunctionId.ofAll(MAP__T_M__FUNCTION_1, MAP__T_0_1__FUNCTION_1, MAP__T_MANY__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_MAX = com.legend.model.FunctionId.ofAll(MAX_GENERIC__X_MANY, MAX_GENERIC__X_1_MANY, MAX_CMP__T_1_MANY);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_MIN = com.legend.model.FunctionId.ofAll(MIN_GENERIC__X_MANY, MIN_GENERIC__X_1_MANY, MIN_CMP__T_1_MANY);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_NEW_MAP = com.legend.model.FunctionId.ofAll(NEW_MAP__PAIRS);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_OBJECT_REFERENCE_IN = com.legend.model.FunctionId.ofAll(OBJECT_REFERENCE_IN__ANY_1__STRING_MANY);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_OR = com.legend.model.FunctionId.ofAll(OR__BOOLEAN_MANY, OR__BOOLEAN_1_MANY);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_PAGINATED = com.legend.model.FunctionId.ofAll(PAGINATED__T_MANY__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_PAIR = com.legend.model.FunctionId.ofAll(PAIR__U_1__V_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_PUT = com.legend.model.FunctionId.ofAll(MAP_PUT__MAP_1__U_1__V_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_PUT_ALL = com.legend.model.FunctionId.ofAll(MAP_PUT_ALL__MAP_1__PAIRS, MAP_PUT_ALL__MAP_1__MAP_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_RANGE = com.legend.model.FunctionId.ofAll(RANGE__INTEGER_1, RANGE__INTEGER_1__INTEGER_1, RANGE__INTEGER_1__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_REMOVE_DUPLICATES = com.legend.model.FunctionId.ofAll(REMOVE_DUPLICATES__T_MANY, REMOVE_DUPLICATES__T_MANY__FUNCTION_0_1__FUNCTION_0_1, REMOVE_DUPLICATES__T_MANY__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_REMOVE_DUPLICATES_BY = com.legend.model.FunctionId.ofAll(REMOVE_DUPLICATES_BY__T_MANY__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_REPEAT = com.legend.model.FunctionId.ofAll(REPEAT__T_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_REPLACE_TREE_NODE = com.legend.model.FunctionId.ofAll(REPLACE_TREE_NODE__TREENODE_1__TREENODE_1__TREENODE_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_REVERSE = com.legend.model.FunctionId.ofAll(REVERSE__T_m);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_SIZE = com.legend.model.FunctionId.ofAll(SIZE__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_SLICE = com.legend.model.FunctionId.ofAll(SLICE__T_MANY__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_SORT = com.legend.model.FunctionId.ofAll(SORT__T_m, SORT__T_m__FUNCTION_0_1, SORT__T_m__FUNCTION_0_1__FUNCTION_0_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_SORT_BY = com.legend.model.FunctionId.ofAll(SORT_BY__T_m__FUNCTION_0_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_SORT_BY_REVERSED = com.legend.model.FunctionId.ofAll(SORT_BY_REVERSED__T_m__FUNCTION_0_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_TAIL = com.legend.model.FunctionId.ofAll(TAIL__T_MANY);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_TAKE = com.legend.model.FunctionId.ofAll(TAKE__T_MANY__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_UNION = com.legend.model.FunctionId.ofAll(UNION__T_MANY__T_MANY);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_UNIQUE_VALUE_ONLY = com.legend.model.FunctionId.ofAll(UNIQUE_VALUE_ONLY__T_MANY, UNIQUE_VALUE_ONLY__T_MANY__T_01);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_VALUES = com.legend.model.FunctionId.ofAll(MAP_VALUES__MAP_1);
    public static final List<com.legend.model.FunctionId> AT_COLLECTION_ZIP = com.legend.model.FunctionId.ofAll(ZIP__T_MANY__U_MANY);
    public static final List<com.legend.model.FunctionId> AT_DATE_ADD = com.legend.model.FunctionId.ofAll(ADD__DATE_1__DURATION_1, ADD__STRICTDATE_1__DURATION_1, ADD__DATETIME_1__DURATION_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_ADJUST = com.legend.model.FunctionId.ofAll(ADJUST__DATE_1__INTEGER_1__DURATION_UNIT_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_CYMINUS2 = com.legend.model.FunctionId.ofAll(CAL_C_Y_MINUS2);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_CYMINUS3 = com.legend.model.FunctionId.ofAll(CAL_C_Y_MINUS3);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_ANNUALIZED = com.legend.model.FunctionId.ofAll(CAL_ANNUALIZED);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_CME = com.legend.model.FunctionId.ofAll(CAL_CME);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_CW = com.legend.model.FunctionId.ofAll(CAL_CW);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_CW_FM = com.legend.model.FunctionId.ofAll(CAL_CW_FM);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_MTD = com.legend.model.FunctionId.ofAll(CAL_MTD);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_P12MTD = com.legend.model.FunctionId.ofAll(CAL_P12MTD);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_P12WA = com.legend.model.FunctionId.ofAll(CAL_P12WA);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_P12WTD = com.legend.model.FunctionId.ofAll(CAL_P12WTD);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_P4WA = com.legend.model.FunctionId.ofAll(CAL_P4WA);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_P4WTD = com.legend.model.FunctionId.ofAll(CAL_P4WTD);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_P52WA = com.legend.model.FunctionId.ofAll(CAL_P52WA);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_P52WTD = com.legend.model.FunctionId.ofAll(CAL_P52WTD);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_PMA = com.legend.model.FunctionId.ofAll(CAL_PMA);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_PMTD = com.legend.model.FunctionId.ofAll(CAL_PMTD);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_PQTD = com.legend.model.FunctionId.ofAll(CAL_PQTD);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_PRIOR_DAY = com.legend.model.FunctionId.ofAll(CAL_PRIOR_DAY);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_PRIOR_YEAR = com.legend.model.FunctionId.ofAll(CAL_PRIOR_YEAR);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_PW = com.legend.model.FunctionId.ofAll(CAL_PW);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_PW_FM = com.legend.model.FunctionId.ofAll(CAL_PW_FM);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_PWA = com.legend.model.FunctionId.ofAll(CAL_PWA);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_PWTD = com.legend.model.FunctionId.ofAll(CAL_PWTD);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_PYMTD = com.legend.model.FunctionId.ofAll(CAL_PYMTD);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_PYQTD = com.legend.model.FunctionId.ofAll(CAL_PYQTD);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_PYTD = com.legend.model.FunctionId.ofAll(CAL_PYTD);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_PYWA = com.legend.model.FunctionId.ofAll(CAL_PYWA);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_PYWTD = com.legend.model.FunctionId.ofAll(CAL_PYWTD);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_QTD = com.legend.model.FunctionId.ofAll(CAL_QTD);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_REPORT_END_DAY = com.legend.model.FunctionId.ofAll(CAL_REPORT_END_DAY);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_WTD = com.legend.model.FunctionId.ofAll(CAL_WTD);
    public static final List<com.legend.model.FunctionId> AT_DATE_CALENDAR_YTD = com.legend.model.FunctionId.ofAll(CAL_YTD);
    public static final List<com.legend.model.FunctionId> AT_DATE_DATE = com.legend.model.FunctionId.ofAll(DATE__INTEGER_1, DATE__INTEGER_1__INTEGER_1, DATE__INTEGER_1__INTEGER_1__INTEGER_1, DATE__INTEGER_1__INTEGER_1__INTEGER_1__INTEGER_1, DATE__INTEGER_1__INTEGER_1__INTEGER_1__INTEGER_1__INTEGER_1, DATE__INTEGER_1__INTEGER_1__INTEGER_1__INTEGER_1__INTEGER_1__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_DATE_DIFF = com.legend.model.FunctionId.ofAll(DATE_DIFF__DATE_1__DATE_1__DURATION_UNIT_1, DATE_DIFF__DATE_0_1__DATE_0_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_DATE_PART = com.legend.model.FunctionId.ofAll(DATE_PART__DATE_0_1, DATE_PART__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_DAY_OF_MONTH = com.legend.model.FunctionId.ofAll(DAY_OF_MONTH__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_DAY_OF_WEEK = com.legend.model.FunctionId.ofAll(DAY_OF_WEEK__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_DAY_OF_WEEK_NUMBER = com.legend.model.FunctionId.ofAll(DAY_OF_WEEK_NUMBER__DATE_1, DAY_OF_WEEK_NUMBER__DATE_1__DAY_OF_WEEK_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_DAY_OF_YEAR = com.legend.model.FunctionId.ofAll(DAY_OF_YEAR__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_FIRST_DAY_OF_MONTH = com.legend.model.FunctionId.ofAll(FIRST_DAY_OF_MONTH__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_FIRST_DAY_OF_QUARTER = com.legend.model.FunctionId.ofAll(FIRST_DAY_OF_QUARTER__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_FIRST_DAY_OF_THIS_MONTH = com.legend.model.FunctionId.ofAll(FIRST_DAY_OF_THIS_MONTH);
    public static final List<com.legend.model.FunctionId> AT_DATE_FIRST_DAY_OF_THIS_QUARTER = com.legend.model.FunctionId.ofAll(FIRST_DAY_OF_THIS_QUARTER);
    public static final List<com.legend.model.FunctionId> AT_DATE_FIRST_DAY_OF_THIS_YEAR = com.legend.model.FunctionId.ofAll(FIRST_DAY_OF_THIS_YEAR);
    public static final List<com.legend.model.FunctionId> AT_DATE_FIRST_DAY_OF_WEEK = com.legend.model.FunctionId.ofAll(FIRST_DAY_OF_WEEK__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_FIRST_DAY_OF_YEAR = com.legend.model.FunctionId.ofAll(FIRST_DAY_OF_YEAR__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_FIRST_HOUR_OF_DAY = com.legend.model.FunctionId.ofAll(FIRST_HOUR_OF_DAY__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_FIRST_MILLISECOND_OF_SECOND = com.legend.model.FunctionId.ofAll(FIRST_MILLISECOND_OF_SECOND__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_FIRST_MINUTE_OF_HOUR = com.legend.model.FunctionId.ofAll(FIRST_MINUTE_OF_HOUR__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_FIRST_SECOND_OF_MINUTE = com.legend.model.FunctionId.ofAll(FIRST_SECOND_OF_MINUTE__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_FORMAT_DATE = com.legend.model.FunctionId.ofAll(FORMAT_DATE__STRICT_DATE, FORMAT_DATE__DATE_TIME);
    public static final List<com.legend.model.FunctionId> AT_DATE_FROM_EPOCH_VALUE = com.legend.model.FunctionId.ofAll(FROM_EPOCH_VALUE__INTEGER_1, FROM_EPOCH_VALUE__INTEGER_1__DURATION_UNIT_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_HAS_DAY = com.legend.model.FunctionId.ofAll(HAS_DAY__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_HAS_HOUR = com.legend.model.FunctionId.ofAll(HAS_HOUR__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_HAS_MINUTE = com.legend.model.FunctionId.ofAll(HAS_MINUTE__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_HAS_MONTH = com.legend.model.FunctionId.ofAll(HAS_MONTH__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_HAS_SECOND = com.legend.model.FunctionId.ofAll(HAS_SECOND__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_HAS_SUBSECOND = com.legend.model.FunctionId.ofAll(HAS_SUBSECOND__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_HAS_SUBSECOND_WITH_AT_LEAST_PRECISION = com.legend.model.FunctionId.ofAll(HAS_SUBSECOND_WITH_AT_LEAST_PRECISION__DATE_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_HOUR = com.legend.model.FunctionId.ofAll(HOUR__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_IS_AFTER_DAY = com.legend.model.FunctionId.ofAll(IS_AFTER_DAY__DATE_1__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_IS_BEFORE_DAY = com.legend.model.FunctionId.ofAll(IS_BEFORE_DAY__DATE_1__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_IS_ON_DAY = com.legend.model.FunctionId.ofAll(IS_ON_DAY__DATE_1__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_IS_ON_OR_AFTER_DAY = com.legend.model.FunctionId.ofAll(IS_ON_OR_AFTER_DAY__DATE_1__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_IS_ON_OR_BEFORE_DAY = com.legend.model.FunctionId.ofAll(IS_ON_OR_BEFORE_DAY__DATE_1__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_MAX = com.legend.model.FunctionId.ofAll(MAX__DATE_1__DATE_1, MAX__DATE_MANY, MAX__DATE_TIME_1__DATE_TIME_1, MAX__DATE_TIME_MANY, MAX__STRICT_DATE_1__STRICT_DATE_1, MAX__STRICT_DATE_MANY, MAX__DATE_TIME_1_MANY, MAX__DATE_1_MANY, MAX__STRICT_DATE_1_MANY);
    public static final List<com.legend.model.FunctionId> AT_DATE_MIN = com.legend.model.FunctionId.ofAll(MIN__DATE_1__DATE_1, MIN__DATE_MANY, MIN__DATE_TIME_1__DATE_TIME_1, MIN__DATE_TIME_MANY, MIN__STRICT_DATE_1__STRICT_DATE_1, MIN__STRICT_DATE_MANY, MIN__DATE_TIME_1_MANY, MIN__DATE_1_MANY, MIN__STRICT_DATE_1_MANY);
    public static final List<com.legend.model.FunctionId> AT_DATE_MINUTE = com.legend.model.FunctionId.ofAll(MINUTE__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_MONTH = com.legend.model.FunctionId.ofAll(MONTH__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_MONTH_NUMBER = com.legend.model.FunctionId.ofAll(MONTH_NUMBER__DATE_0_1, MONTH_NUMBER__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_MOST_RECENT_DAY_OF_WEEK = com.legend.model.FunctionId.ofAll(MOST_RECENT_DAY_OF_WEEK__DAY_1, MOST_RECENT_DAY_OF_WEEK__DATE_1__DAY_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_NOW = com.legend.model.FunctionId.ofAll(NOW);
    public static final List<com.legend.model.FunctionId> AT_DATE_PREVIOUS_DAY_OF_WEEK = com.legend.model.FunctionId.ofAll(PREVIOUS_DAY_OF_WEEK__DAY_1, PREVIOUS_DAY_OF_WEEK__DATE_1__DAY_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_QUARTER = com.legend.model.FunctionId.ofAll(QUARTER__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_QUARTER_NUMBER = com.legend.model.FunctionId.ofAll(QUARTER_NUMBER__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_SECOND = com.legend.model.FunctionId.ofAll(SECOND__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_TIME_BUCKET = com.legend.model.FunctionId.ofAll(TIME_BUCKET__DATETIME_1__INTEGER_1__DURATION_UNIT_1, TIME_BUCKET__STRICTDATE_1__INTEGER_1__DURATION_UNIT_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_TO_EPOCH_VALUE = com.legend.model.FunctionId.ofAll(TO_EPOCH_VALUE__DATE_1, TO_EPOCH_VALUE__DATE_1__DURATION_UNIT_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_TODAY = com.legend.model.FunctionId.ofAll(TODAY);
    public static final List<com.legend.model.FunctionId> AT_DATE_WEEK_OF_YEAR = com.legend.model.FunctionId.ofAll(WEEK_OF_YEAR__DATE_0_1, WEEK_OF_YEAR__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_DATE_YEAR = com.legend.model.FunctionId.ofAll(YEAR__DATE_0_1, YEAR__DATE_1);
    public static final List<com.legend.model.FunctionId> AT_FLOW_COALESCE = com.legend.model.FunctionId.ofAll(COALESCE__T_0_1__T_1, COALESCE__T_0_1__T_0_1__T_1, COALESCE__T_0_1__T_0_1__T_0_1__T_1, COALESCE__T_0_1__T_0_1, COALESCE__T_0_1__T_0_1__T_0_1, COALESCE__T_0_1__T_0_1__T_0_1__T_0_1);
    public static final List<com.legend.model.FunctionId> AT_HASH_HASH = com.legend.model.FunctionId.ofAll(HASH__STRING_1__HASH_TYPE_1);
    public static final List<com.legend.model.FunctionId> AT_HASH_HASH_CODE = com.legend.model.FunctionId.ofAll(HASH_CODE__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_IO_HTTP_EXECUTE_HTTPRAW = com.legend.model.FunctionId.ofAll(EXECUTE_HTTP_RAW__URL_1__METHOD_1__STRING_01__STRING_01);
    public static final List<com.legend.model.FunctionId> AT_IO_PRINT = com.legend.model.FunctionId.ofAll(PRINT__ANY_M__INTEGER_1, PRINT__ANY_M);
    public static final List<com.legend.model.FunctionId> AT_IO_PRINTLN = com.legend.model.FunctionId.ofAll(PRINTLN__ANY_M__INTEGER_1, PRINTLN__ANY_M);
    public static final List<com.legend.model.FunctionId> AT_LANG_CAST = com.legend.model.FunctionId.ofAll(CAST__ANY_m__T_1);
    public static final List<com.legend.model.FunctionId> AT_LANG_COMPARE = com.legend.model.FunctionId.ofAll(COMPARE__T_1__T_1);
    public static final List<com.legend.model.FunctionId> AT_LANG_DYNAMIC_NEW = com.legend.model.FunctionId.ofAll(DYNAMIC_NEW__CLASS_5, DYNAMIC_NEW__CLASS_6, DYNAMIC_NEW__GENERIC_5, DYNAMIC_NEW__GENERIC_6, DYNAMIC_NEW__CLASS_1__KEYVALUE_MANY, DYNAMIC_NEW__GENERICTYPE_1__KEYVALUE_MANY);
    public static final List<com.legend.model.FunctionId> AT_LANG_EVAL = com.legend.model.FunctionId.ofAll(EVAL__FUNCTION_1, EVAL__FUNCTION_1__T_n, EVAL__FUNCTION_1__T_n__U_p, EVAL__FUNCTION_1__T_n__U_p__W_q, EVAL__FUNCTION_1__4, EVAL__FUNCTION_1__5, EVAL__FUNCTION_1__6);
    public static final List<com.legend.model.FunctionId> AT_LANG_EXTRACT_ENUM_VALUE = com.legend.model.FunctionId.ofAll(EXTRACT_ENUM_VALUE, EXTRACT_ENUM_VALUE__OPTIONAL);
    public static final List<com.legend.model.FunctionId> AT_LANG_IF = com.legend.model.FunctionId.ofAll(IF__BOOLEAN_1__FUNCTION_1__FUNCTION_1, IF__PAIR_MANY__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_LANG_LET_FUNCTION = com.legend.model.FunctionId.ofAll(LET_FUNCTION__STRING_1__T_m);
    public static final List<com.legend.model.FunctionId> AT_LANG_MATCH = com.legend.model.FunctionId.ofAll(MATCH__ANY_MANY__FUNCTION_1_MANY, MATCH__ANY_MANY__FUNCTION_1_MANY__P_o);
    public static final List<com.legend.model.FunctionId> AT_LANG_MUTATE_ADD = com.legend.model.FunctionId.ofAll(MUTATE_ADD__T_1__STRING_1__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_LANG_SUB_TYPE = com.legend.model.FunctionId.ofAll(SUB_TYPE__ANY_m__T_1);
    public static final List<com.legend.model.FunctionId> AT_LANG_TO_MULTIPLICITY = com.legend.model.FunctionId.ofAll(TO_MULTIPLICITY__T_MANY__ANY_Z);
    public static final List<com.legend.model.FunctionId> AT_LANG_WHEN_SUB_TYPE = com.legend.model.FunctionId.ofAll(WHEN_SUB_TYPE__ANY_1__T_1, WHEN_SUB_TYPE__ANY_01__T_1, WHEN_SUB_TYPE__ANY_MANY__T_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_ABS = com.legend.model.FunctionId.ofAll(ABS__NUMBER_1, ABS__INTEGER_1, ABS__FLOAT_1, ABS__DECIMAL_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_ACOS = com.legend.model.FunctionId.ofAll(ACOS__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_ASIN = com.legend.model.FunctionId.ofAll(ASIN__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_ATAN = com.legend.model.FunctionId.ofAll(ATAN__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_ATAN2 = com.legend.model.FunctionId.ofAll(ATAN2__NUMBER_1__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_AVERAGE = com.legend.model.FunctionId.ofAll(AVERAGE__NUMBER_MANY, AVERAGE__RELATION_1__WINDOW_1__T_1__COL_SPEC_1, AVERAGE__FLOAT_MANY, AVERAGE__INTEGER_MANY);
    public static final List<com.legend.model.FunctionId> AT_MATH_BIT_AND = com.legend.model.FunctionId.ofAll(BIT_AND__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_BIT_NOT = com.legend.model.FunctionId.ofAll(BIT_NOT__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_BIT_OR = com.legend.model.FunctionId.ofAll(BIT_OR__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_BIT_SHIFT_LEFT = com.legend.model.FunctionId.ofAll(BIT_SHIFT_LEFT__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_BIT_SHIFT_RIGHT = com.legend.model.FunctionId.ofAll(BIT_SHIFT_RIGHT__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_BIT_XOR = com.legend.model.FunctionId.ofAll(BIT_XOR__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_CBRT = com.legend.model.FunctionId.ofAll(CBRT__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_CEILING = com.legend.model.FunctionId.ofAll(CEILING__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_CORR = com.legend.model.FunctionId.ofAll(CORR__NUMBER_MANY__NUMBER_MANY, CORR__ROW_MAPPER_MANY);
    public static final List<com.legend.model.FunctionId> AT_MATH_COS = com.legend.model.FunctionId.ofAll(COS__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_COSH = com.legend.model.FunctionId.ofAll(COSH__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_COT = com.legend.model.FunctionId.ofAll(COT__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_COVAR_POPULATION = com.legend.model.FunctionId.ofAll(COVAR_POPULATION__NUMBER_MANY__NUMBER_MANY, COVAR_POPULATION__ROW_MAPPER_MANY);
    public static final List<com.legend.model.FunctionId> AT_MATH_COVAR_SAMPLE = com.legend.model.FunctionId.ofAll(COVAR_SAMPLE__NUMBER_MANY__NUMBER_MANY, COVAR_SAMPLE__ROW_MAPPER_MANY);
    public static final List<com.legend.model.FunctionId> AT_MATH_DIVIDE = com.legend.model.FunctionId.ofAll(DIVIDE__NUMBER_1__NUMBER_1, DIVIDE__DECIMAL_1__DECIMAL_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_EXP = com.legend.model.FunctionId.ofAll(EXP__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_FLOOR = com.legend.model.FunctionId.ofAll(FLOOR__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_LOG = com.legend.model.FunctionId.ofAll(LOG__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_LOG10 = com.legend.model.FunctionId.ofAll(LOG10__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_MATH_UTILITY_ROW_MAPPER = com.legend.model.FunctionId.ofAll(ROW_MAPPER__T_0_1__U_0_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_MAX = com.legend.model.FunctionId.ofAll(MAX__FLOAT_1__FLOAT_1, MAX__FLOAT_MANY, MAX__FLOAT_1_MANY, MAX__INTEGER_1__INTEGER_1, MAX__INTEGER_MANY, MAX__INTEGER_1_MANY, MAX__NUMBER_1__NUMBER_1, MAX__NUMBER_MANY, MAX__NUMBER_1_MANY);
    public static final List<com.legend.model.FunctionId> AT_MATH_MAX_BY = com.legend.model.FunctionId.ofAll(MAX_BY__ROW_MAPPER_MANY, MAX_BY__T_MANY__NUMBER_MANY, MAX_BY__T_MANY__NUMBER_MANY__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_MEAN = com.legend.model.FunctionId.ofAll(MEAN__NUMBER_MANY);
    public static final List<com.legend.model.FunctionId> AT_MATH_MEDIAN = com.legend.model.FunctionId.ofAll(MEDIAN__NUMBER_MANY, MEDIAN__FLOAT_MANY, MEDIAN__INTEGER_MANY);
    public static final List<com.legend.model.FunctionId> AT_MATH_MIN = com.legend.model.FunctionId.ofAll(MIN__FLOAT_1__FLOAT_1, MIN__FLOAT_MANY, MIN__FLOAT_1_MANY, MIN__INTEGER_1__INTEGER_1, MIN__INTEGER_MANY, MIN__INTEGER_1_MANY, MIN__NUMBER_1__NUMBER_1, MIN__NUMBER_MANY, MIN__NUMBER_1_MANY);
    public static final List<com.legend.model.FunctionId> AT_MATH_MIN_BY = com.legend.model.FunctionId.ofAll(MIN_BY__ROW_MAPPER_MANY, MIN_BY__T_MANY__NUMBER_MANY, MIN_BY__T_MANY__NUMBER_MANY__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_MINUS = com.legend.model.FunctionId.ofAll(MINUS__INTEGER_MANY, MINUS__DECIMAL_MANY, MINUS__FLOAT_MANY, MINUS__NUMBER_MANY);
    public static final List<com.legend.model.FunctionId> AT_MATH_MOD = com.legend.model.FunctionId.ofAll(MOD__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_MODE = com.legend.model.FunctionId.ofAll(MODE__INTEGER_MANY, MODE__FLOAT_MANY, MODE__NUMBER_MANY);
    public static final List<com.legend.model.FunctionId> AT_MATH_PERCENTILE = com.legend.model.FunctionId.ofAll(PERCENTILE__NUMBER_MANY__FLOAT_1, PERCENTILE__NUMBER_MANY__FLOAT_1__BOOLEAN_1__BOOLEAN_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_PI = com.legend.model.FunctionId.ofAll(PI);
    public static final List<com.legend.model.FunctionId> AT_MATH_PLUS = com.legend.model.FunctionId.ofAll(PLUS__DECIMAL_MANY, PLUS__FLOAT_MANY, PLUS__NUMBER_MANY, PLUS__INTEGER_MANY);
    public static final List<com.legend.model.FunctionId> AT_MATH_POW = com.legend.model.FunctionId.ofAll(POW__NUMBER_1__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_RANDOM = com.legend.model.FunctionId.ofAll(RANDOM);
    public static final List<com.legend.model.FunctionId> AT_MATH_REM = com.legend.model.FunctionId.ofAll(REM__NUMBER_1__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_ROUND = com.legend.model.FunctionId.ofAll(ROUND__DECIMAL_1__INTEGER_1, ROUND__FLOAT_1__INTEGER_1, ROUND__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_SIGN = com.legend.model.FunctionId.ofAll(SIGN__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_SIN = com.legend.model.FunctionId.ofAll(SIN__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_SINH = com.legend.model.FunctionId.ofAll(SINH__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_SQRT = com.legend.model.FunctionId.ofAll(SQRT__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_STD_DEV = com.legend.model.FunctionId.ofAll(STD_DEV__NUMBER_1_MANY__BOOLEAN_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_STD_DEV_POPULATION = com.legend.model.FunctionId.ofAll(STD_DEV_POPULATION__NUMBER_MANY, STD_DEV_POPULATION__RELATION_1__WINDOW_1__T_1__COL_SPEC_1, STD_DEV_POPULATION__NUMBER_1_MANY);
    public static final List<com.legend.model.FunctionId> AT_MATH_STD_DEV_SAMPLE = com.legend.model.FunctionId.ofAll(STD_DEV_SAMPLE__NUMBER_MANY, STD_DEV_SAMPLE__NUMBER_1_MANY);
    public static final List<com.legend.model.FunctionId> AT_MATH_SUM = com.legend.model.FunctionId.ofAll(SUM__FLOAT_MANY, SUM__INTEGER_MANY, SUM__NUMBER_MANY);
    public static final List<com.legend.model.FunctionId> AT_MATH_TAN = com.legend.model.FunctionId.ofAll(TAN__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_TANH = com.legend.model.FunctionId.ofAll(TANH__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_TIMES = com.legend.model.FunctionId.ofAll(TIMES__INTEGER_MANY, TIMES__DECIMAL_MANY, TIMES__FLOAT_MANY, TIMES__NUMBER_MANY);
    public static final List<com.legend.model.FunctionId> AT_MATH_TO_DECIMAL = com.legend.model.FunctionId.ofAll(TO_DECIMAL__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_TO_DEGREES = com.legend.model.FunctionId.ofAll(TO_DEGREES__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_TO_FLOAT = com.legend.model.FunctionId.ofAll(TO_FLOAT__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_TO_RADIANS = com.legend.model.FunctionId.ofAll(TO_RADIANS__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_VARIANCE = com.legend.model.FunctionId.ofAll(VARIANCE__NUMBER_MANY__BOOLEAN_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_VARIANCE_POPULATION = com.legend.model.FunctionId.ofAll(VARIANCE_POPULATION__NUMBER_MANY);
    public static final List<com.legend.model.FunctionId> AT_MATH_VARIANCE_SAMPLE = com.legend.model.FunctionId.ofAll(VARIANCE_SAMPLE__NUMBER_MANY);
    public static final List<com.legend.model.FunctionId> AT_MATH_WAVG = com.legend.model.FunctionId.ofAll(WAVG__ROW_MAPPER_MANY);
    public static final List<com.legend.model.FunctionId> AT_MATH_WAVG_UTILITY_WAVG_ROW_MAPPER = com.legend.model.FunctionId.ofAll(WAVG_ROW_MAPPER__NUMBER_0_1__NUMBER_0_1);
    public static final List<com.legend.model.FunctionId> AT_MATH_Z_SCORE = com.legend.model.FunctionId.ofAll(Z_SCORE__WINDOW);
    public static final List<com.legend.model.FunctionId> AT_META_ADD_COLUMNS = com.legend.model.FunctionId.ofAll(ADD_COLUMNS__RELATIONTYPE_1__COLSPECARRAY_1);
    public static final List<com.legend.model.FunctionId> AT_META_DEACTIVATE = com.legend.model.FunctionId.ofAll(DEACTIVATE__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_META_ELEMENT_TO_PATH = com.legend.model.FunctionId.ofAll(ELEMENT_TO_PATH__FUNCTION_1, ELEMENT_TO_PATH__3, ELEMENT_TO_PATH__PACKAGEABLEELEMENT_1, ELEMENT_TO_PATH__PACKAGEABLEELEMENT_1__BOOLEAN_1, ELEMENT_TO_PATH__PACKAGEABLEELEMENT_1__STRING_1, ELEMENT_TO_PATH__TYPE_1__STRING_1, ELEMENT_TO_PATH__TYPE_1);
    public static final List<com.legend.model.FunctionId> AT_META_ENUM_VALUES = com.legend.model.FunctionId.ofAll(ENUM_VALUES);
    public static final List<com.legend.model.FunctionId> AT_META_EVALUATE_AND_DEACTIVATE = com.legend.model.FunctionId.ofAll(EVALUATE_AND_DEACTIVATE__T_M);
    public static final List<com.legend.model.FunctionId> AT_META_GENERIC_TYPE = com.legend.model.FunctionId.ofAll(GENERIC_TYPE__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_META_ID = com.legend.model.FunctionId.ofAll(ID__ANY_1);
    public static final List<com.legend.model.FunctionId> AT_META_INSTANCE_OF = com.legend.model.FunctionId.ofAll(INSTANCE_OF__ANY_1__TYPE_1);
    public static final List<com.legend.model.FunctionId> AT_META_STEREOTYPE = com.legend.model.FunctionId.ofAll(STEREOTYPE__PROFILE_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_META_TYPE = com.legend.model.FunctionId.ofAll(TYPE__ANY_1);
    public static final List<com.legend.model.FunctionId> AT_MULTIPLICITY_TO_ONE = com.legend.model.FunctionId.ofAll(TO_ONE__T_MANY, TO_ONE__T_MANY__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_MULTIPLICITY_TO_ONE_MANY = com.legend.model.FunctionId.ofAll(TO_ONE_MANY__T_MANY, TO_ONE_MANY__T_MANY__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION__RANGE = com.legend.model.FunctionId.ofAll(_RANGE__NUMBER_1__NUMBER_1, _RANGE__UNBOUNDED_1__NUMBER_1, _RANGE__NUMBER_1__UNBOUNDED_1, _RANGE__INT_1__DU_1__INT_1__DU_1, _RANGE__UNBOUNDED_1__INT_1__DU_1, _RANGE__INT_1__DU_1__UNBOUNDED_1, _RANGE__UNBOUNDED_1__UNBOUNDED_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_AGGREGATE = com.legend.model.FunctionId.ofAll(AGGREGATE__RELATION_1__AGG_COL_SPEC_1, AGGREGATE__RELATION_1__AGG_COL_SPEC_ARRAY_1, AGGREGATE__RELATION_1__FUNC_COL_SPEC_1, AGGREGATE__RELATION_1__FUNC_COL_SPEC_ARRAY_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_AS_OF_JOIN = com.legend.model.FunctionId.ofAll(AS_OF_JOIN__RELATION_1__RELATION_1__FUNCTION_1, AS_OF_JOIN__RELATION_1__RELATION_1__FUNCTION_1__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_ASCENDING = com.legend.model.FunctionId.ofAll(ASCENDING__COL_SPEC_1, ASCENDING__COL_SPEC_1__NULL_ORDER_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_ASSERT_TDS_EQUIVALENT = com.legend.model.FunctionId.ofAll(ASSERT_TDS_EQUIVALENT__REL_1__REL_1__NUMBER_1, ASSERT_TDS_EQUIVALENT__REL_1__REL_1__NUMBER_1__NUMBER_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_COLUMNS = com.legend.model.FunctionId.ofAll(COLUMNS__REL_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_CONCATENATE = com.legend.model.FunctionId.ofAll(CONCATENATE__RELATION_1__RELATION_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_CUMULATIVE_DISTRIBUTION = com.legend.model.FunctionId.ofAll(CUMULATIVE_DISTRIBUTION__RELATION_1__WINDOW_1__T_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_DENSE_RANK = com.legend.model.FunctionId.ofAll(DENSE_RANK__RELATION_1__WINDOW_1__T_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_DESCENDING = com.legend.model.FunctionId.ofAll(DESCENDING__COL_SPEC_1, DESCENDING__COL_SPEC_1__NULL_ORDER_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_DISTINCT = com.legend.model.FunctionId.ofAll(DISTINCT__RELATION_1, DISTINCT__RELATION_1__COL_SPEC_ARRAY_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_DROP = com.legend.model.FunctionId.ofAll(DROP__RELATION_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_EMPTY_FIRST = com.legend.model.FunctionId.ofAll(EMPTY_FIRST__SORT_INFO_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_EMPTY_LAST = com.legend.model.FunctionId.ofAll(EMPTY_LAST__SORT_INFO_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_EQUAL_ALL = com.legend.model.FunctionId.ofAll(EQUAL_ALL__U_0_1__RELATION_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_EQUAL_ANY = com.legend.model.FunctionId.ofAll(EQUAL_ANY__U_0_1__RELATION_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_EXISTS = com.legend.model.FunctionId.ofAll(EXISTS__RELATION_1__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_EXTEND = com.legend.model.FunctionId.ofAll(EXTEND__RELATION_1__AGG_COL_SPEC_1, EXTEND__RELATION_1__AGG_COL_SPEC_ARRAY_1, EXTEND__RELATION_1__FUNC_COL_SPEC_1, EXTEND__RELATION_1__FUNC_COL_SPEC_ARRAY_1, EXTEND__RELATION_1__WINDOW_1__AGG_COL_SPEC_1, EXTEND__RELATION_1__WINDOW_1__AGG_COL_SPEC_ARRAY_1, EXTEND__RELATION_1__WINDOW_1__FUNC_COL_SPEC_1, EXTEND__RELATION_1__WINDOW_1__FUNC_COL_SPEC_ARRAY_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_FILTER = com.legend.model.FunctionId.ofAll(FILTER__RELATION_1__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_FIRST = com.legend.model.FunctionId.ofAll(FIRST__RELATION_1__WINDOW_1__T_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_GREATER_THAN_ALL = com.legend.model.FunctionId.ofAll(GREATER_THAN_ALL__U_0_1__RELATION_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_GREATER_THAN_ANY = com.legend.model.FunctionId.ofAll(GREATER_THAN_ANY__U_0_1__RELATION_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_GREATER_THAN_EQUAL_ALL = com.legend.model.FunctionId.ofAll(GREATER_THAN_EQUAL_ALL__U_0_1__RELATION_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_GREATER_THAN_EQUAL_ANY = com.legend.model.FunctionId.ofAll(GREATER_THAN_EQUAL_ANY__U_0_1__RELATION_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_GROUP_BY = com.legend.model.FunctionId.ofAll(GROUP_BY__RELATION_1__COL_SPEC_1__AGG_COL_SPEC_1, GROUP_BY__RELATION_1__COL_SPEC_1__AGG_COL_SPEC_ARRAY_1, GROUP_BY__RELATION_1__COL_SPEC_ARRAY_1__AGG_COL_SPEC_1, GROUP_BY__RELATION_1__COL_SPEC_ARRAY_1__AGG_COL_SPEC_ARRAY_1, GROUP_BY__RELATION_1__COL_SPEC_1__FUNC_COL_SPEC_1, GROUP_BY__RELATION_1__COL_SPEC_1__FUNC_COL_SPEC_ARRAY_1, GROUP_BY__RELATION_1__COL_SPEC_ARRAY_1__FUNC_COL_SPEC_1, GROUP_BY__RELATION_1__COL_SPEC_ARRAY_1__FUNC_COL_SPEC_ARRAY_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_IN = com.legend.model.FunctionId.ofAll(IN__U_0_1__RELATION_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_JOIN = com.legend.model.FunctionId.ofAll(JOIN__RELATION_1__RELATION_1__JOIN_KIND_1__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_JOIN_STRINGS = com.legend.model.FunctionId.ofAll(JOIN_STRINGS__RELATION_1__FUNCTION_1__STRING_1, JOIN_STRINGS__RELATION_1__FUNCTION_1__STRING_1__SORT_INFO_MANY, JOIN_STRINGS__RELATION_1__COL_SPEC_1__STRING_1, JOIN_STRINGS__RELATION_1__COL_SPEC_1__STRING_1__SORT_INFO_MANY);
    public static final List<com.legend.model.FunctionId> AT_RELATION_LAG = com.legend.model.FunctionId.ofAll(LAG__RELATION_1__T_1, LAG__RELATION_1__T_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_LAST = com.legend.model.FunctionId.ofAll(LAST__RELATION_1__WINDOW_1__T_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_LATERAL = com.legend.model.FunctionId.ofAll(LATERAL__RELATION_1__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_LEAD = com.legend.model.FunctionId.ofAll(LEAD__RELATION_1__T_1, LEAD__RELATION_1__T_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_LESS_THAN_ALL = com.legend.model.FunctionId.ofAll(LESS_THAN_ALL__U_0_1__RELATION_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_LESS_THAN_ANY = com.legend.model.FunctionId.ofAll(LESS_THAN_ANY__U_0_1__RELATION_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_LESS_THAN_EQUAL_ALL = com.legend.model.FunctionId.ofAll(LESS_THAN_EQUAL_ALL__U_0_1__RELATION_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_LESS_THAN_EQUAL_ANY = com.legend.model.FunctionId.ofAll(LESS_THAN_EQUAL_ANY__U_0_1__RELATION_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_LIMIT = com.legend.model.FunctionId.ofAll(LIMIT__RELATION_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_MAP = com.legend.model.FunctionId.ofAll(MAP__RELATION_1__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_NTH = com.legend.model.FunctionId.ofAll(NTH__RELATION_1__WINDOW_1__T_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_NTILE = com.legend.model.FunctionId.ofAll(NTILE__RELATION_1__T_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_OVER = com.legend.model.FunctionId.ofAll(OVER__COL_SPEC_1, OVER__COL_SPEC_1__SORT_INFO_MANY, OVER__COL_SPEC_1__SORT_INFO_1__RANGE_1, OVER__COL_SPEC_1__SORT_INFO_MANY__ROWS_1, OVER__COL_SPEC_ARRAY_1, OVER__COL_SPEC_ARRAY_1__SORT_INFO_MANY, OVER__SORT_INFO_MANY, OVER__SORT_INFO_1__RANGE_1, OVER__SORT_INFO_1__RANGE_INTERVAL_1, OVER__COL_SPEC_1__SORT_INFO_1__RANGE_INTERVAL_1, OVER__COL_SPEC_1__ROWS_1, OVER__COL_SPEC_ARRAY_1__ROWS_1, OVER__COL_SPEC_ARRAY_1__SORT_INFO_MANY__ROWS_1, OVER__COL_SPEC_ARRAY_1__SORT_INFO_1__RANGE_1, OVER__COL_SPEC_ARRAY_1__SORT_INFO_1__RANGE_INTERVAL_1, OVER__STRING_MANY__SORT_INFO_MANY__FRAME_0_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_PERCENT_RANK = com.legend.model.FunctionId.ofAll(PERCENT_RANK__RELATION_1__WINDOW_1__T_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_PIVOT = com.legend.model.FunctionId.ofAll(PIVOT__RELATION_1__COL_SPEC_1__AGG_COL_SPEC_1, PIVOT__RELATION_1__COL_SPEC_1__AGG_COL_SPEC_ARRAY_1, PIVOT__RELATION_1__COL_SPEC_1__ANY_1_MANY__AGG_COL_SPEC_1, PIVOT__RELATION_1__COL_SPEC_ARRAY_1__AGG_COL_SPEC_1, PIVOT__RELATION_1__COL_SPEC_ARRAY_1__AGG_COL_SPEC_ARRAY_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_PROJECT = com.legend.model.FunctionId.ofAll(PROJECT__C_MANY__FUNC_COL_SPEC_ARRAY_1, PROJECT__RELATION_1__FUNC_COL_SPEC_ARRAY_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_RANK = com.legend.model.FunctionId.ofAll(RANK__RELATION_1__WINDOW_1__T_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_REDUCE = com.legend.model.FunctionId.ofAll(REDUCE__RELATION_1__WINDOW_1__T_1__FUNCTION_1__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_RENAME = com.legend.model.FunctionId.ofAll(RENAME__RELATION_1__COL_SPEC_1__COL_SPEC_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_ROW_NUMBER = com.legend.model.FunctionId.ofAll(ROW_NUMBER__RELATION_1__T_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_ROWS = com.legend.model.FunctionId.ofAll(ROWS__INTEGER_1__INTEGER_1, ROWS__UNBOUNDED_1__UNBOUNDED_1, ROWS__UNBOUNDED_1__INTEGER_1, ROWS__INTEGER_1__UNBOUNDED_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_SELECT = com.legend.model.FunctionId.ofAll(SELECT__RELATION_1, SELECT__RELATION_1__COL_SPEC_1, SELECT__RELATION_1__COL_SPEC_ARRAY_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_SIZE = com.legend.model.FunctionId.ofAll(SIZE__RELATION_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_SLICE = com.legend.model.FunctionId.ofAll(SLICE__RELATION_1__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_SORT = com.legend.model.FunctionId.ofAll(SORT__RELATION_1__SORT_INFO_MANY);
    public static final List<com.legend.model.FunctionId> AT_RELATION_TO_STRING = com.legend.model.FunctionId.ofAll(TO_STRING__RELATION, TO_STRING__RELATION_BOOL);
    public static final List<com.legend.model.FunctionId> AT_RELATION_UNBOUNDED = com.legend.model.FunctionId.ofAll(UNBOUNDED);
    public static final List<com.legend.model.FunctionId> AT_RELATION_VARIANT_FLATTEN = com.legend.model.FunctionId.ofAll(FLATTEN__T_MANY__COL_SPEC_1);
    public static final List<com.legend.model.FunctionId> AT_RELATION_WRITE = com.legend.model.FunctionId.ofAll(WRITE__RELATION_1__ACCESSOR_1);
    public static final List<com.legend.model.FunctionId> AT_RUNTIME_CURRENT_USER_ID = com.legend.model.FunctionId.ofAll(CURRENT_USER_ID);
    public static final List<com.legend.model.FunctionId> AT_STRING_ASCII = com.legend.model.FunctionId.ofAll(ASCII__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_CHAR = com.legend.model.FunctionId.ofAll(CHAR__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_CHUNK = com.legend.model.FunctionId.ofAll(CHUNK__STRING_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_CONTAINS = com.legend.model.FunctionId.ofAll(CONTAINS__STRING_1__STRING_1, CONTAINS__STRING_0_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_DECODE_BASE64 = com.legend.model.FunctionId.ofAll(DECODE_BASE64__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_ENCODE_BASE64 = com.legend.model.FunctionId.ofAll(ENCODE_BASE64__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_ENDS_WITH = com.legend.model.FunctionId.ofAll(ENDS_WITH__STRING_1__STRING_1, ENDS_WITH__STRING_0_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_FORMAT = com.legend.model.FunctionId.ofAll(FORMAT__STRING_1__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_STRING_GENERATION_GENERATE_GUID = com.legend.model.FunctionId.ofAll(GENERATE_GUID);
    public static final List<com.legend.model.FunctionId> AT_STRING_INDEX_OF = com.legend.model.FunctionId.ofAll(INDEX_OF__STRING_1__STRING_1, INDEX_OF__STRING_1__STRING_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_IS_ALPHA_NUMERIC = com.legend.model.FunctionId.ofAll(IS_ALPHA_NUMERIC__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_JARO_WINKLER_SIMILARITY = com.legend.model.FunctionId.ofAll(JARO_WINKLER_SIMILARITY__STRING_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_JOIN_STRINGS = com.legend.model.FunctionId.ofAll(JOIN_STRINGS__STRING_MANY, JOIN_STRINGS__STRING_MANY__STRING_1, JOIN_STRINGS__STRING_MANY__STRING_1__STRING_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_LEFT = com.legend.model.FunctionId.ofAll(LEFT__STRING_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_LENGTH = com.legend.model.FunctionId.ofAll(LENGTH__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_LEVENSHTEIN_DISTANCE = com.legend.model.FunctionId.ofAll(LEVENSHTEIN_DISTANCE__STRING_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_LPAD = com.legend.model.FunctionId.ofAll(LPAD__STRING_1__INTEGER_1, LPAD__STRING_1__INTEGER_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_LTRIM = com.legend.model.FunctionId.ofAll(LTRIM__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_MAKE_STRING = com.legend.model.FunctionId.ofAll(MAKE_STRING__ANY_MANY, MAKE_STRING__ANY_MANY__STRING_1, MAKE_STRING__ANY_MANY__STRING_1__STRING_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_MATCHES = com.legend.model.FunctionId.ofAll(MATCHES__STRING_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_PARSE_BOOLEAN = com.legend.model.FunctionId.ofAll(PARSE_BOOLEAN__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_PARSE_DATE = com.legend.model.FunctionId.ofAll(PARSE_DATE__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_PARSE_DECIMAL = com.legend.model.FunctionId.ofAll(PARSE_DECIMAL__STRING_1, PARSE_DECIMAL__STRING_1__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_PARSE_FLOAT = com.legend.model.FunctionId.ofAll(PARSE_FLOAT__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_PARSE_INTEGER = com.legend.model.FunctionId.ofAll(PARSE_INTEGER__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_PLUS = com.legend.model.FunctionId.ofAll(STRING_PLUS__STRING_MANY);
    public static final List<com.legend.model.FunctionId> AT_STRING_REGEXP_COUNT = com.legend.model.FunctionId.ofAll(REGEXP_COUNT__2, REGEXP_COUNT__3);
    public static final List<com.legend.model.FunctionId> AT_STRING_REGEXP_EXTRACT = com.legend.model.FunctionId.ofAll(REGEXP_EXTRACT__3, REGEXP_EXTRACT__4, REGEXP_EXTRACT__4P, REGEXP_EXTRACT__5);
    public static final List<com.legend.model.FunctionId> AT_STRING_REGEXP_INDEX_OF = com.legend.model.FunctionId.ofAll(REGEXP_INDEX_OF__2, REGEXP_INDEX_OF__3, REGEXP_INDEX_OF__3P, REGEXP_INDEX_OF__4);
    public static final List<com.legend.model.FunctionId> AT_STRING_REGEXP_LIKE = com.legend.model.FunctionId.ofAll(REGEXP_LIKE__2, REGEXP_LIKE__3);
    public static final List<com.legend.model.FunctionId> AT_STRING_REGEXP_REPLACE = com.legend.model.FunctionId.ofAll(REGEXP_REPLACE__4, REGEXP_REPLACE__5);
    public static final List<com.legend.model.FunctionId> AT_STRING_REPEAT_STRING = com.legend.model.FunctionId.ofAll(REPEAT_STRING__STRING_0_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_REPLACE = com.legend.model.FunctionId.ofAll(REPLACE__STRING_1__STRING_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_REVERSE_STRING = com.legend.model.FunctionId.ofAll(REVERSE_STRING__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_RIGHT = com.legend.model.FunctionId.ofAll(RIGHT__STRING_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_RPAD = com.legend.model.FunctionId.ofAll(RPAD__STRING_1__INTEGER_1, RPAD__STRING_1__INTEGER_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_RTRIM = com.legend.model.FunctionId.ofAll(RTRIM__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_SPLIT = com.legend.model.FunctionId.ofAll(SPLIT__STRING_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_SPLIT_PART = com.legend.model.FunctionId.ofAll(SPLIT_PART__STRING_0_1__STRING_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_STARTS_WITH = com.legend.model.FunctionId.ofAll(STARTS_WITH__STRING_1__STRING_1, STARTS_WITH__STRING_0_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_SUBSTR = com.legend.model.FunctionId.ofAll(SUBSTR__STRING_1__INTEGER_1, SUBSTR__STRING_1__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_SUBSTRING = com.legend.model.FunctionId.ofAll(SUBSTRING__STRING_1__INTEGER_1, SUBSTRING__STRING_1__INTEGER_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_TO_LOWER = com.legend.model.FunctionId.ofAll(TO_LOWER__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_TO_LOWER_FIRST_CHARACTER = com.legend.model.FunctionId.ofAll(TO_LOWER_FIRST_CHARACTER__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_TO_REPRESENTATION = com.legend.model.FunctionId.ofAll(TO_REPRESENTATION__ANY_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_TO_STRING = com.legend.model.FunctionId.ofAll(TO_STRING__ANY_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_TO_UPPER = com.legend.model.FunctionId.ofAll(TO_UPPER__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_TO_UPPER_FIRST_CHARACTER = com.legend.model.FunctionId.ofAll(TO_UPPER_FIRST_CHARACTER__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_STRING_TRIM = com.legend.model.FunctionId.ofAll(TRIM__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_VARIANT_CONVERT_FROM_JSON = com.legend.model.FunctionId.ofAll(FROM_JSON__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_VARIANT_CONVERT_TO = com.legend.model.FunctionId.ofAll(TO__VARIANT_0_1__T_0_1);
    public static final List<com.legend.model.FunctionId> AT_VARIANT_CONVERT_TO_MANY = com.legend.model.FunctionId.ofAll(TO_MANY__VARIANT_0_1__T_0_1);
    public static final List<com.legend.model.FunctionId> AT_VARIANT_CONVERT_TO_VARIANT = com.legend.model.FunctionId.ofAll(TO_VARIANT__ANY_MANY);
    public static final List<com.legend.model.FunctionId> AT_VARIANT_NAVIGATION_GET = com.legend.model.FunctionId.ofAll(GET__VARIANT_0_1__STRING_1, GET__VARIANT_0_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_GRAPH_FETCH_EXECUTION_ALLOY_CONFIG = com.legend.model.FunctionId.ofAll(ALLOY_CONFIG__4, ALLOY_CONFIG__5, ALLOY_CONFIG__6, ALLOY_CONFIG__7, ALLOY_CONFIG__8);
    public static final List<com.legend.model.FunctionId> AT_GRAPH_FETCH_EXECUTION_GRAPH_FETCH = com.legend.model.FunctionId.ofAll(GRAPH_FETCH__T_MANY__ROOT_GRAPH_FETCH_TREE_1, GRAPH_FETCH__T_MANY__ROOT_GRAPH_FETCH_TREE_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_GRAPH_FETCH_EXECUTION_GRAPH_FETCH_CHECKED = com.legend.model.FunctionId.ofAll(GRAPH_FETCH_CHECKED__T_MANY__ROOT_GRAPH_FETCH_TREE_1, GRAPH_FETCH_CHECKED__T_MANY__ROOT_GRAPH_FETCH_TREE_1__INTEGER_1);
    public static final List<com.legend.model.FunctionId> AT_GRAPH_FETCH_EXECUTION_SERIALIZE = com.legend.model.FunctionId.ofAll(SERIALIZE__T_MANY__ROOT_GRAPH_FETCH_TREE_1, SERIALIZE__T_MANY__ROOT_GRAPH_FETCH_TREE_1__CONFIG_1);
    public static final List<com.legend.model.FunctionId> AT_LINEAGE_SCAN_COLUMNS_SCAN_COLUMNS = com.legend.model.FunctionId.ofAll(SCAN_COLUMNS__2);
    public static final List<com.legend.model.FunctionId> AT_LINEAGE_SCAN_PROPERTIES_PROPERTY_TREE_BUILD_PROPERTY_TREE = com.legend.model.FunctionId.ofAll(BUILD_PROPERTY_TREE__LISTS);
    public static final List<com.legend.model.FunctionId> AT_LINEAGE_SCAN_PROPERTIES_SCAN_PROPERTIES = com.legend.model.FunctionId.ofAll(SCAN_PROPERTIES__4);
    public static final List<com.legend.model.FunctionId> AT_LINEAGE_SCAN_RELATIONS_SCAN_RELATIONS = com.legend.model.FunctionId.ofAll(SCAN_RELATIONS__FUNCTION_DEFINITION_1__MAPPING_1__EXTENSION_MANY, SCAN_RELATIONS__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__EXTENSION_MANY);
    public static final List<com.legend.model.FunctionId> AT_MAPPING_FROM = com.legend.model.FunctionId.ofAll(FROM__T_m__PACKAGEABLE_RUNTIME_1, FROM__T_m__MAPPING_1__PACKAGEABLE_RUNTIME_1, FROM__T_m__MAPPING_1__RUNTIME_1, FROM__FN_1__PACKAGEABLE_RUNTIME_1, FROM__FN_1__RUNTIME_1, FROM__T_m__RUNTIME_1);
    public static final List<com.legend.model.FunctionId> AT_MAPPING_WITH_CHAINED_MAPPINGS = com.legend.model.FunctionId.ofAll(WITH_CHAINED_MAPPINGS);
    public static final List<com.legend.model.FunctionId> AT_MAPPING_WITH_MAPPING = com.legend.model.FunctionId.ofAll(WITH_MAPPING);
    public static final List<com.legend.model.FunctionId> AT_METAMODEL_RELATION_NEW_TDSRELATION_ACCESSOR = com.legend.model.FunctionId.ofAll(NEW_TDS_RELATION_ACCESSOR__TDS_1);
    public static final List<com.legend.model.FunctionId> AT_ROUTER_EXECUTE = com.legend.model.FunctionId.ofAll(ROUTER_EXECUTE__FN_1__MAPPING_1__RUNTIME_1__EXTENSION_MANY, ROUTER_EXECUTE__FN_1__MAPPING_1__RUNTIME_1__EXECUTION_CONTEXT_1__EXTENSION_MANY, ROUTER_EXECUTE__FN_1__MAPPING_1__RUNTIME_1__EXTENSION_MANY__DEBUG_CONTEXT_1);
    public static final List<com.legend.model.FunctionId> AT_ROUTER_PREEVAL_PREVAL = com.legend.model.FunctionId.ofAll(PREVAL__FUNCTION_DEFINITION_1__EXTENSION_MANY, PREVAL__FUNCTION_DEFINITION_1__EXTENSION_MANY__DEBUG_CONTEXT_1);
    public static final List<com.legend.model.FunctionId> AT_TDS_ASC = com.legend.model.FunctionId.ofAll(ASC__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_TDS_DESC = com.legend.model.FunctionId.ofAll(DESC__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_TDS_EXTENSIONS_FIRST_NOT_NULL = com.legend.model.FunctionId.ofAll(FIRST_NOT_NULL__T_MANY);
    public static final List<com.legend.model.FunctionId> AT_TDS_FILTER = com.legend.model.FunctionId.ofAll(TDS_FILTER__TDS_1__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_TDS_GROUP_BY = com.legend.model.FunctionId.ofAll(GROUP_BY__K_MANY__FUNCTION_MANY__AGGREGATE_VALUE_MANY__STRING_MANY);
    public static final List<com.legend.model.FunctionId> AT_TDS_GROUP_BY_WITH_WINDOW_SUBSET = com.legend.model.FunctionId.ofAll(GROUP_BY_WITH_WINDOW_SUBSET__K_MANY__FUNCTION_MANY__AGGREGATE_VALUE_MANY__STRING_MANY__STRING_MANY__STRING_MANY);
    public static final List<com.legend.model.FunctionId> AT_TDS_LIMIT = com.legend.model.FunctionId.ofAll(LIMIT__TDS_1__INTEGER_0_1);
    public static final List<com.legend.model.FunctionId> AT_TDS_PROJECT = com.legend.model.FunctionId.ofAll(PROJECT__K_MANY__FUNCTION_MANY__STRING_MANY);
    public static final List<com.legend.model.FunctionId> AT_TDS_SORT = com.legend.model.FunctionId.ofAll(SORT__TDS_1__STRING_1__SORT_DIRECTION_1, SORT__TDS_1__STRING_MANY);
    public static final List<com.legend.model.FunctionId> AT_TDS_TABLE_TO_TDS = com.legend.model.FunctionId.ofAll(TABLE_TO_TDS__TABLE_1);
    public static final List<com.legend.model.FunctionId> AT_TDS_TDS_CONTAINS = com.legend.model.FunctionId.ofAll(TDS_CONTAINS__T_1__FUNCTION_MANY__TDS_1, TDS_CONTAINS__T_1__FUNCTION_MANY__STRING_MANY__TDS_1__FUNCTION_1);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_FUNCTIONS_DATABASE_TABLE_REFERENCE = com.legend.model.FunctionId.ofAll(TABLE_REFERENCE__DATABASE_1__STRING_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_FUNCTIONS_SQL_QUERY_TO_STRING_SQL_FALSE = com.legend.model.FunctionId.ofAll(SQL_FALSE);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_FUNCTIONS_SQL_QUERY_TO_STRING_SQL_NULL = com.legend.model.FunctionId.ofAll(SQL_NULL);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_FUNCTIONS_SQL_QUERY_TO_STRING_SQL_TRUE = com.legend.model.FunctionId.ofAll(SQL_TRUE);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_FUNCTIONS_SQLSTRING_TO_NON_EXECUTABLE_SQLSTRING = com.legend.model.FunctionId.ofAll(TO_NON_EXECUTABLE_SQL_STRING__FN_1__MAPPING_1__DATABASE_TYPE_1__EXTENSION_MANY);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_FUNCTIONS_SQLSTRING_TO_SQL = com.legend.model.FunctionId.ofAll(TO_SQL__FN_1__MAPPING_1__RUNTIME_1__EXTENSION_MANY);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_FUNCTIONS_SQLSTRING_TO_SQLSTRING = com.legend.model.FunctionId.ofAll(TO_SQL_STRING__FN_1__MAPPING_1__DATABASE_TYPE_1__EXTENSION_MANY);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_FUNCTIONS_SQLSTRING_TO_SQLSTRING_PRETTY = com.legend.model.FunctionId.ofAll(TO_SQL_STRING_PRETTY__FN_1__MAPPING_1__DATABASE_TYPE_1__EXTENSION_MANY, TO_SQL_STRING_PRETTY__FN_1__MAPPING_1__RUNTIME_1__EXTENSION_MANY);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_FUNCTIONS_TO_DDL_CREATE_SCHEMA_STATEMENT = com.legend.model.FunctionId.ofAll(DDL_CREATE_SCHEMA_STATEMENT__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_FUNCTIONS_TO_DDL_CREATE_TABLE_STATEMENT = com.legend.model.FunctionId.ofAll(DDL_CREATE_TABLE_STATEMENT__DB_1__STRING_1__STRING_1, DDL_CREATE_TABLE_STATEMENT__DB_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_FUNCTIONS_TO_DDL_DROP_AND_CREATE_SCHEMA_IN_DB = com.legend.model.FunctionId.ofAll(DROP_AND_CREATE_SCHEMA_IN_DB__STRING_1__CONN_1, DROP_AND_CREATE_SCHEMA_IN_DB__STRING_1__CONN_1__BOOLEAN_1);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_FUNCTIONS_TO_DDL_DROP_AND_CREATE_TABLE_IN_DB = com.legend.model.FunctionId.ofAll(DROP_AND_CREATE_TABLE_IN_DB__ANY_1__STRING_1__CONN_1, DROP_AND_CREATE_TABLE_IN_DB__ANY_1__STRING_1__STRING_1__CONN_1);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_FUNCTIONS_TO_DDL_DROP_SCHEMA_STATEMENT = com.legend.model.FunctionId.ofAll(DDL_DROP_SCHEMA_STATEMENT__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_FUNCTIONS_TO_DDL_DROP_TABLE_STATEMENT = com.legend.model.FunctionId.ofAll(DDL_DROP_TABLE_STATEMENT__DB_1__STRING_1, DDL_DROP_TABLE_STATEMENT__DB_1__STRING_1__STRING_1);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_METAMODEL_EXECUTE_CREATE_TEMP_TABLE = com.legend.model.FunctionId.ofAll(CREATE_TEMP_TABLE__STRING_1__COLUMN_MANY__FUNCTION_1__CONN_1, CREATE_TEMP_TABLE__STRING_1__COLUMN_MANY__FUNCTION_1__BOOLEAN_1__CONN_1);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_METAMODEL_EXECUTE_DROP_TEMP_TABLE = com.legend.model.FunctionId.ofAll(DROP_TEMP_TABLE__STRING_1__CONN_1);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_METAMODEL_EXECUTE_EXECUTE_IN_DB = com.legend.model.FunctionId.ofAll(EXECUTE_IN_DB__STRING_1__CONN_1__INTEGER_1__INTEGER_1, EXECUTE_IN_DB__STRING_1__CONN_1, EXECUTE_IN_DB__STRING_1__CONNECTION_STORE_1);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_METAMODEL_EXECUTE_EXECUTE_IN_DB_TO_TDS = com.legend.model.FunctionId.ofAll(EXECUTE_IN_DB_TO_TDS__STRING_1__FN_1);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_METAMODEL_EXECUTE_FETCH_DB_COLUMNS_META_DATA = com.legend.model.FunctionId.ofAll(FETCH_DB_COLUMNS_META_DATA);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_METAMODEL_EXECUTE_FETCH_DB_PRIMARY_KEYS_META_DATA = com.legend.model.FunctionId.ofAll(FETCH_DB_PRIMARY_KEYS_META_DATA);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_METAMODEL_EXECUTE_FETCH_DB_SCHEMAS_META_DATA = com.legend.model.FunctionId.ofAll(FETCH_DB_SCHEMAS_META_DATA);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_METAMODEL_EXECUTE_FETCH_DB_TABLES_META_DATA = com.legend.model.FunctionId.ofAll(FETCH_DB_TABLES_META_DATA);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_METAMODEL_EXECUTE_LOAD_CSV_TO_DB_TABLE = com.legend.model.FunctionId.ofAll(LOAD_CSV_TO_DB_TABLE__STRING_1__TABLE_1__CONN_1);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_MILESTONING_CONCATENATE_TEMPORAL_TDS_QUERIES = com.legend.model.FunctionId.ofAll(CONCATENATE_TEMPORAL_TDS_QUERIES);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_POST_PROCESSOR_CTE_EXTRACTION_EXTRACT_SUBQUERIES_AS_CTES = com.legend.model.FunctionId.ofAll(EXTRACT_CTES);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_POST_PROCESSOR_NON_EXECUTABLE = com.legend.model.FunctionId.ofAll(NON_EXECUTABLE_PP);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_POST_PROCESSOR_REPLACE_TABLES = com.legend.model.FunctionId.ofAll(REPLACE_TABLES);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_TEST_DATA_GENERATION_EXECUTION_PLAN_PLAN_TEST_DATA_GENERATION = com.legend.model.FunctionId.ofAll(PLAN_TEST_DATA_GENERATION__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__EXECUTION_CONTEXT_1__TABLE_ROW_IDENTIFIERS_MANY__BOOLEAN_1__EXTENSION_MANY, PLAN_TEST_DATA_GENERATION__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__EXECUTION_CONTEXT_1__TABLE_ROW_IDENTIFIERS_MANY__BOOLEAN_1__TEMPORAL_MILESTONING_DATES_0_1__EXTENSION_MANY);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_TEST_DATA_GENERATION_GENERATE_SEED_DATA_STRING = com.legend.model.FunctionId.ofAll(GENERATE_SEED_DATA_STRING__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__EXECUTION_CONTEXT_1__ANY_MANY__EXTENSION_MANY);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_TEST_DATA_GENERATION_GENERATE_TEST_DATA = com.legend.model.FunctionId.ofAll(GENERATE_TEST_DATA__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__TABLE_ROW_IDENTIFIERS_MANY__EXTENSION_MANY);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_TEST_DATA_GENERATION_GET_RELATIONAL_CSVDATA_FROM_QUERY = com.legend.model.FunctionId.ofAll(GET_RELATIONAL_CSV_DATA__FN_1__MAPPING_1);
    public static final List<com.legend.model.FunctionId> AT_RELATIONAL_TESTS_CSV_TO_CSV = com.legend.model.FunctionId.ofAll(TO_CSV__TDS, TO_CSV__TDS_BOOL, TO_CSV__TDS_FMT);

    // The GENERATED prelude is a MODULE (Prelude.java reads prelude.pure;
    // Compiler.bootLayer compiles it beside the system metamodel —
    // SYSTEM_PRELUDE_DESIGN §10, PRELUDE_MODULE_HOMEWORK). It is not in
    // this catalog: this catalog is the native signatures, Lite, and the
    // hand shapes Java constructs before a model exists.

    // the platform's registry is a constant of the process from here on: every native's constant above registered
    // itself as it initialised (2026-11-09, base.Sealed: a registration after this is refused)
    static {
        ALL_CLASSES.seal();
        ALL_ENUMS.seal();
        ALL.seal();
    }
}
