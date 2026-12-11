// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.testing.SourceFiles;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * STOP THE BLEEDING (platform architecture untangle, step 0, 2026-09-24).
 *
 * <p>A compiler identifies a function by the DECLARATION its resolver chose and
 * dispatches on that; it never re-identifies it from a name string, and it never
 * asks what CATEGORY of function it is (a PCT function, an assert, a
 * platform-owned one) — such a question is always compensation for a gap in the
 * generic path. This census counts every place core's main code still does
 * either, per shape, and pins each count SHRINK-ONLY: nothing new may be added,
 * and the untangle drives each to zero by replacing the shape, never by
 * rewording it. The sites are written to {@code identity-sites.tsv} (category,
 * file:line, code) — the work list.
 *
 * <p>The scan reads each file with its comments removed (string literals kept),
 * so a shape split across lines is still one site and a comment is never one.
 * {@link PlatformNamesGuardrailTest} already pins {@code equals("meta::…")} and
 * the function-FQN literals outside the catalogs; this census counts the
 * OPERATIONS on names beside them.
 */
@Tag("guardrail")
class IdentityGuardrailTest {

    private static final String MAIN = "core/src/main/java/com/legend";

    /** Shape → pattern. Each is a way of identifying a function or type by its
     * NAME TEXT, or of asking a function's category. */
    private static final Map<String, Pattern> SHAPES = new LinkedHashMap<>();

    static {
        // a name accessor compared as text: x.qualifiedName().equals(…),
        // af.function().startsWith(…), t.fqn().endsWith(…)
        SHAPES.put("NAME_COMPARE", Pattern.compile(
                "(qualifiedName|function|fqn|fullPath|rawFqn)\\(\\)\\s*\\.\\s*"
                        + "(equals|startsWith|endsWith|contains|equalsIgnoreCase)\\("));
        // the same comparison written the other way round: K.equals(x.qualifiedName())
        SHAPES.put("NAME_COMPARE_REVERSED", Pattern.compile(
                "\\.equals\\(\\s*[A-Za-z_][A-Za-z0-9_.]*\\.(qualifiedName|function|fqn|fullPath|rawFqn)\\(\\)\\s*\\)"));
        // a literal name as the receiver: "meta::…".equals(x)
        SHAPES.put("LITERAL_NAME_COMPARE", Pattern.compile(
                "\"meta::[^\"]*\"\\s*\\.\\s*(equals|startsWith|endsWith|contains)\\("));
        // a package prefix or name suffix tested as text: .startsWith("meta::…"), .endsWith("::x")
        SHAPES.put("NAME_AFFIX_TEST", Pattern.compile(
                "\\.(startsWith|endsWith|contains)\\(\\s*\"(meta::|::)"));
        // a name cut apart to recover a package or simple name
        SHAPES.put("NAME_CUTTING", Pattern.compile(
                "(lastIndexOf|indexOf)\\(\\s*(\"::\"|':')\\s*\\)|split\\(\\s*\"::\"\\s*\\)"));
        // a signature id cut at '_' to guess its base name
        SHAPES.put("SIGNATURE_ID_CUTTING", Pattern.compile("SignatureMangle\\s*\\.\\s*resolve\\("));
        // the native catalog asked by (possibly bare) NAME rather than by declaration
        SHAPES.put("CATALOG_LOOKUP_BY_NAME", Pattern.compile("\\bnative(Keys|Functions)At\\("));
        // the compiler minting a call by a bare (or any literal) name — step 5
        // spells these by the declaration (untangle 4b.0, 2026-09-25)
        SHAPES.put("MINT_BY_NAME", Pattern.compile("(new AppliedFunction|Calls\\.(platform|exact|carrier|renamed|among|infixRun|infixRunAmong))\\(\\s*\""));
        // a language form dispatched on a spelled name — 4d dispatches by the
        // form's owned declarations
        SHAPES.put("FORM_DISPATCH_BY_NAME", Pattern.compile("\\bCoreFn\\.of\\("));
        // BLIND SPOTS closed by the 2026-09-25 audit: a name held in a LOCAL
        // string compared to a bare or platform literal (fn.equals("agg")),
        // a switch label that is a name, and a form/registry map asked by a
        // spelled name — none of the shapes above saw them; the agg capture
        // (D7) walked through this gap
        SHAPES.put("LOCAL_NAME_COMPARE", Pattern.compile(
                "\\b[a-z][A-Za-z0-9]*\\s*\\.\\s*equals\\(\\s*\"(meta::|[a-z][A-Za-z0-9]*\")"));
        SHAPES.put("CASE_NAME_LABEL", Pattern.compile("\\bcase\\s+\"meta::"));
        SHAPES.put("PARSE_NAME_LOOKUP", Pattern.compile(
                "parseNames\\(\\)\\s*\\.\\s*get\\(|\\bBY_NAME\\s*\\.\\s*get\\("));
        // an implementer family, a language form or a legacy vocabulary looked up by name text
        // (2026-09-26, step 2: a family asked by the callee's IDENTITY —
        // `X.of(nc.callee().id())`, `X.of(Calls.calleeIdOf(n))` — is the
        // declared dispatch, not a lookup by name text, and is not counted)
        SHAPES.put("FAMILY_LOOKUP_BY_NAME", Pattern.compile(
                "NativeFn\\s*\\.\\s*[A-Z][A-Za-z]*\\s*\\.\\s*of(Lifted|Derived)?\\((?!\\s*(?:[\\w.]+\\.callee\\(\\)\\.id\\(\\)|(?:com\\.legend\\.compiler\\.spec\\.typed\\.)?Calls\\.calleeIdOf\\(|[a-z]\\w*\\.id\\(\\)))|\\bCoreFn\\s*\\.\\s*of\\("
                        + "|\\.matches\\(\\s*[a-z]+\\s*\\.\\s*function\\(\\)\\s*\\)|RowGetter\\s*\\.\\s*of\\("));
        // a function's CATEGORY asked: compensation for a gap in the generic path
        // (2026-09-26, step 2: a METHOD-REFERENCE spelling, `X::isStatementOnly`,
        // escaped this pattern — the statement inliner's site was uncounted
        // until it was respelled as a call; both spellings count now)
        SHAPES.put("FUNCTION_CATEGORY_CHECK", Pattern.compile(
                "isPlatformOwnedFunction\\(|isVerdictFunction\\(|isStatementOnly\\(|::isStatementOnly\\b|::isVerdictFunction\\b|PCT_PROFILE"
                        + "|CORE_FUNCTION_PACKAGES|\"_this\"|\"NormalizeRequiredFunction\""
                        + "|isPlatformImplementedDerived\\(|ASSERT_FAMILY_OWNED"));
    }

    /** The measured counts, 2026-09-24 — SHRINK-ONLY. A site leaves when the
     * code dispatches on the resolved declaration (or a registered lang item)
     * instead; lower the pin in the same commit.
     * 4a (2026-09-24, the pick by table): CATALOG_LOOKUP_BY_NAME 180 -> 179
     * (Scalars' no-rule branch reads the table), FAMILY_LOOKUP_BY_NAME 89 -> 87
     * (the inliner's and StoreEscapees' derived-member checks), FUNCTION_CATEGORY_CHECK
     * 19 -> 16 (isPlatformImplementedDerived and its two readers).
     * 4b.0 (2026-09-25): two shapes ADDED so 4b's deferrals cannot quietly stay —
     * MINT_BY_NAME 145 (the compiler minting a call by a literal name; step 5
     * spells these by the declaration), FORM_DISPATCH_BY_NAME 21 (CoreFn.of on
     * a spelled name; 4d dispatches by the form's owned declarations).
     * 4b.1 (2026-09-25): 214 -> 209, 94 -> 84, 65 -> 64 (readers ask what a call
     * REFERS TO: StaticFold's fold ops, the if-prune, ValidateDesugar, ScanRelations,
     * MappingNormalizer, ContextReading; AppliedFunction.isIf deleted); MINT_BY_NAME
     * 145 -> 144 (booleanizeCaseLiterals keeps the resolved node).
     * 4b.2 (2026-09-25): CATALOG_LOOKUP_BY_NAME 179 -> 172 (the catalog refuses a
     * bare name; resolution asks BareNames, the courtesy loop and the bare
     * readers are gone), FUNCTION_CATEGORY_CHECK 16 -> 13 (CORE_FUNCTION_PACKAGES
     * deleted), MINT_BY_NAME 144 -> 143 (the TDSNull funnel spells sqlNull's FQN).
     * Audit burn (2026-09-25): three BLIND-SPOT shapes added at measured values —
     * LOCAL_NAME_COMPARE 90, CASE_NAME_LABEL 4, PARSE_NAME_LOOKUP 3 (the parser
     * and wire emitters excluded: parse products); CoreFn.of's name-tail fallback
     * and three alias arms deleted (NAME_CUTTING 106 -> 105, CATALOG_LOOKUP 172 ->
     * 170, NAME_AFFIX 53 -> 51), Typer.aliasNormalized deleted, MappingNormalizer's
     * dead infix arms deleted (NAME_COMPARE 209 -> 207, REVERSED 84 -> 81). */
    private static final java.util.Set<String> LOCAL_SHAPES =
            java.util.Set.of("LOCAL_NAME_COMPARE", "CASE_NAME_LABEL", "PARSE_NAME_LOOKUP");

    private static final Map<String, Integer> PINS = Map.ofEntries(
            // step 3 homework (2026-09-26): 207 -> 208 is NOT a new site — BareNames'
            // lite-partition test (a package-prefix check on the tier's FQN) was
            // written on a local variable the pattern never saw; the tiers are data
            // now (TierFqn) and the same test reads fqn(), so the pattern sees it.
            // Retired when the surface is a declaration fact (step 3, Bindings).
            Map.entry("NAME_COMPARE", 207),   // 206 -> 207 (2026-11-25, B3 step 5a's review M4: PlatformTypes.isEnumClass -- the class every enumeration extends, read by the one equality's type rule as known only at run time; a platform type's identity is its path, as isAny and isNil beside it read theirs, and there is no declaration to dispatch on); 205 -> 206 (2026-11-06, main's merge (#83, #89) into the timeseries branch, measured: the two sites below, one from each side, each 204 -> 205 on its own); 204 -> 205 (2026-11-03, the A2 gate, register S146: model/SignatureMangle.mangle, a user's function spells its relation's columns and one of upstream's namespace, meta::, keeps upstream's id -- the namespace is the one fact that says whose a declaration is; 2a had spelled average's, zScore's and joinStrings' columns, 21 catalog overloads diverging); 204 -> 205 (2026-10-31, the test-is-the-product plan's M3c: QueryDoor asks whether a from()'s named runtime is the plan's own runtime -- the plan's runtime is handed in as its path, and a runtime has no declaration to dispatch on, its path is its identity; not a function-category check); 203 -> 204 (2026-10-22, main's merge into the plan path branch, measured: the branch's type values travel as their paths, 2026-10-20 -- PlatformTypes.isClassMetaclass and typeValuePath read a type VALUE's path, the element itself, where no declaration is there to dispatch on); 202 -> 203 (2026-10-19, the Cypher translator's let, the parity lanes' exponential temporal SQL: protocol/cypher/Shares.named reads back the Pure the translator itself wrote -- its marks, a projection's shape, the constructs the database evaluates lazily -- before any resolution, so there is no declaration to dispatch on; one site, every read through it); 205 -> 202 (2026-10-10, L7 "resolve once" steps 3-4: readers read the record)
            // 208 -> 205 (2026-10-06, build rebuild Phase 3: measured when the table became the one authority)
            Map.entry("NAME_COMPARE_REVERSED", 78), // 79 -> 78 (2026-10-21, leg 8 step 2, rule A: a model store's negative number is the parser's one literal, so the emitter's negation fold and its "minus" test are gone); 81 -> 79 (2026-10-10, L7 "resolve once" steps 3-4: readers read the record)
            Map.entry("LITERAL_NAME_COMPARE", 65),   // 64 -> 65 (2026-09-27, T4a): protocol/ProtocolUpgrade, upstream's protocol converter for a Result variable ("meta::pure::mapping::Result" on the WIRE, before any resolution)
            Map.entry("NAME_AFFIX_TEST", 55),       // 54 -> 55 (2026-11-03, the A2 gate, register S146: the same line of model/SignatureMangle.mangle, upstream's namespace meta:: tested as a prefix); 53 -> 54 (2026-11-01, docs/TS_LIBRARY_DEFINES_THE_LANGUAGE_2026_10_31.md M3/S5): compiler/spec/TsIslands.memberOf, the #TS catalog's one reader of a package's members -- the library's words and enumerations -- by their paths (the model lists elements by path alone)
            // 52 -> 53 (2026-10-29, track L, D50d): MixedEncoding.enumerationKind reads a tagged slot's KIND -- the
            // plan format's own vocabulary (the eight primitives' names, DateTime(n), an enumeration's path) -- for
            // an enumeration's; the kind is the plan's text, written by the lowering and read back by it and the
            // decoders, never an element name resolved against the model (the class the guard bans)
            // 51 -> 52 (2026-10-11, the ~func descriptor refusal: MappingFromProtocol.refuseDescriptorTypes tests a
            // descriptor TYPE's spelling for a package path, the engine's FunctionDescriptor.validateType rule on text
            // that is never resolved into a declaration; not an element name's affix)
            Map.entry("NAME_CUTTING", 109),   // held at 109 (2026-12-11, PR #218's audit S2: the name resolver's index, compiler/NameUniverse, files each name under its last segment, two cuts of its own -- the package and simple name split once per name when a universe is built, and a bare name's colon test -- replacing the per-package candidate strings; model/SignatureMangle's two cuts folded into one, simpleStart; measured 101 against main's 99); 108 -> 109 (2026-11-21, the BE audit 3's M3, stage B's BE: resolver/ChainDispatch.nameOf, a failed cast's two classes printed by their names as legend-pure's Cast prints them -- display in an error's operands, never identity; the resolver reaches no protocol splitter; raised for the user's word in the BE PR); 107 -> 108 (2026-11-06, main's merge (#83, #89) into the timeseries branch, measured: each side added one under the pin's slack, the base at 106 -- the branch's protocol/ts/TsWords.form, a refusal's words spelling a parameter's type by its simple name (display, never identity; 4b7f19a76, 2026-11-01), and main's judge/VerdictBatch:112). 108 -> 107 (2026-10-21, the reference checks after leg 8: PlatformTypes.isProfile matches a profile by its path alone, the platform's profiles being declared, so its simple-name cut is gone); 107 -> 108 (2026-10-15, the Cypher island, docs/CYPHER_STUDY_2026_10_15.md §12.1: compiler/spec/CypherIslands.Labels indexes the model's classes by simple name once per model, because a Cypher label is a simple name by the language's nature (C2); a label naming several classes is refused by name, with their paths, and a label may be a full path in backticks); 105 -> 106 (2026-10-09, Phase 3 rebased onto main: protocol leg 2 step 3's PersistenceReader.kindOf splits a wire-type KEY at ':' (76ed304bf), not a function name; the pin follows the count); 106 -> 105 (2026-10-06, build rebuild Phase 3: measured); 104 -> 106 (2026-09-27, T4a): protocol/PureComposer prints as upstream's printer does -- it strips a wire function name's package to match its special forms and splits a path to quote each segment; 105 -> 104 (2026-09-26, step 2: the unroller's bare-name cut retired with its by-name fold test)
            // 106 -> 107 (2026-10-10, L7 step 4: a bare signature-id reference is qualified by its base in the resolver's
            // pointer arm (qualifyIdByBase), once, where the typer walked the tiers from the bare base at every read)
            Map.entry("SIGNATURE_ID_CUTTING", 2),
            // 1 -> 2 (2026-10-10, L7 step 4: the resolver's pointer arm cuts a bare id to its base once; the typer's site
            // keeps resolving a qualified id)
            Map.entry("CATALOG_LOOKUP_BY_NAME", 9),   // 10 -> 9 (2026-10-06, build rebuild Phase 3: candidates merge by function id; StatementInline still leaves a call to overload resolution when a function it names has a built-in); 170 -> 10 (2026-09-26, execution plan step 2: every rule table registers the catalog's generated overload groups and is keyed by FunctionId; nativeKeysAt/nativeNamed/registeredAt and the bare index are deleted; the 10 left are QUALIFIED lookups, nativeFunctionsAt(fqn), which step 3 turns into declaration-table reads)
            Map.entry("FAMILY_LOOKUP_BY_NAME", 13),   // 33 -> 13 (2026-10-06, build rebuild Phase 3: a form is read off the names a call resolves to, ResolvedNames.form); 87 -> 33 (2026-09-26, execution plan step 2: every implementer family is asked by the callee's FunctionId — 54 sites — and the by-name lookups those sites used are deleted from NativeFn; the 33 left are CoreFn.of(spelling) and RowGetter.of(spelling) in the typer, step 3/5)
            Map.entry("FUNCTION_CATEGORY_CHECK", 9),   // 14 -> 9 (2026-10-06, build rebuild Phase 3: the PCT rule and the platform-owned and assert-family lists are gone); 13 -> 14 (2026-09-26, step 2): not a new site — StatementInline's statement-only check was spelled as a method reference the pattern missed; the pattern now sees both spellings and the count is the true 14
            Map.entry("MINT_BY_NAME", 152),   // 142 -> 18 (2026-10-10, L7 "resolve once" steps 3-4: every call built after the resolver is built by Calls, with its record)
            // 143 -> 142 (2026-09-27: the #>{}# island's record is built by ONE factory, AppliedFunction.tableReference, for the parser and the protocol reader; the parser's two mints went into it)
            Map.entry("FORM_DISPATCH_BY_NAME", 1),   // 21 -> 1 (2026-10-06, build rebuild Phase 3: ResolvedNames.form)
            Map.entry("LOCAL_NAME_COMPARE", 85),   // 87 -> 85 (2026-10-06, build rebuild Phase 3: measured); 90 -> 87 (2026-09-26, step 2: three local-name compares in the rule tables left with the bare names)
            Map.entry("CASE_NAME_LABEL", 4),
            Map.entry("PARSE_NAME_LOOKUP", 2));   // 3 -> 2 (2026-12-11, PR #218's audit S2: BareNames' form tier reads its spellings precomputed from CoreFn's table once, Forms.SPELLED, not parseNames().get(name) per call)

    @Test
    void stringIdentityAndCategoryChecksOnlyShrink() throws IOException {
        Map<String, Integer> counts = new LinkedHashMap<>();
        SHAPES.keySet().forEach(k -> counts.put(k, 0));
        List<String> sites = new ArrayList<>();
        sites.add("shape\tsite\tcode");
        try (Stream<Path> files = SourceFiles.underWithMoved(MAIN).stream()) {
            for (Path f : files.filter(p -> p.toString().endsWith(".java")).sorted().toList()) {
                String code = withoutComments(Files.readString(f));
                String rel = SourceFiles.relWithMoved(MAIN, f);
                for (var shape : SHAPES.entrySet()) {
                    // the parser and the wire emitters compare PARSE PRODUCTS
                    // (grammar keywords, protocol tags), never a resolved name
                    // (study §14.8): the local-compare shapes skip them
                    if (LOCAL_SHAPES.contains(shape.getKey())
                            && (rel.contains("/parser/") || rel.contains("/protocol/"))) {
                        continue;
                    }
                    Matcher m = shape.getValue().matcher(code);
                    while (m.find()) {
                        counts.merge(shape.getKey(), 1, Integer::sum);
                        sites.add(shape.getKey() + "\t" + rel + ":" + lineOf(code, m.start())
                                + "\t" + lineText(code, m.start()));
                    }
                }
            }
        }
        Files.createDirectories(com.legend.testing.TestOutputs.dir());
        Files.write(com.legend.testing.TestOutputs.file("identity-sites.tsv"), sites);
        System.out.println("[identity-guardrail] " + counts);
        List<String> grew = new ArrayList<>();
        for (var e : counts.entrySet()) {
            int pin = PINS.getOrDefault(e.getKey(), 0);
            if (e.getValue() > pin) {
                grew.add(e.getKey() + " " + e.getValue() + " > " + pin);
            }
        }
        assertTrue(grew.isEmpty(), "string identity / function-category checks GREW (shrink-only;"
                + " dispatch on the resolved declaration instead): " + grew
                + " — the sites are in identity-sites.tsv");
    }

    /** {@code src} with every comment replaced by spaces (newlines kept, so
     * offsets keep their line numbers); string and char literals untouched. */
    static String withoutComments(String src) {
        StringBuilder out = new StringBuilder(src.length());
        int i = 0;
        int n = src.length();
        while (i < n) {
            char c = src.charAt(i);
            if (c == '"' && src.startsWith("\"\"\"", i)) {
                int end = src.indexOf("\"\"\"", i + 3);
                end = end < 0 ? n : end + 3;
                out.append(src, i, end);
                i = end;
            } else if (c == '"' || c == '\'') {
                int j = i + 1;
                while (j < n && src.charAt(j) != c && src.charAt(j) != '\n') {
                    j += src.charAt(j) == '\\' ? 2 : 1;
                }
                j = Math.min(j + 1, n);
                out.append(src, i, j);
                i = j;
            } else if (c == '/' && i + 1 < n && src.charAt(i + 1) == '/') {
                while (i < n && src.charAt(i) != '\n') {
                    out.append(' ');
                    i++;
                }
            } else if (c == '/' && i + 1 < n && src.charAt(i + 1) == '*') {
                int end = src.indexOf("*/", i + 2);
                end = end < 0 ? n : end + 2;
                for (int k = i; k < end; k++) {
                    out.append(src.charAt(k) == '\n' ? '\n' : ' ');
                }
                i = end;
            } else {
                out.append(c);
                i++;
            }
        }
        return out.toString();
    }

    private static int lineOf(String code, int offset) {
        int line = 1;
        for (int i = 0; i < offset; i++) {
            if (code.charAt(i) == '\n') {
                line++;
            }
        }
        return line;
    }

    private static String lineText(String code, int offset) {
        int s = code.lastIndexOf('\n', offset) + 1;
        int e = code.indexOf('\n', offset);
        return code.substring(s, e < 0 ? code.length() : e).strip();
    }
}
