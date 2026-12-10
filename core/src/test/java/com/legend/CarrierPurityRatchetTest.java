// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.testing.SourceFiles;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The CARRIER PURITY RATCHET (CARRIER_REDESIGN.md tenet #1, R0): the
 * pre-dialect layers (lowering + resolver + plan) must not construct
 * backend-DATA-MODEL idioms — list/array values and their functions,
 * UNNEST placements. Each rung of the redesign moves a family into the
 * semantic-node + strategy-pass world and DELETES the direct emission;
 * the pins below only shrink, then freeze at ZERO. A count above a pin
 * is silent scope creep and fails the build; a count below means the
 * rung landed — tighten the pin in the SAME commit.
 *
 * <p>SqlFn entries are SEMANTIC vocabulary (each dialect's switch spells them) —
 * the violation class is the backend data-model idiom, per the doc's
 * §4 definition. LIST_* / UNNEST SqlFn references upstream are counted
 * because those functions presuppose the list carrier itself.
 */
@Tag("guardrail")
class   CarrierPurityRatchetTest {

    /** Pattern -> R0 census pin (2026-08-01, main @ 85ff6c8a; raw
     * occurrences, comment mentions included — the instrument's own
     * counting semantics). */
    private static final Map<String, Integer> PINS = Map.of(
            // 34→36 (2026-08-19): ListEncodings.map's singleton-wrap and
            // empty-list spellings — the map SEMANTIC NODE's wire-shape
            // rule (scalar sources wrap; [0..1] empties stay empty),
            // not new ad-hoc idioms. 37→36 (2026-08-19 Clause-2c
            // redesign): equalityWireOperand's dual wrap DELETED —
            // verdicts moved to World 1. 36→37 (slice 9): the static-
            // pivot IN-membership pre-filter — the ENGINE's own
            // row-restriction semantics, a semantic emission.
            // 37→38 (2026-08-21 stamp C1): the collection-mapper cell
            // RE-BOX — scalar-STAMPED cells wrap [cell] so the flatten
            // contract holds once singleton literals lower as their
            // element (the box moved from the literal to the ONE
            // consumer whose contract needs it; net honest).
            // 38→34 (burn slice 8, ListShapes dissolution): the dead
            // listArg/definitelyScalar wraps and the shape-decided
            // ArrayLit escapes are GONE; wrap helpers are stamp-read.
            // 34→35 (multiplicity audit slice 3): toOneMany over a
            // to-one operand RE-CARRIERS to the list its [1..*] stamp
            // promises downstream — a designed one-value carrier at the
            // stamp seam, not a shape guess.
            // 35→36 (audit slice 4): distinct's to-one guard — the
            // same one-element re-carrier its synonym removeDuplicates
            // always had (a [0..1] value hit the list-lambda binder).
            // 36→38 (2026-08-22 X5): the keyed-instance canon's TWO
            // empty-list normalizers (COALESCE(list_transform(...), []) —
            // NULL and empty are both the EMPTY key collection, engine
            // equal([],[]) TRUE). Verdict-lane only, same F3/F10
            // migration note as the LIST_ row above.
            // 135→141 (2026-08-30 TDG lane S1): ListEncodings.lowerSortBy
            // — the sortBy SEMANTIC NODE's wire-shape rule (the stable
            // {k,i,v} struct-sort, mirroring the pinned 3-arg native sort
            // rule), same class as the map rule's row above: a semantic
            // node's own carrier spellings, not new ad-hoc idioms.
            // 38→39 (2026-08-23 F10 slice 2): LiteralSpelling.
            // mixedNumericArray — the kind-faithful carrier REBUILDS a
            // mixed-numeric literal collection as spelling texts (the
            // DOUBLE-promoted array erased Integer identity); a
            // designed carrier at the label seam, absorbed when
            // collections move behind their semantic node.
            // 39→40 (2026-08-23 F10 3b groundwork): format's
            // DECOMPOSITION of a spelled argument list rebuilds the raw
            // arg array through the structural inverse (unspell) — a
            // consumption artifact, not a new carrier emission.
            // 40→42 (2026-08-24 F10 3b harmonization): unspellMarked's
            // rebuilt raw array (the structural inverse of a marked
            // collection) + CastPolicy's per-element TO_VARIANT re-wrap
            // (reproducing the exact pre-carrier conformance shape) —
            // both CONSUMPTION-side inversions, not new carrier
            // emissions; absorbed with the collection semantic node.
            // 42→39 (2026-08-24 spell-debt burn-down): all three
            // inversion rebuilds DELETED with the unspell family —
            // no live flow delivered a spelled value to a
            // mid-expression consumer (probe + full chain); future
            // consumers conform BY EMISSION, never by inverting.
            // 39→41 (M4 re-land 2026-08-25, the hetero-LITERAL claim):
            // the claim's ONE designed emission at the label seam (the
            // Lowerer's Array(LITERAL) construction — same family as
            // the mixedNumericArray row) + format's spelled-slot PRINT
            // projection array (emission by static kind, the doctrine's
            // transform — not an inversion rebuild). Both absorb with
            // the collection semantic node.
            // 41→42 (disagree-9 burn 2026-08-31): staticTemporalText
            // REBUILDS an existing literal array with its elements'
            // written spellings (fidelity rewrite of an emission that
            // already existed — the mixedNumericArray class above);
            // absorbs with the collection semantic node.
            // 42 -> 40 (batch 88, 2026-09-06): tightened to the measured count
            // 40 -> 44 (track L, 2026-10-29, D50; the LIST_ row's note): MixedEncoding.taggedList BUILDS the tagged
            // list -- its positions, its tags, its comparable and each channel's array -- the semantic node's own
            // construction, as the mixedNumericArray row above was; L2 deletes that row's emission.
            // 44 -> 45 (track L, 2026-10-29, D50d): a literal list's all-NULL channel in the lambda-free equality
            // (TaggedLists.nullChannel).
            // 45 -> 42 (track L's L2, 2026-10-29): the LITERAL spelling carrier's emissions deleted
            // (LiteralSpelling.mixedNumericArray, printedFormatSlots, the sort's spelled ids).
            // 42 -> 48 (2026-11-29, the clean equality, lowering/Eq*): a written list's elements each as
            // its comparable form where it is written (no list function: a database with none answers it), a side
            // of one value as the list of it under hasSameElements and the list functions, the one-element tagged
            // list of a value carried with its kind (three arrays: positions, tags, comparables), and a written
            // list's upcast element read by its kind. Designed carriers of the one rule, none a shape guess. To the
            // user at landing (the record's "what moves" list).
            "new SqlExpr\\.ArrayLit\\(", 48,
            // 1 -> 2 (track L, 2026-10-29, D50): the tagged list's sort orders its positions by the comparable
            // (TaggedLists.sort), the same ordered aggregate the spelling carrier's sort used; L2 deletes that one.
            // 2 -> 5 (track L, 2026-10-29, D50d): the row-major flatten's arrays are ordered aggregates over its
            // cells (ValueCollections.rowMajorTaggedList: the arrays, and the rank struct's own aggregate so no
            // struct reaches a cell), and its all-NULL channel one more; the text flatten's LIST reducer goes with
            // L2.
            // 5 -> 4 (track L's L2, 2026-10-29): the spelling carrier's sort went.
            // 4 -> 3 (2026-11-06, the corpus's strictdate::testProject): a list over its rows has ONE construction
            // (ValueCollections.overCells: every array one ordered aggregate over the cells, the rank struct's too),
            // the row-major flatten's and the sort's over its renumbered cells (TaggedLists.sortRows).
            // 3 -> 4 (2026-11-29, the one-equality plan's phase 0, a temporary ceiling at the measured count, the
            // user: "Pins are okay"): a list bound as rows and compared whole is gathered channel by channel,
            // each one ordered aggregate over its cells (EqOverRows.listOverRows), as ValueCollections.overCells
            // gathers a list; phase 3's one rule reads rows through one adapter and the final number goes back to
            // the user then.
            "new SqlExpr\\.OrderedListAgg\\(", 4,
            // 136→137 (2026-08-19): ListEncodings.map's LIST_GET — the
            // map SEMANTIC NODE's wire-shape rule (a to-one result
            // unwraps from its singleton transform; Phase 4 channel B),
            // not a new ad-hoc idiom. 138→137 (2026-08-19 Clause-2c
            // redesign): Scalars.emptinessOf's static-empty arm DELETED —
            // verdicts moved to World 1. (A 2026-08-20 C2 toOne-unwrap
            // 137→138 was built, MEASURED against the full corpus —
            // milestoning −16 / union −23 — and REVERTED same day: the
            // list-shaped toOne operands are mostly synthesized
            // conformance markers whose list downstream consumes;
            // STAMP_DISCIPLINE_PROGRAM records the provenance-split
            // design that replaces the blanket emission.)
            // 137→139 (2026-08-20 stamp endgame): Scalars.
            // checkedExtract — the CHECKED toOne over a definite
            // list-producing CALL (LIST_LENGTH guard + LIST_GET), the
            // agg-strip's semantics spelled directly. UNLIKE the
            // reverted blanket unwrap this landed corpus-green with the
            // ledger byte-identical (the synthesized-conformance
            // operands it would have broken were healed first — C2c +
            // frame-honest stamps); the checked-narrowing SEMANTIC NODE
            // (guard-emission design) re-absorbs both sites when built.
            // 139→141 (deletion-leg rebuild): the minus LIST arm's
            // runtime-size-1 negate guard (LIST_LENGTH + LIST_GET) —
            // real pure negates a size-1 collection; the first-element
            // seed returned +x (residue recorded at the C1 landing).
            // 141→129 (burn slice 8): LIST_PRODUCERS became SqlFn
            // metadata (function facts live on the enum, outside the
            // pre-dialect ban zone) and the dissolved ListShapes' dead
            // arms took their references with them.
            // 127→129 (2026-08-22 X5): TWO sites in the keyed-instance
            // canon (CanonicalRenderSql — list_transform over key-value
            // collections). VERDICT-LANE ONLY, never product data flow:
            // a dialect without the carrier fails the wrapped query and
            // the canon-exec tunnel declines, counted — a wrong verdict
            // is impossible. Migrates to the carrier strategy with
            // F3/F10 (the H2 list-encoding leg).
            // 129→132 (2026-08-22 F12): the map canon's THREE sites
            // (LIST_GET on map_extract, LIST_SORT + LIST_TRANSFORM over
            // the entry texts) — same verdict-lane-only argument, same
            // F3/F10 migration note.
            // 129→127 (D1): checkedExtract's guard spelling moved INTO the
            // renderer behind the CheckedOne SEMANTIC NODE — the exact
            // re-absorption its justification promised.
            // 132→133 (2026-08-23 F13c): InstanceEquality's canonical
            // MEMBERSHIP (contains/in over instances = equal() per
            // element — LIST_TRANSFORM to the verdict canon's texts).
            // Verdict-lane only, same family and F3/F10 migration note
            // as the instanceCanon/mapCanon rows above; absorbed when
            // the canon family moves behind its semantic node.
            // 133→134 (2026-08-23 F13b(a)): the property-nav FLATTEN —
            // pure's auto-map over a collection FLATTENS a to-many
            // property ([$p1,$p2].locations is the flat union; the
            // model's declared multiplicity decides, never a shape
            // guess). Sits in the SAME arm as the pre-existing
            // property-nav LIST_TRANSFORM; both absorb together when
            // property navigation moves behind its semantic node.
            // 134→135 (2026-08-27 Channel B leg-4 batch): the sort
            // rule's dedup SEE-THROUGH pattern-MATCHES the existing
            // orderedDedup emission (dc.fn() == SqlFn.LIST_FILTER) —
            // a structural READ of a carrier idiom, not a new
            // emission; absorbs when dedup moves behind its semantic
            // node with the rest of the family.
            // 141→142 (disagree-9 burn 2026-08-31): staticTemporalText's
            // LIST_FILTER see-through — the same structural READ as its
            // UNNEST twin below, not a new emission.
            // 142→141 (corpus-zero cluster A, 2026-09-12): the checked
            // envelope's child hoist landed as SEMANTIC nodes
            // (SqlExpr.CheckedDefects / CheckedChildValue) spelled by the
            // DuckDB strategy CheckedDefectsToLists — and the envelope's
            // own-defects list emission folded one direct site away
            // 141→144 (2026-10-18, the plan path program's step 3, the text carrier): a List's elements and a Map's
            // keys are spelled one by one in Pure's grammar (LIST_TRANSFORM with the element's text as the lambda,
            // twice), a Map's value read as the existing idiom (LIST_GET over MAP_EXTRACT); the forms are the
            // carrier's own shapes, no new encoding
            // 144->149 (2026-10-22, main's merge into the plan path branch, measured; object identity, steps 2 and 3,
            // 2026-10-20, docs/OBJECT_IDENTITY_2026_10_20.md §3.3): InstanceEquality, the one owner of every
            // operation built on equal() over objects, reads a collection's elements by their identity or key canon
            // (LIST_TRANSFORM to the canons, LIST_FILTER with LIST_POSITION for removeDuplicates' first occurrence,
            // LIST_POSITION for indexOf) and MixedEncoding strips a declared-only object's identity element-wise
            // (LIST_TRANSFORM): the owner's semantic forms over the existing list idioms, no new encoding; they
            // absorb with the family when the owner lowers to its own semantic node
            // 149 -> 170 (track L, 2026-10-29, the decisions log D50): a mixed list as a list of tagged values
            // (SqlExpr.TaggedList, parallel typed arrays by position) is a SEMANTIC NODE, and lowering/TaggedLists
            // holds its wire-shape rules (sort by the comparable, the kept-list dedup, membership by a kind's
            // channel, at/first/last, reverse, the per-element print) over its positions -- the same class as the
            // sortBy and map rows above (a semantic node's own carrier spellings, not ad-hoc idioms); the spelling
            // carrier's sites they replace go with L2 (the LITERAL slot's deletion), re-measured then.
            // 170 -> 171 (track L, 2026-10-29, D50d): a tagged list on the variant carrier (TaggedLists.asVariantList),
            // the lane a row's cells read in a lambda are on.
            // 171 -> 170 (track L's L2, 2026-10-29): the spelling carrier's sites went with it; 170 -> 173 (the L1
            // audit's fixes, D53): the present positions of a literal list with an element that may be empty
            // (TaggedLists.presentPositions) and membership of a tagged value (containsElement).
            // 173 -> 172 (2026-11-22, item 3's S4 step 4, a shrink under the user's standing word for cleanups: the
            // database judge's sentence rows deleted)
            // 172 -> 182 (2026-11-29, the clean equality, lowering/Eq*): THE COMPARABLE FORM is written with
            // the list instructions -- a list's elements each transformed to its form, a map's entries zipped and
            // sorted into one order, a position found among forms, a list filtered to the first of each form --
            // net of the old object comparison's five deleted functions (InstanceEquality 497 -> 307 lines). The
            // dialects' own writing of these (H2 and the others with no list functions refuse them by name) is the
            // scale-out step. To the user at landing.
            // 182 -> 195 (2026-11-29, the one-equality plan's phase 0, a temporary ceiling at the measured count,
            // the user: "Pins are okay"): after the two reverts the clean classes hold EqForm 4, EqSame 8 (an
            // object's typed leaves, list by list), EqTagged 15 (a mixed list's elements compared in place; a
            // one-kind list read as variants beside a variant list), InstanceEquality 5 -> 1. Phase 3's one rule
            // asks the dialect for an element's key, so these sites go to the dialects; the final number goes back
            // to the user at the end of phase 3.
            // 195 -> 193 (2026-11-29, the same phase, a shrink: isDistinct over objects is the one all-distinct
            // instruction every dialect writes, no list function of its own)
            // 193 -> 198 (2026-11-29, the one-equality plan's phase 4, the same temporary ceiling at the measured
            // count, the user: "Pins are okay"): a map's keys are compared as == compares (legend-pure: by equal),
            // so a lookup finds the LAST entry of a key among the keys' forms (EqSame.overMapKeys: the position from
            // the end, four list instructions), and "the first of each value" is one helper for the elements and
            // for their forms (EqForm.firstOfEach, three where the plain filter had two). Put to the user with its
            // reason the same day: "Yes to all decision".
            "SqlFn\\.LIST_", 198,
            // 12→13 (disagree-9 burn 2026-08-31): staticTemporalText
            // SEE-THROUGH pattern-MATCHES the existing literal-list
            // egress (UNNEST/LIST_FILTER wrappers) to restore written
            // temporal fidelity — a structural READ of a carrier
            // idiom, not a new emission (the dedup-see-through
            // precedent above); absorbs with the family.
            // 13 -> 15 (track L, 2026-10-29, D50; the LIST_ row's note): the tagged list's root (its positions
            // unnested into rows of a tagged value) and its sort (the positions ordered by the comparable).
            // 15 -> 13 (track L's L2, 2026-10-29): the spelling carrier's sort unnests went.
            "SqlFn\\.UNNEST", 13,
            // the collect-carrier reducer (R1 recognizes it for fusion;
            // burns with R3/R4 when sources/values migrate)
            "new SqlAgg\\.Reducer\\(\"LIST\"", 0);

    @Test
    void carrierIdiomsOnlyShrink() throws IOException {
        for (var e : PINS.entrySet()) {
            int n = countAcrossPreDialectSources(Pattern.compile(e.getKey()));
            assertTrue(n <= e.getValue(),
                    "carrier purity ratchet: '" + e.getKey() + "' has " + n
                    + " pre-dialect sites (pin " + e.getValue()
                    + ") — new direct carrier emission is banned; lower to"
                    + " a semantic node and add strategy rules instead"
                    + " (CARRIER_REDESIGN.md tenet #1)");
            if (n < e.getValue()) {
                System.out.println("[carrier-ratchet] '" + e.getKey()
                        + "' shrank to " + n + " (pin " + e.getValue()
                        + ") — tighten the pin");
            }
        }
    }

    private static int countAcrossPreDialectSources(Pattern p)
            throws IOException {
        int n = 0;
        for (Path f : preDialectSources()) {
            Matcher m = p.matcher(Files.readString(f));
            while (m.find()) {
                n++;
            }
        }
        return n;
    }

    /** The layers UPSTREAM of the dialect strategy pass — where carrier
     * idioms are banned. The dialect package itself is exempt: that is
     * exactly where the idioms belong (as strategy rules). */
    private static java.util.List<Path> preDialectSources()
            throws IOException {
        String root = "core/src/main/java/com/legend";
        try (Stream<Path> s = SourceFiles.underWithMoved(root).stream()) {
            java.util.List<Path> out = s
                    .filter(f -> f.toString().endsWith(".java"))
                    .filter(f -> {
                        // '/' ALWAYS: Path.toString uses the platform
                        // separator, so on Windows every one of these
                        // contains() checks is false, the guard scans ZERO
                        // files, and its floor trips for a reason that has
                        // nothing to do with carrier purity (Windows CI,
                        // 2026-09-09). And RELATIVE to the walk root: the
                        // root is absolute, so the checkout's own directory
                        // names would otherwise reach these contains() —
                        // a checkout under .../plan/ would match every file.
                        String path = SourceFiles.relWithMoved(root, f);
                        return (path.contains("/lowering/")
                                || path.contains("/resolver/")
                                || path.contains("/plan/"))
                                && !path.contains("/sql/dialect/");
                    })
                    .toList();
            GuardCoverage.assertFloor("CarrierPurityRatchetTest",
                    out.size(), 74);
            return out;
        }
    }
}
