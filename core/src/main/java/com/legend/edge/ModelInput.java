package com.legend.edge;

import com.legend.json.Json;
import com.legend.protocol.ModelReader;
import com.legend.protocol.Protocol;
import com.legend.server.LiteV1Api;

import java.util.List;
import java.util.Objects;

/**
 * A request's model context, as legend-engine's compile, type and plan routes take one (docs/PROTOCOL_PROGRAM_2026_10_05.md
 * leg 8, step 3): a {@code PureModelContextText} ({@code {"_type":"text","code":...}}), compiled from its text, or a
 * {@code PureModelContextData} ({@code {"_type":"data","elements":[...]}}, as upstream Studio, an SDLC or Depot sends
 * one), read into the protocol records ({@link ModelReader}) and compiled from them through the one door
 * ({@code ModelFromProtocol}) -- never printed and parsed again. A context of another kind (a pointer the engine loads
 * from an SDLC) is refused by name.
 *
 * <p>AT THE EDGE (the edge audit's J40.ModelInput, ruled MOVE by the orchestrator, 2026-11-18): legend-engine's request
 * shape, read only by legend-engine's routes ({@code PureV1Routes}, {@code TestDataRoutes}, {@code EngineGrammar}) since
 * lite API v1's server binding (a7fedfc878) took a model as lite's text; until then {@code com.legend.server.ModelInput}.
 * Moved unchanged.
 */
public sealed interface ModelInput {

    /** A {@code PureModelContextText}: the model's code. */
    record Text(String code) implements ModelInput {
        public Text {
            Objects.requireNonNull(code, "code");
        }

        @Override
        public com.legend.compiler.element.ModelContext compile() {
            inEnginesGrammar();
            return com.legend.Compiler.compileModel(code);
        }

        @Override
        public <T> T with(LiteV1Api.Models models, java.util.function.Function<com.legend.compiler.element.ModelContext, T> use) {
            inEnginesGrammar();
            return models.with(code, use);
        }

        @Override
        public List<RuntimeException> compileFailures() {
            try {
                inEnginesGrammar();
            } catch (com.legend.error.LegendCompileException e) {
                return List.of(e);
            }
            return com.legend.Compiler.compileFailures(code, com.legend.compiler.spec.edition.Edition.ENGINE);
        }

        /** F02 (the one-edition census's finding, 2026-12-02; the user's "8 okay", measured first): a model's text given
         *  to legend-engine's door is legend-engine's code, read in its grammar -- a lite extension (a SQLite connection,
         *  an inline association, a mapping written as a function) refused with legend-engine's own words, as
         *  legend-engine refuses it. Its grammar is lite's less its declared extensions, so text it accepts is the
         *  model lite's grammar reads: the model is then compiled (or held) as any text is. */
        private void inEnginesGrammar() {
            com.legend.door.Parse.engineRecords(code);
        }
    }

    /** A {@code PureModelContextData}: the model's records, as read from its JSON. */
    record Data(Protocol.PureModelContextData model) implements ModelInput {
        public Data {
            Objects.requireNonNull(model, "model");
        }

        @Override
        public com.legend.compiler.element.ModelContext compile() {
            return com.legend.Compiler.compileModel(model);
        }

        @Override
        public <T> T with(LiteV1Api.Models models, java.util.function.Function<com.legend.compiler.element.ModelContext, T> use) {
            // records hold no text to name a held model by: compiled for this use
            return use.apply(compile());
        }

        @Override
        public List<RuntimeException> compileFailures() {
            return com.legend.Compiler.compileFailures(model, com.legend.compiler.spec.edition.Edition.ENGINE);
        }
    }

    /** The model compiled: its elements, a body only when asked (as {@code Compiler.compileModel}). */
    com.legend.compiler.element.ModelContext compile();

    /** {@code use} of the model compiled -- a text's by {@code models} (a host's held model for that text, when it holds
     *  one), a JSON model's for this use alone. */
    <T> T with(LiteV1Api.Models models, java.util.function.Function<com.legend.compiler.element.ModelContext, T> use);

    /** The model compiled whole, every body included, in legend-engine's edition: its errors themselves ({@code
     *  Compiler.compileFailures}), which the route words (legend-engine's sentence, {@code PureMessages.compile}; D1.6;
     *  the words a door's since the one-edition program's L7, C38, 2026-12-03). */
    List<RuntimeException> compileFailures();

    /** A request's {@code model}: text or data; any other context is refused, naming it. */
    static ModelInput of(Json.Obj model) {
        String type = model.getStringOr("_type", "");
        if ("text".equals(type)) {
            return new Text(model.getString("code"));
        }
        if ("data".equals(type)) {
            return new Data(ModelReader.read(model));
        }
        throw new IllegalArgumentException("a model of _type '" + type + "': legend-lite reads "
                + "PureModelContextText ({\"_type\":\"text\",\"code\":...}) and PureModelContextData "
                + "({\"_type\":\"data\",\"elements\":[...]})");
    }
}
