package com.legend.model;

import java.util.Objects;

/**
 * A JSON model connection embedded in a {@code Runtime}'s {@code connections}
 * block. Provides inline JSON data as the source for an M2M source class.
 *
 * <p>Pure syntax (embedded form, parsed from inside a {@code #{ ... }#} island):
 * <pre>
 *   connections: [
 *     ModelStore: [
 *       json: #{
 *         JsonModelConnection {
 *           class: model::RawPerson;
 *           url: 'data:application/json,[{"firstName":"John"}]';
 *         }
 *       }#
 *     ]
 *   ];
 * </pre>
 *
 * @param className the source class (qualified name, unresolved)
 * @param url       the data URL ({@code data:} URI, {@code file:}, or {@code http:})
 */
public record JsonModelConnection(String className, String url) {
    public JsonModelConnection {
        Objects.requireNonNull(className, "className cannot be null");
        Objects.requireNonNull(url, "url cannot be null");
    }

    /** A plain name's template, {@code ${name}} (spaces about the name allowed, as FreeMarker allows them). legend-engine
     *  reads a JSON connection's URL as a FreeMarker template, all of it, a {@code data:} payload included, where the
     *  query runs ({@code StoreStreamReadingExecutionNodeContext.createUrl}). This pattern and {@link #firstNotAName}
     *  are lite's one reading of it, for its three readers: the scan of the names a query-built connection's URL reads
     *  ({@code TypedFrom.urlParameters}), their substitution ({@code resolver.JsonSourceFrame}) and a runtime element's
     *  refusal ({@code normalizer.MappingNormalizer}; the one-seam program's build 2 and its audit, 2026-12-04). */
    public static final java.util.regex.Pattern NAME = java.util.regex.Pattern.compile("\\$\\{\\s*(\\w+)\\s*\\}");

    /** The first template {@code url} holds that is not a plain name's {@link #NAME} -- a {@code ${...}} holding anything
     *  else ({@code ${a.b}}, {@code ${x!'d'}}), an unclosed {@code ${}, FreeMarker's {@code #{...}} and its {@code <#},
     *  {@code </#} and {@code <@} directives -- or null. A {@code $} that opens no {@code ${} is text, as it is to
     *  FreeMarker. */
    public static @com.legend.base.Nullable String firstNotAName(String url) {
        for (int at = url.indexOf("${"); at >= 0; at = url.indexOf("${", at + 2)) {
            int close = url.indexOf('}', at + 2);
            if (close < 0) {
                return url.substring(at);
            }
            if (!url.substring(at + 2, close).trim().matches("\\w+")) {
                return url.substring(at, close + 1);
            }
        }
        for (String directive : java.util.List.of("#{", "<#", "</#", "<@")) {
            if (url.contains(directive)) {
                return directive + "...";
            }
        }
        return null;
    }
}
