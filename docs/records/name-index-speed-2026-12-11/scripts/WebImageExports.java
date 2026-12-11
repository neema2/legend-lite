package planner;

import org.graalvm.webimage.api.JS;
import org.graalvm.webimage.api.JSString;
import org.graalvm.webimage.api.JSValue;

/**
 * RECORD (2026-12-11): the tab's adapter for GraalVM Web Image, after docs/build-inventory/program/evidence/webimage/
 * adapter/WebImageExports.java (2026-10-10), updated to today's TabExports. It runs the SAME TabExports methods the
 * TeaVM module exports, so both compilers compile the same Java.
 */
public final class WebImageExports {

    private WebImageExports() {
    }

    @FunctionalInterface
    public interface Call {
        JSValue call(JSValue name, JSValue a, JSValue b);
    }

    @JS(args = {"call"}, value = "globalThis.legendPlanner = (name, a, b) => call(name, a, b);")
    private static native void export(Call call);

    private static String text(JSValue v) {
        return v instanceof JSString s ? s.asString() : null;
    }

    static String dispatch(String name, String a, String b) {
        return switch (name) {
            case "modelCheckOrError" -> TabExports.modelCheckOrError(a);
            case "modelElementsOrError" -> TabExports.modelElementsOrError(a);
            case "queryParseOrError" -> TabExports.queryParseOrError(a);
            case "queryPlanOrError" -> TabExports.queryPlanOrError(a);
            case "queryTypeOrError" -> TabExports.queryTypeOrError(a);
            case "holdModelOrError" -> TabExports.holdModelOrError(a);
            case "queryPlanHeldOrError" -> TabExports.queryPlanHeldOrError(Integer.parseInt(a), b);
            case "warmModelOrError" -> TabExports.warmModelOrError(a);
            default -> throw new IllegalArgumentException("no export " + name);
        };
    }

    public static void main(String[] args) {
        export((name, a, b) -> JSString.of(dispatch(text(name), text(a), text(b))));
    }
}
