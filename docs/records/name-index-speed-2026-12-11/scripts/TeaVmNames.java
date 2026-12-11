// RECORD (2026-12-11): TeaVM's wasm-gc build of a planner with readable names (obfuscation off; otherwise as
//   //wasm:planner builds it, ADVANCED), the module the CPU profiles in results/wasm/ ran. Scratch, not built by Bazel:
//   java -cp <TeaVM tooling + this + WasmDataOffsets> com.legend.tools.teavm.TeaVmNames OUT MAIN CLASSPATH_FILE [LEVEL]
package com.legend.tools.teavm;
import java.io.File;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.teavm.tooling.ConsoleTeaVMToolLog;
import org.teavm.tooling.TeaVMTargetType;
import org.teavm.tooling.TeaVMTool;
import org.teavm.vm.TeaVMOptimizationLevel;

/** TeaVmCompile with names kept (obfuscated=false): a scratch module to profile. args: out main cpfile [O] */
public final class TeaVmNames {
    public static void main(String[] args) throws Exception {
        File out = new File(args[0]);
        List<File> cp = new ArrayList<>();
        for (String l : Files.readAllLines(Path.of(args[2]))) if (!l.isBlank()) cp.add(new File(l.strip()));
        URL[] urls = new URL[cp.size()];
        for (int i = 0; i < urls.length; i++) urls[i] = cp.get(i).toURI().toURL();
        Files.createDirectories(out.toPath());
        TeaVMTool tool = new TeaVMTool();
        try (URLClassLoader program = new URLClassLoader(urls, TeaVmNames.class.getClassLoader())) {
            tool.setLog(new ConsoleTeaVMToolLog(false));
            tool.setTargetType(TeaVMTargetType.WEBASSEMBLY_GC);
            tool.setMainClass(args[1]);
            tool.setEntryPointName("main");
            tool.setTargetDirectory(out);
            tool.setClassLoader(program);
            tool.setClassPath(cp);
            tool.setOptimizationLevel(TeaVMOptimizationLevel.valueOf(args.length > 3 ? args[3] : "ADVANCED"));
            tool.setObfuscated(Boolean.parseBoolean(System.getProperty("obf", "false")));
            tool.setIncremental(false);
            tool.setCacheDirectory(null);
            tool.setDebugInformationGenerated(false);
            tool.setSourceMapsFileGenerated(false);
            tool.generate();
        }
        Path wasm = new File(out, "classes.wasm").toPath();
        Files.write(wasm, WasmDataOffsets.fix(Files.readAllBytes(wasm)));
        try (var rt = TeaVmNames.class.getClassLoader().getResourceAsStream("org/teavm/backend/wasm/wasm-gc-module-runtime.js")) {
            Files.copy(rt, new File(out, "wasm-gc-module-runtime.js").toPath(), java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        }
    }
}
