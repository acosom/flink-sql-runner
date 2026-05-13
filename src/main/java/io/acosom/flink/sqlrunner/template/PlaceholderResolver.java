/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.acosom.flink.sqlrunner.template;

import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Resolves {@code @@VARIABLE@@} placeholders in a SQL script by substituting
 * the corresponding environment variable value. Single quotes inside the value
 * are doubled so the result is safe to embed inside a SQL string literal.
 *
 * <p>Placeholder names accept ASCII letters, underscores and hyphens.
 * Unknown placeholders are left untouched (a warning is the caller's
 * responsibility).</p>
 */
public final class PlaceholderResolver {

    private static final Pattern PLACEHOLDER = Pattern.compile("@@([a-zA-Z_-]+)@@");

    private PlaceholderResolver() {
    }

    /**
     * Resolves placeholders against the process environment.
     */
    public static String resolve(String input) {
        return resolve(input, System.getenv());
    }

    /**
     * Resolves placeholders against an explicit map. Useful for testing where
     * the JVM's environment is not under your control.
     */
    public static String resolve(String input, Map<String, String> bindings) {
        Matcher matcher = PLACEHOLDER.matcher(input);
        StringBuilder out = new StringBuilder();

        while (matcher.find()) {
            String name = matcher.group(1);
            String value = bindings.get(name);
            if (value == null) {
                continue;
            }
            String quoted = Matcher.quoteReplacement(value.replace("'", "''"));
            matcher.appendReplacement(out, quoted);
        }
        matcher.appendTail(out);
        return out.toString();
    }
}
