package io.acosom.flink.sqlrunner.template;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class PlaceholderResolverTest {

    @Test
    void resolvesASinglePlaceholderFromBindings() {
        String result = PlaceholderResolver.resolve(
                "host = '@@KAFKA@@'",
                Map.of("KAFKA", "localhost:9092"));

        assertThat(result).isEqualTo("host = 'localhost:9092'");
    }

    @Test
    void resolvesMultiplePlaceholders() {
        String result = PlaceholderResolver.resolve(
                "@@A@@ then @@B@@",
                Map.of("A", "left", "B", "right"));

        assertThat(result).isEqualTo("left then right");
    }

    @Test
    void leavesUnknownPlaceholdersInPlace() {
        String result = PlaceholderResolver.resolve(
                "url = '@@MISSING@@'",
                Map.of());

        assertThat(result).isEqualTo("url = '@@MISSING@@'");
    }

    @Test
    void escapesEmbeddedSingleQuotesForSqlSafety() {
        String result = PlaceholderResolver.resolve(
                "name = '@@USER@@'",
                Map.of("USER", "O'Brien"));

        assertThat(result).isEqualTo("name = 'O''Brien'");
    }

    @Test
    void acceptsUnderscoresAndHyphensInPlaceholderNames() {
        String result = PlaceholderResolver.resolve(
                "@@FOO_BAR@@-@@A-B@@",
                Map.of("FOO_BAR", "x", "A-B", "y"));

        assertThat(result).isEqualTo("x-y");
    }

    @Test
    void doesNotMatchPlaceholdersWithDigitsOnly() {
        String result = PlaceholderResolver.resolve(
                "@@123@@",
                Map.of("123", "ignored"));

        assertThat(result).isEqualTo("@@123@@");
    }

    @Test
    void doesNotTreatBackslashesOrDollarsInValueAsRegexEscape() {
        String result = PlaceholderResolver.resolve(
                "@@WIN@@",
                Map.of("WIN", "C:\\path\\$file"));

        assertThat(result).isEqualTo("C:\\path\\$file");
    }

    @Test
    void returnsInputUnchangedWhenNoPlaceholders() {
        String result = PlaceholderResolver.resolve("plain text", Map.of("X", "y"));

        assertThat(result).isEqualTo("plain text");
    }
}
