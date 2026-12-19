package io.kestra.plugin.azure.synapse;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

final class SqlSplitter {
    private static final Set<String> TRANSACTION_WORDS = Set.of("TRAN", "TRANSACTION", "DISTRIBUTED");

    private SqlSplitter() {
    }

    static List<String> split(String sql) {
        var statements = new ArrayList<String>();
        var length = sql.length();
        var start = 0;
        var hasCode = false;
        var blockDepth = 0;
        var caseDepth = 0;
        var tryClosed = false;
        var i = 0;

        while (i < length) {
            var c = sql.charAt(i);

            if (startsLineComment(sql, i)) {
                i = endOfLineComment(sql, i);
            } else if (startsBlockComment(sql, i)) {
                i = endOfBlockComment(sql, i);
            } else if (c == '\'' || c == '"') {
                hasCode = true;
                i = endOfQuoted(sql, i, c);
            } else if (c == '[') {
                hasCode = true;
                i = endOfQuoted(sql, i, ']');
            } else if (isWordChar(c)) {
                hasCode = true;
                var end = endOfWord(sql, i);

                switch (sql.substring(i, end).toUpperCase(Locale.ROOT)) {
                    case "BEGIN" -> {
                        var next = nextWord(sql, end);
                        if (!TRANSACTION_WORDS.contains(next)) {
                            blockDepth++;
                            if (next.equals("CATCH")) {
                                tryClosed = false;
                            }
                        }
                    }
                    case "CASE" -> caseDepth++;
                    case "END" -> {
                        if (caseDepth > 0) {
                            caseDepth--;
                        } else if (blockDepth > 0) {
                            blockDepth--;
                            if (blockDepth == 0 && nextWord(sql, end).equals("TRY")) {
                                tryClosed = true;
                            }
                        }
                    }
                    default -> {
                    }
                }

                i = end;
            } else if (c == ';' && blockDepth == 0 && caseDepth == 0 && !tryClosed) {
                add(statements, sql.substring(start, i), hasCode);
                start = i + 1;
                hasCode = false;
                i++;
            } else {
                if (!Character.isWhitespace(c)) {
                    hasCode = true;
                }
                i++;
            }
        }

        add(statements, sql.substring(start), hasCode);

        return statements;
    }

    private static void add(List<String> statements, String statement, boolean hasCode) {
        var trimmed = statement.trim();
        if (hasCode && !trimmed.isEmpty()) {
            statements.add(trimmed);
        }
    }

    private static boolean startsLineComment(String sql, int i) {
        return sql.startsWith("--", i);
    }

    private static boolean startsBlockComment(String sql, int i) {
        return sql.startsWith("/*", i);
    }

    private static int endOfLineComment(String sql, int i) {
        var end = sql.indexOf('\n', i);
        return end == -1 ? sql.length() : end + 1;
    }

    private static int endOfBlockComment(String sql, int i) {
        var depth = 1;
        var j = i + 2;

        while (j < sql.length()) {
            if (sql.startsWith("/*", j)) {
                depth++;
                j += 2;
            } else if (sql.startsWith("*/", j)) {
                depth--;
                j += 2;
                if (depth == 0) {
                    return j;
                }
            } else {
                j++;
            }
        }

        return sql.length();
    }

    private static int endOfQuoted(String sql, int i, char closer) {
        var j = i + 1;

        while (j < sql.length()) {
            if (sql.charAt(j) == closer) {
                if (j + 1 < sql.length() && sql.charAt(j + 1) == closer) {
                    j += 2;
                } else {
                    return j + 1;
                }
            } else {
                j++;
            }
        }

        return sql.length();
    }

    private static int endOfWord(String sql, int i) {
        var j = i;
        while (j < sql.length() && isWordChar(sql.charAt(j))) {
            j++;
        }
        return j;
    }

    private static String nextWord(String sql, int from) {
        var j = from;

        while (j < sql.length()) {
            if (Character.isWhitespace(sql.charAt(j))) {
                j++;
            } else if (startsLineComment(sql, j)) {
                j = endOfLineComment(sql, j);
            } else if (startsBlockComment(sql, j)) {
                j = endOfBlockComment(sql, j);
            } else {
                break;
            }
        }

        return sql.substring(j, endOfWord(sql, j)).toUpperCase(Locale.ROOT);
    }

    private static boolean isWordChar(char c) {
        return Character.isLetterOrDigit(c) || c == '_' || c == '@' || c == '#' || c == '$';
    }
}