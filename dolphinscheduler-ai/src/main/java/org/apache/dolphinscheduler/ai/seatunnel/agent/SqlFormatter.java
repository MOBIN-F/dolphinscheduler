/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.dolphinscheduler.ai.seatunnel.agent;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.typesafe.config.ConfigException;
import com.typesafe.config.ConfigFactory;

/**
 * Formats the SELECT queries of a generated config for the user: one clause per line, one item of the select list
 * per line, the top-level AND / OR of the conditions on their own lines. Only the whitespace and the case of the
 * clause keywords change; the strings, the quoted identifiers, the task parameters and the parentheses are kept as
 * they are. A query which can not be read safely is not changed.
 */
public final class SqlFormatter {

    static final int MIN_LENGTH = 80;
    private static final String INDENT = "  ";
    /**
     * {@code query = "..."} on one line, the value as a HOCON quoted string
     */
    private static final Pattern QUERY =
            Pattern.compile("(?m)^([ \\t]*)query(\\s*[=:]\\s*)(\"(?:[^\"\\\\\\n]|\\\\.)*\")"
                    + "[ \\t]*,?[ \\t]*$");
    private static final Set<String> JOIN_WORDS = Set.of("LEFT", "RIGHT", "FULL", "INNER", "CROSS", "OUTER");
    private static final Set<String> CONDITION_CLAUSES = Set.of("WHERE", "HAVING", "ON");

    private enum Kind {
        WORD, QUOTED, PARAMETER, OPEN, CLOSE, COMMA, OTHER
    }

    private record Token(Kind kind, String text, boolean spaceBefore) {

        String upper() {
            return text.toUpperCase(Locale.ROOT);
        }

        boolean isWord(String word) {
            return kind == Kind.WORD && text.equalsIgnoreCase(word);
        }
    }

    private SqlFormatter() {
    }

    /**
     * @return the config with its long single-line SELECT queries formatted as multi-line strings
     */
    public static String formatQueries(String config) {
        if (config == null || !config.contains("query")) {
            return config;
        }
        Matcher matcher = QUERY.matcher(config);
        StringBuilder result = new StringBuilder();
        int last = 0;
        while (matcher.find()) {
            String sql;
            try {
                sql = ConfigFactory.parseString("q = " + matcher.group(3)).getString("q");
            } catch (ConfigException e) {
                continue;
            }
            String formatted = format(sql);
            // A multi-line string ends at the first """; the closing one is on its own line
            if (formatted.equals(sql) || formatted.contains("\"\"\"")) {
                continue;
            }
            String indent = matcher.group(1);
            StringBuilder block = new StringBuilder(indent).append("query").append(matcher.group(2)).append("\"\"\"\n");
            for (String line : formatted.split("\n")) {
                block.append(indent).append(INDENT).append(line).append("\n");
            }
            block.append(indent).append("\"\"\"");
            result.append(config, last, matcher.start()).append(block);
            last = matcher.end();
        }
        return last == 0 ? config : result.append(config.substring(last)).toString();
    }

    /**
     * @return the formatted SELECT query, the query itself when it is short, already on several lines or not read
     */
    public static String format(String sql) {
        if (sql == null) {
            return null;
        }
        String text = sql.trim();
        if (text.length() < MIN_LENGTH || text.contains("\n")
                || !text.toLowerCase(Locale.ROOT).matches("(?s)select\\b.*")) {
            return sql;
        }
        List<Token> tokens = tokenize(text);
        if (tokens == null) {
            return sql;
        }
        StringBuilder out = new StringBuilder();
        int depth = 0;
        String clause = null;
        boolean selectList = false;
        boolean between = false;
        for (int i = 0; i < tokens.size(); i++) {
            Token token = tokens.get(i);
            if (depth == 0 && token.kind() == Kind.WORD) {
                String keyword = clauseAt(tokens, i);
                if (keyword != null) {
                    int words = keyword.split(" ").length;
                    if (out.length() > 0) {
                        out.append("\n");
                    }
                    out.append(keyword);
                    clause = keyword.endsWith("JOIN") ? "JOIN" : keyword.startsWith("UNION") ? "UNION" : keyword;
                    i += words - 1;
                    selectList = clause.equals("SELECT");
                    between = false;
                    if (selectList) {
                        // DISTINCT stays with SELECT
                        if (i + 1 < tokens.size() && tokens.get(i + 1).isWord("DISTINCT")) {
                            out.append(" DISTINCT");
                            i++;
                        }
                        out.append("\n").append(INDENT);
                    } else if (!clause.equals("UNION")) {
                        out.append(" ");
                    }
                    continue;
                }
                if (CONDITION_CLAUSES.contains(clause)) {
                    if (token.isWord("BETWEEN")) {
                        between = true;
                    } else if (token.isWord("AND") && between) {
                        between = false;
                    } else if (token.isWord("AND") || token.isWord("OR")) {
                        out.append("\n").append(INDENT).append(token.upper()).append(" ");
                        continue;
                    }
                }
            }
            if (depth == 0 && token.kind() == Kind.COMMA && selectList) {
                out.append(",\n").append(INDENT);
                continue;
            }
            if (token.kind() == Kind.OPEN) {
                depth++;
            } else if (token.kind() == Kind.CLOSE) {
                depth--;
            }
            // The spacing of the query inside a clause is kept
            char end = out.length() == 0 ? '\n' : out.charAt(out.length() - 1);
            if (token.spaceBefore() && end != ' ' && end != '\n') {
                out.append(' ');
            }
            out.append(token.text());
        }
        return out.toString();
    }

    /**
     * @return the clause starting at the token in upper case, e.g. "LEFT OUTER JOIN", null when it starts none
     */
    private static String clauseAt(List<Token> tokens, int index) {
        String word = tokens.get(index).upper();
        switch (word) {
            case "SELECT":
            case "FROM":
            case "WHERE":
            case "HAVING":
            case "LIMIT":
            case "ON":
            case "JOIN":
                return word;
            case "GROUP":
            case "ORDER":
                return index + 1 < tokens.size() && tokens.get(index + 1).isWord("BY") ? word + " BY" : null;
            case "UNION":
                return index + 1 < tokens.size() && tokens.get(index + 1).isWord("ALL") ? "UNION ALL" : "UNION";
            default:
                break;
        }
        if (!JOIN_WORDS.contains(word)) {
            return null;
        }
        List<String> words = new ArrayList<>();
        for (int i = index; i < tokens.size() && tokens.get(i).kind() == Kind.WORD; i++) {
            String next = tokens.get(i).upper();
            words.add(next);
            if (next.equals("JOIN")) {
                return String.join(" ", words);
            }
            if (!JOIN_WORDS.contains(next)) {
                return null;
            }
        }
        return null;
    }

    /**
     * @return the tokens, null when the query has a comment, an unclosed string or unbalanced parentheses
     */
    private static List<Token> tokenize(String sql) {
        List<Token> tokens = new ArrayList<>();
        int depth = 0;
        int i = 0;
        boolean space = false;
        while (i < sql.length()) {
            char c = sql.charAt(i);
            if (Character.isWhitespace(c)) {
                space = true;
                i++;
                continue;
            }
            if (sql.startsWith("--", i) || sql.startsWith("/*", i)) {
                return null;
            }
            int start = i;
            Kind kind;
            if (c == '\'' || c == '"' || c == '`') {
                i++;
                while (true) {
                    if (i >= sql.length()) {
                        return null;
                    }
                    if (sql.charAt(i) == c) {
                        // '' in a string is an escaped quote
                        if (i + 1 < sql.length() && sql.charAt(i + 1) == c) {
                            i += 2;
                            continue;
                        }
                        i++;
                        break;
                    }
                    i++;
                }
                kind = Kind.QUOTED;
            } else if (sql.startsWith("${", i)) {
                int close = sql.indexOf('}', i);
                if (close < 0) {
                    return null;
                }
                i = close + 1;
                kind = Kind.PARAMETER;
            } else if (Character.isLetterOrDigit(c) || c == '_' || c == '$') {
                while (i < sql.length() && (Character.isLetterOrDigit(sql.charAt(i)) || sql.charAt(i) == '_'
                        || sql.charAt(i) == '$')) {
                    i++;
                }
                kind = Kind.WORD;
            } else {
                i++;
                kind = c == '(' ? Kind.OPEN : c == ')' ? Kind.CLOSE : c == ',' ? Kind.COMMA : Kind.OTHER;
                if (kind == Kind.OPEN) {
                    depth++;
                } else if (kind == Kind.CLOSE && --depth < 0) {
                    return null;
                }
            }
            tokens.add(new Token(kind, sql.substring(start, i), space));
            space = false;
        }
        return depth == 0 ? tokens : null;
    }
}
