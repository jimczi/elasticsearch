/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.parser;

import org.antlr.v4.runtime.CharStream;
import org.antlr.v4.runtime.Lexer;
import org.antlr.v4.runtime.Token;

import java.util.ArrayDeque;
import java.util.Deque;

/**
 * Base class for hooking versioning information into the ANTLR parser.
 */
public abstract class LexerConfig extends Lexer {

    // is null when running inside the IDEA plugin
    EsqlConfig config;
    private int promqlDepth = 0;
    private int promqlBracketDepth = 0;
    /** The size of the mode stack inside each open {@code MATCH}, the innermost first. */
    private final Deque<Integer> matches = new ArrayDeque<>();
    /** Whether an expression can end at the last token, so that a word after it is not a column. */
    private boolean afterOperand = false;

    public LexerConfig() {}

    public LexerConfig(CharStream input) {
        super(input);
    }

    boolean isDevVersion() {
        return config == null || config.isDevVersion();
    }

    void setEsqlConfig(EsqlConfig config) {
        this.config = config;
    }

    // Needed by the Promql command
    void incPromqlDepth() {
        promqlDepth++;
    }

    void decPromqlDepth() {
        if (promqlDepth == 0) {
            throw new ParsingException("Invalid PromQL command, unexpected '('");
        }
        promqlDepth--;
    }

    void resetPromqlDepth() {
        if (promqlDepth != 0) {
            throw new ParsingException(
                "Invalid PromQL declaration, missing [{}] [{}] parenthesis",
                Math.absExact(promqlDepth),
                promqlDepth > 0 ? '(' : ')'
            );
        }
    }

    boolean isPromqlQuery() {
        return promqlDepth > 0;
    }

    // Needed by the PromQL lexer: like Prometheus, a colon inside brackets separates a subquery range from its step,
    // as in [5m:1m], and elsewhere may start a metric name, as in :9
    void incPromqlBracketDepth() {
        promqlBracketDepth++;
    }

    void decPromqlBracketDepth() {
        if (promqlBracketDepth > 0) {
            promqlBracketDepth--;
        }
    }

    boolean isInPromqlBrackets() {
        return promqlBracketDepth > 0;
    }

    /** The steps of a {@code MATCH} start: the mode it is in from here on, at this depth, belongs to it. */
    void enterMatch() {
        matches.push(_modeStack.size());
    }

    /** Leaving the mode of a {@code MATCH}, at the pipe or the parenthesis that ends it, ends it. */
    @Override
    public int popMode() {
        int mode = super.popMode();
        while (matches.isEmpty() == false && matches.peek() > _modeStack.size()) {
            matches.pop();
        }
        return mode;
    }

    @Override
    public void reset() {
        super.reset();
        // the constructor of the superclass may reset the lexer before this class is initialized
        if (matches != null) {
            matches.clear();
            afterOperand = false;
        }
    }

    /**
     * Ends a condition of {@code MATCH} at the {@code VIA} or {@code TO} that follows it. {@code to} may also be a
     * column, so they are only told apart here, once lexed: a predicate on the lexer rules would slow down every query with
     * an identifier that starts with {@code to}.
     */
    @Override
    public Token emit() {
        if (matches.isEmpty() == false
            && afterOperand
            && matches.peek() == _modeStack.size()
            && _type == EsqlBaseLexer.UNQUOTED_IDENTIFIER) {
            String word = getText();
            boolean via = word.equalsIgnoreCase("via");
            if (via || word.equalsIgnoreCase("to")) {
                _type = via ? EsqlBaseLexer.MATCH_VIA : EsqlBaseLexer.MATCH_TO;
                mode(EsqlBaseLexer.MATCH_PATTERN_MODE);
            }
        }
        if (_channel == Token.DEFAULT_CHANNEL) {
            afterOperand = matches.isEmpty() == false && endsOperand(_type);
        }
        return super.emit();
    }

    /** Whether an expression can end at a token of this type. */
    private static boolean endsOperand(int type) {
        return switch (type) {
            case EsqlBaseLexer.UNQUOTED_IDENTIFIER, EsqlBaseLexer.QUOTED_IDENTIFIER, EsqlBaseLexer.QUOTED_STRING,
                EsqlBaseLexer.INTEGER_LITERAL, EsqlBaseLexer.DECIMAL_LITERAL, EsqlBaseLexer.TRUE, EsqlBaseLexer.FALSE, EsqlBaseLexer.NULL,
                EsqlBaseLexer.RP, EsqlBaseLexer.CLOSING_BRACKET, EsqlBaseLexer.RIGHT_BRACES, EsqlBaseLexer.PARAM,
                EsqlBaseLexer.DOUBLE_PARAMS, EsqlBaseLexer.NAMED_OR_POSITIONAL_PARAM, EsqlBaseLexer.NAMED_OR_POSITIONAL_DOUBLE_PARAMS ->
                true;
            default -> false;
        };
    }

    /**
     * Rewinds the lexer back to the position of the token currently being matched,
     * keeping the first {@code charsToKeep} characters as part of the emitted token
     * and exposing the remaining input to the next {@link #nextToken()} call.
     *
     * <p>Used by lookahead-style lexer rules (see {@code IN_SUBQUERY_LP} and
     * {@code IN_EXPR_FALLBACK} in {@code InExpression.g4}) that match more text than
     * they want to consume — e.g. peek at {@code '(' KEYWORD WS*} but only emit
     * {@code '('}, leaving the keyword to be re-lexed in a different mode.
     *
     * <p>{@code _input.seek} alone is not enough: {@code consume()} has already
     * advanced the lexer's line and column counters for every matched character,
     * and those counters drive the columns reported in error messages for
     * subsequent tokens. This method rewinds all three (input, line, column) in
     * lockstep.
     *
     * <p>The kept prefix must not contain a newline; this is true at both current
     * call sites (the kept prefix is either empty or a single {@code '('}). If
     * that ever changes, the line counter would need to be advanced by however
     * many newlines the prefix contains.
     */
    void rewindToTokenStart(int charsToKeep) {
        _input.seek(_tokenStartCharIndex + charsToKeep);
        getInterpreter().setLine(_tokenStartLine);
        getInterpreter().setCharPositionInLine(_tokenStartCharPositionInLine + charsToKeep);
    }
}
