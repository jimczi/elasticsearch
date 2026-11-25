/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
lexer grammar Graph;

//
// GRAPH source command: declares nodes and edges over ES|QL sources.
// MATCH processing command: walks a graph, MATCH [graph] [mode] FROM type … VIA type … TO type ….
//
DEV_GRAPH : 'graph' {EsqlCapabilities.Cap.GRAPH_MATCH.isEnabled()}? -> pushMode(GRAPH_MODE);
DEV_MATCH : 'match' {EsqlCapabilities.Cap.GRAPH_MATCH.isEnabled()}? -> pushMode(MATCH_MODE);

mode GRAPH_MODE;
GRAPH_PIPE : PIPE -> type(PIPE), popMode;
// closes GRAPH as a subquery source, as FROM_RP closes FROM
GRAPH_RP : RP -> type(RP), popMode, popMode;
// a source subquery: enter DEFAULT_MODE, its closing RP pops back here
GRAPH_LP : LP -> type(LP), pushMode(DEFAULT_MODE);

GRAPH_NODE : 'node';
GRAPH_EDGE : 'edge';
GRAPH_TIME : 'time';
GRAPH_KEY : KEY -> type(KEY);
GRAPH_ON : ON -> type(ON);
GRAPH_ARROW : ARROW -> type(ARROW);
GRAPH_DOT : DOT -> type(DOT);
GRAPH_COMMA : COMMA -> type(COMMA);
GRAPH_UNQUOTED_IDENTIFIER : UNQUOTED_IDENTIFIER -> type(UNQUOTED_IDENTIFIER);
GRAPH_QUOTED_IDENTIFIER : QUOTED_IDENTIFIER -> type(QUOTED_IDENTIFIER);

GRAPH_LINE_COMMENT : LINE_COMMENT -> channel(HIDDEN);
GRAPH_MULTILINE_COMMENT : MULTILINE_COMMENT -> channel(HIDDEN);
GRAPH_WS : WS -> channel(HIDDEN);

// Between MATCH and its FROM: the graph to walk, a name or a subquery, and which routes come back.
mode MATCH_MODE;
MATCH_PIPE : PIPE -> type(PIPE), popMode;
MATCH_RP : RP -> type(RP), popMode, popMode;

// opens the subquery of a graph: `MATCH (FROM g) FROM …` is the same as `MATCH g FROM …`
MATCH_SUBQUERY_LP
    : '(' (WS | LINE_COMMENT | MULTILINE_COMMENT)*
      ('from' | 'graph') (WS | LINE_COMMENT | MULTILINE_COMMENT)
      { this.rewindToTokenStart(1); }
      -> type(LP), pushMode(DEFAULT_MODE)
    ;
// opens the cost of MIN and MAX
MATCH_LP : LP -> type(LP), pushMode(EXPRESSION_MODE), pushMode(EXPRESSION_MODE);

MATCH_ANY : 'any';
MATCH_SHORTEST : 'shortest';
MATCH_ALL : 'all';
MATCH_MIN : 'min';
MATCH_MAX : 'max';
MATCH_FROM : 'from' { this.enterMatch(); } -> mode(MATCH_PATTERN_MODE);

MATCH_UNQUOTED_SOURCE : UNQUOTED_SOURCE -> type(UNQUOTED_SOURCE);
MATCH_QUOTED_SOURCE : QUOTED_STRING -> type(QUOTED_STRING);

MATCH_LINE_COMMENT : LINE_COMMENT -> channel(HIDDEN);
MATCH_MULTILINE_COMMENT : MULTILINE_COMMENT -> channel(HIDDEN);
MATCH_WS : WS -> channel(HIDDEN);

// The steps of MATCH, outside of its conditions. A condition is lexed in EXPRESSION_MODE, where VIA and TO end it: LexerConfig
// turns those two identifiers into the tokens below, and returns here. They only end the condition outside of its parentheses,
// so a column with one of these names needs backquotes there.
mode MATCH_PATTERN_MODE;
MATCH_PATTERN_PIPE : PIPE -> type(PIPE), popMode;
MATCH_PATTERN_RP : RP -> type(RP), popMode, popMode;

MATCH_VIA : 'via';
MATCH_TO : 'to';
MATCH_OUTGOING : 'outgoing';
MATCH_INCOMING : 'incoming';
MATCH_BOTH : 'both';
MATCH_HOPS : 'hops';
MATCH_HOPS_LP : LP -> type(LP), pushMode(MATCH_HOPS_MODE);

MATCH_AS : AS -> type(AS);
MATCH_ON : ON -> type(ON);
MATCH_BY : BY -> type(BY);
MATCH_WHERE : WHERE -> type(WHERE), mode(EXPRESSION_MODE);
MATCH_WITH : WITH -> type(WITH), mode(EXPRESSION_MODE);
MATCH_COMMA : COMMA -> type(COMMA);
MATCH_DOT : DOT -> type(DOT);
MATCH_UNQUOTED_IDENTIFIER : UNQUOTED_IDENTIFIER -> type(UNQUOTED_IDENTIFIER);
MATCH_QUOTED_IDENTIFIER : QUOTED_IDENTIFIER -> type(QUOTED_IDENTIFIER);

MATCH_PATTERN_LINE_COMMENT : LINE_COMMENT -> channel(HIDDEN);
MATCH_PATTERN_MULTILINE_COMMENT : MULTILINE_COMMENT -> channel(HIDDEN);
MATCH_PATTERN_WS : WS -> channel(HIDDEN);

// HOPS(1, 3)
mode MATCH_HOPS_MODE;
MATCH_HOPS_RP : RP -> type(RP), popMode;
MATCH_HOPS_COMMA : COMMA -> type(COMMA);
MATCH_HOPS_INTEGER : INTEGER_LITERAL -> type(INTEGER_LITERAL);

MATCH_HOPS_LINE_COMMENT : LINE_COMMENT -> channel(HIDDEN);
MATCH_HOPS_MULTILINE_COMMENT : MULTILINE_COMMENT -> channel(HIDDEN);
MATCH_HOPS_WS : WS -> channel(HIDDEN);
