/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * This file is an adaptation of Presto's presto-parser/src/main/antlr4/com/facebook/presto/sql/parser/SqlBase.g4 grammar.
 */

lexer grammar SqlBaseLexer;

tokens {
  // A `?` that directly follows a name while optional references are enabled. Set by the action
  // of QUESTION, see `isOptionalReferenceMarker`.
  QUESTION_WITH_OPTIONAL_REFERENCES
}

@header {
import java.util.ArrayDeque;
import java.util.Deque;
}

@members {
  /**
   * When true, parser should throw ParseException for unclosed bracketed comment.
   */
  public boolean has_unclosed_bracketed_comment = false;

  /**
   * Verify whether current token is a valid decimal token (which contains dot).
   * Returns true if the character that follows the token is not a digit or letter or underscore.
   *
   * For example:
   * For char stream "2.3", "2." is not a valid decimal token, because it is followed by digit '3'.
   * For char stream "2.3_", "2.3" is not a valid decimal token, because it is followed by '_'.
   * For char stream "2.3W", "2.3" is not a valid decimal token, because it is followed by 'W'.
   * For char stream "12.0D 34.E2+0.12 "  12.0D is a valid decimal token because it is followed
   * by a space. 34.E2 is a valid decimal token because it is followed by symbol '+'
   * which is not a digit or letter or underscore.
   */
  public boolean isValidDecimal() {
    int nextChar = _input.LA(1);
    if (nextChar >= 'A' && nextChar <= 'Z' || nextChar >= '0' && nextChar <= '9' ||
      nextChar == '_') {
      return false;
    } else {
      return true;
    }
  }

  /**
   * Called after a top-level '/*' opener to distinguish hints from bracketed comments.
   * Nested comment openers are handled by NESTED_BRACKETED_COMMENT.
   *
   * Returns true if the next character is '+'.
   */
  public boolean isHint() {
    return _input.LA(1) == '+';
  }

  /**
   * This method will be called when the character stream ends and try to find out the
   * unclosed bracketed comment.
   * If the method be called, it means the end of the entire character stream match,
   * and we set the flag and fail later.
   */
  public void markUnclosedComment() {
    has_unclosed_bracketed_comment = true;
  }

  /**
   * This field stores the tags which are used to detect the end of a dollar quoted string literal.
   */
  private final Deque<String> tags = new ArrayDeque<String>();

  /**
   * When greater than zero, it's in the middle of parsing ARRAY/MAP/STRUCT type.
   */
  public int complex_type_level_counter = 0;

  /**
   * Increase the counter by one when hits KEYWORD 'ARRAY', 'MAP', 'STRUCT'.
   */
  public void incComplexTypeLevelCounter() {
    complex_type_level_counter++;
  }

  /**
   * Runs for each '<' token and counts it as opening an OBJECT type parameter list when the
   * previous token on the default channel is OBJECT. `OBJECT<>`, whose '<>' is one token, and
   * OBJECT followed by '<=', '<=>' or '<<' are never counted.
   *
   * OBJECT is also an identifier, and the lexer cannot tell a type parameter list from a
   * comparison: while `object_type_enabled` is true, `object < 1` increases the counter as well.
   * Only a '>' token decreases it, and a '>' that closes a type undoes only the increase of that
   * type. So a later '>>' or '>>>' in the same text, with no '>' comparison in between, becomes
   * separate '>' tokens instead of a shift operator, and the statement fails to parse.
   */
  public void incComplexTypeLevelCounterIfObjectTypeParameters() {
    if (object_type_enabled && lastDefaultChannelTokenType == OBJECT) {
      incComplexTypeLevelCounter();
    }
  }

  /**
   * Decrease the counter by one when hits close tag '>' && the counter greater than zero
   * which means we are in the middle of complex type parsing. Otherwise, it's a dangling
   * GT token and we do nothing.
   */
  public void decComplexTypeLevelCounter() {
    if (complex_type_level_counter > 0) complex_type_level_counter--;
  }

  /**
   * If the counter is zero, it's a shift right operator. It can be closing tags of an complex
   * type definition, such as MAP<INT, ARRAY<INT>>.
   */
  public boolean isShiftRightOperator() {
    return complex_type_level_counter == 0 ? true : false;
  }

  /**
   * When true, optional references (`x?`) are enabled: a `?` that directly follows a name is a
   * QUESTION_WITH_OPTIONAL_REFERENCES token, see `isOptionalReferenceMarker`.
   */
  public boolean optional_references_enabled = false;

  /**
   * When true, a double-quoted string is an identifier, so a `?` that directly follows it is a
   * QUESTION_WITH_OPTIONAL_REFERENCES token while optional references are enabled.
   */
  public boolean double_quoted_identifiers = false;

  /**
   * When true, OBJECT<...> type syntax is enabled and a '<' that follows OBJECT increases
   * `complex_type_level_counter`, see `incComplexTypeLevelCounterIfObjectTypeParameters`.
   */
  public boolean object_type_enabled = false;

  /**
   * The keywords after which a `?` stays a positional parameter marker, see
   * `isOptionalReferenceMarker`. A positional parameter marker can follow each of them, and a `?`
   * directly after it could also mark an optional reference to a column with its name, which the
   * grammar would prefer. They start a part of a statement that can follow a word that is also a
   * column, or start one where a column can be:
   *   - the set quantifiers: `first(DISTINCT?)`, `last(ALL?)`;
   *   - a subquery: `c IN (SELECT?)`, `c IN (VALUES?)`;
   *   - the source of EXTRACT, which a function call with a set quantifier also matches:
   *     `EXTRACT(ALL FROM?)`;
   *   - the branches of CASE, after a column named `when` or `not`: `CASE WHEN WHEN? THEN? END`,
   *     `CASE WHEN WHEN THEN THEN? END`, `CASE WHEN a THEN NOT ELSE? END`;
   *   - the binary operators and the clauses that can follow a column named `not`: `NOT AND?`,
   *     `NOT LIKE?`, `WHERE NOT HAVING?`, `ON NOT WHERE?`, `EXECUTE IMMEDIATE NOT USING?`.
   * `OptionalReferencesParserSuite` has a statement for each of them.
   */
  public static final java.util.Set<Integer> KEYWORDS_BEFORE_PARAMETER_MARKERS = java.util.Set.of(
    ALL, AND, BETWEEN, DISTINCT, DIV, ELSE, FROM, HAVING, ILIKE, LIKE, LIMIT, OFFSET, OR, QUALIFY,
    RLIKE, SELECT, THEN, USING, VALUES, WHEN, WHERE);

  /** The type and the stop index of the last emitted token, on any channel. */
  private int previousTokenType = Token.INVALID_TYPE;
  private int previousTokenStopIndex = -2;

  /** The types of the last and of the second to last emitted token on the default channel. */
  private int lastDefaultChannelTokenType = Token.INVALID_TYPE;
  private int secondToLastDefaultChannelTokenType = Token.INVALID_TYPE;

  @Override
  public Token emit() {
    Token token = super.emit();
    previousTokenType = token.getType();
    previousTokenStopIndex = token.getStopIndex();
    if (token.getChannel() == Token.DEFAULT_CHANNEL) {
      secondToLastDefaultChannelTokenType = lastDefaultChannelTokenType;
      lastDefaultChannelTokenType = token.getType();
    }
    return token;
  }

  @Override
  public void reset() {
    super.reset();
    previousTokenType = Token.INVALID_TYPE;
    previousTokenStopIndex = -2;
    lastDefaultChannelTokenType = Token.INVALID_TYPE;
    secondToLastDefaultChannelTokenType = Token.INVALID_TYPE;
  }

  /**
   * Returns true if the current token, a `?`, directly follows a name, without whitespace or a
   * comment in between, while optional references are enabled. Such a `?` is a
   * QUESTION_WITH_OPTIONAL_REFERENCES token. Where the grammar reads a reference before it, it
   * marks the name as optional, as in `x?`, `s.f?`, `:p?` and `IDENTIFIER(e)?`. Elsewhere, as in
   * `CASE?`, it is a positional parameter marker. Any other `?` is a QUESTION token, a positional
   * parameter marker as it is without optional references, so `x ?` is not an optional reference.
   *
   * A name is an identifier, a double-quoted identifier if they are enabled, a `)`, which can
   * close an IDENTIFIER clause, or a keyword, which can be a non-reserved identifier. A `?`
   * directly after a keyword can be read both ways where a positional parameter marker can follow
   * the keyword and a column can have its name. Mostly the grammar prefers the keyword, so that
   * `SELECT DISTINCT?` and `trim(BOTH? FROM s)` keep a positional parameter marker. For the
   * keywords of `KEYWORDS_BEFORE_PARAMETER_MARKERS` it would prefer the reference, so they are a
   * name only after a `.` or a `:`, as the name of a field (`s.distinct?`) or of a named parameter
   * marker (`:distinct?`). Either way, a column with the name of a keyword is quoted to be
   * optional: `` `distinct`? ``.
   *
   * The lexer decides this as it creates the token, so that the main parser and the parameter
   * substitution see the same tokens, and so that the state that the parser changes in the lexer
   * as it goes (see `complex_type_level_counter`) is taken into account. It is called in the
   * action of QUESTION, once the `?` is matched, where `_input` is already past the `?`, so it
   * must not read `_input`. It reads only the fields that `emit` sets from the previous tokens
   * (which the lexer created with that state), `_tokenStartCharIndex` and the settings.
   */
  public boolean isOptionalReferenceMarker() {
    if (!optional_references_enabled || previousTokenStopIndex + 1 != _tokenStartCharIndex) {
      return false;
    }
    switch (previousTokenType) {
      case IDENTIFIER:
      case BACKQUOTED_IDENTIFIER:
      case RIGHT_PAREN:
        return true;
      case DOUBLEQUOTED_STRING:
        return double_quoted_identifiers;
      default:
        // The keywords are the tokens from ABSENT to ZONE, see the NOTE before the keywords.
        if (previousTokenType < ABSENT || previousTokenType > ZONE) {
          return false;
        }
        return !KEYWORDS_BEFORE_PARAMETER_MARKERS.contains(previousTokenType) ||
          secondToLastDefaultChannelTokenType == DOT ||
          secondToLastDefaultChannelTokenType == COLON;
    }
  }
}

SEMICOLON: ';';

LEFT_PAREN: '(';
RIGHT_PAREN: ')';
COMMA: ',';
DOT: '.';
LEFT_BRACKET: '[';
RIGHT_BRACKET: ']';
BANG: '!';

// NOTE: If you add a new token in the list below, you should update the list of keywords
// and reserved tag in `docs/sql-ref-ansi-compliance.md#sql-keywords`, and
// modify `ParserUtils.toExprAlias()` and `isOptionalReferenceMarker()` above, which assume all
// keywords are between `ABSENT` and `ZONE`.

//============================
// Start of the keywords list
//============================
//--SPARK-KEYWORD-LIST-START
ABSENT: 'ABSENT';
ADD: 'ADD';
AFTER: 'AFTER';
AGGREGATE: 'AGGREGATE';
ALIGN: 'ALIGN';
ALL: 'ALL';
ALTER: 'ALTER';
ALWAYS: 'ALWAYS';
ANALYZE: 'ANALYZE';
AND: 'AND';
ANTI: 'ANTI';
ANY: 'ANY';
ANY_VALUE: 'ANY_VALUE';
APPLY: 'APPLY';
APPROX: 'APPROX';
ARCHIVE: 'ARCHIVE';
ARRAY: 'ARRAY' {incComplexTypeLevelCounter();};
AS: 'AS';
ASOF: 'ASOF';
ASC: 'ASC';
ASENSITIVE: 'ASENSITIVE';
AT: 'AT';
ATOMIC: 'ATOMIC';
AUTHORIZATION: 'AUTHORIZATION';
AUTO: 'AUTO';
BACKWARD: 'BACKWARD';
BEGIN: 'BEGIN';
BERNOULLI: 'BERNOULLI';
BETWEEN: 'BETWEEN';
BFILL: 'BFILL';
BIGINT: 'BIGINT';
BIN: 'BIN';
BIN_DISTRIBUTE_RATIO: 'BIN_DISTRIBUTE_RATIO';
BIN_END: 'BIN_END';
BIN_START: 'BIN_START';
BINARY: 'BINARY';
BINDING: 'BINDING';
BOOLEAN: 'BOOLEAN';
BOTH: 'BOTH';
BUCKET: 'BUCKET';
BUCKETS: 'BUCKETS';
BY: 'BY';
BYTE: 'BYTE';
CACHE: 'CACHE';
CALL: 'CALL';
CALLED: 'CALLED';
CASCADE: 'CASCADE';
CASE: 'CASE';
CAST: 'CAST';
CATALOG: 'CATALOG';
CATALOGS: 'CATALOGS';
CDC: 'CDC';
CHANGE: 'CHANGE';
CHANGES: 'CHANGES';
CHAR: 'CHAR';
CHARACTER: 'CHARACTER';
CHECK: 'CHECK';
CLEAR: 'CLEAR';
CLOSE: 'CLOSE';
CLUSTER: 'CLUSTER';
CLUSTERED: 'CLUSTERED';
CODEGEN: 'CODEGEN';
COLLATE: 'COLLATE';
COLLATION: 'COLLATION';
COLLATIONS: 'COLLATIONS';
COLLECTION: 'COLLECTION';
COLUMN: 'COLUMN';
COLUMNS: 'COLUMNS';
COMMENT: 'COMMENT';
COMMIT: 'COMMIT';
COMPACT: 'COMPACT';
COMPACTIONS: 'COMPACTIONS';
COMPENSATION: 'COMPENSATION';
COMPUTE: 'COMPUTE';
CONCATENATE: 'CONCATENATE';
CONDITION: 'CONDITION';
CONDITIONAL: 'CONDITIONAL';
CONSTANT: 'CONSTANT';
CONSTRAINT: 'CONSTRAINT';
CONTAINS: 'CONTAINS';
CONTINUE: 'CONTINUE';
COST: 'COST';
CREATE: 'CREATE';
CROSS: 'CROSS';
CUBE: 'CUBE';
CURRENT: 'CURRENT';
CURRENT_DATABASE: 'CURRENT_DATABASE';
CURRENT_DATE: 'CURRENT_DATE';
CURRENT_PATH: 'CURRENT_PATH';
CURRENT_SCHEMA: 'CURRENT_SCHEMA';
CURRENT_TIME: 'CURRENT_TIME';
CURRENT_TIMESTAMP: 'CURRENT_TIMESTAMP';
CURRENT_USER: 'CURRENT_USER';
CURSOR: 'CURSOR';
DAY: 'DAY';
DAYS: 'DAYS';
DAYOFYEAR: 'DAYOFYEAR';
DATA: 'DATA';
DATE: 'DATE';
DATABASE: 'DATABASE';
DATABASES: 'DATABASES';
DATEADD: 'DATEADD';
DATE_ADD: 'DATE_ADD';
DATEDIFF: 'DATEDIFF';
DATE_DIFF: 'DATE_DIFF';
DBPROPERTIES: 'DBPROPERTIES';
DEC: 'DEC';
DECIMAL: 'DECIMAL';
DECLARE: 'DECLARE';
DEFAULT: 'DEFAULT';
DEFAULT_PATH: 'DEFAULT_PATH';
DEFINED: 'DEFINED';
DEFINER: 'DEFINER';
DELAY: 'DELAY';
DELETE: 'DELETE';
DELIMITED: 'DELIMITED';
DESC: 'DESC';
DESCRIBE: 'DESCRIBE';
DETERMINISTIC: 'DETERMINISTIC';
DFS: 'DFS';
DIRECTORIES: 'DIRECTORIES';
DIRECTORY: 'DIRECTORY';
DISTANCE: 'DISTANCE';
DISTINCT: 'DISTINCT';
DISTRIBUTE: 'DISTRIBUTE';
DISTRIBUTED: 'DISTRIBUTED';
DIV: 'DIV';
DO: 'DO';
DOUBLE: 'DOUBLE';
DROP: 'DROP';
ELSE: 'ELSE';
ELSEIF: 'ELSEIF';
EMPTY: 'EMPTY';
END: 'END';
ENFORCED: 'ENFORCED';
ERROR: 'ERROR';
ESCAPE: 'ESCAPE';
ESCAPED: 'ESCAPED';
EVAL: 'EVAL';
EVOLUTION: 'EVOLUTION';
EXACT: 'EXACT';
EXCEPT: 'EXCEPT';
EXCHANGE: 'EXCHANGE';
EXCLUDE: 'EXCLUDE';
EXCLUSIVE: 'EXCLUSIVE';
EXISTS: 'EXISTS';
EXIT: 'EXIT';
EXPLAIN: 'EXPLAIN';
EXPORT: 'EXPORT';
EXTEND: 'EXTEND';
EXTENDED: 'EXTENDED';
EXTERNAL: 'EXTERNAL';
EXTRACT: 'EXTRACT';
FALSE: 'FALSE';
FETCH: 'FETCH';
FFILL: 'FFILL';
FIELDS: 'FIELDS';
FILE: 'FILE';
FILL: 'FILL';
FILTER: 'FILTER';
FILEFORMAT: 'FILEFORMAT';
FIRST: 'FIRST';
FLOAT: 'FLOAT';
FLOW: 'FLOW';
FOLLOWING: 'FOLLOWING';
FOR: 'FOR';
FOREIGN: 'FOREIGN';
FORMAT: 'FORMAT';
FORMATTED: 'FORMATTED';
FORWARD: 'FORWARD';
FOUND: 'FOUND';
FROM: 'FROM';
FULL: 'FULL';
FUNCTION: 'FUNCTION';
FUNCTIONS: 'FUNCTIONS';
GAP: 'GAP';
GENERATED: 'GENERATED';
GEOGRAPHY: 'GEOGRAPHY';
GEOMETRY: 'GEOMETRY';
GLOBAL: 'GLOBAL';
GRANT: 'GRANT';
GROUP: 'GROUP';
GROUPING: 'GROUPING';
GROUPS: 'GROUPS';
HANDLER: 'HANDLER';
HAVING: 'HAVING';
BINARY_HEX: 'X';
HISTORY: 'HISTORY';
HOUR: 'HOUR';
HOURS: 'HOURS';
IDENTIFIER_KW: 'IDENTIFIER';
IDENTIFIED: 'IDENTIFIED';
IDENTITY: 'IDENTITY';
IF: 'IF';
IGNORE: 'IGNORE';
IMMEDIATE: 'IMMEDIATE';
IMPORT: 'IMPORT';
IN: 'IN';
INCLUDE: 'INCLUDE';
INCLUSIVE: 'INCLUSIVE';
INCREMENT: 'INCREMENT';
INDEX: 'INDEX';
INDEXES: 'INDEXES';
INNER: 'INNER';
INOUT: 'INOUT';
INPATH: 'INPATH';
INPUT: 'INPUT';
INPUTFORMAT: 'INPUTFORMAT';
INSERT: 'INSERT';
INSENSITIVE: 'INSENSITIVE';
INTERSECT: 'INTERSECT';
INTERVAL: 'INTERVAL';
INT: 'INT';
INTEGER: 'INTEGER';
INTO: 'INTO';
INVOKER: 'INVOKER';
IS: 'IS';
IS_GENERATED: 'IS_GENERATED';
ITEMS: 'ITEMS';
ITERATE: 'ITERATE';
JOIN: 'JOIN';
JSON: 'JSON';
JSON_ARRAY: 'JSON_ARRAY';
JSON_EXISTS: 'JSON_EXISTS';
JSON_OBJECT: 'JSON_OBJECT';
JSON_QUERY: 'JSON_QUERY';
JSON_TABLE: 'JSON_TABLE';
JSON_VALUE: 'JSON_VALUE';
KEEP: 'KEEP';
KEY: 'KEY';
KEYS: 'KEYS';
LANGUAGE: 'LANGUAGE';
LAST: 'LAST';
LATERAL: 'LATERAL';
LAZY: 'LAZY';
LEADING: 'LEADING';
LEAVE: 'LEAVE';
LEFT: 'LEFT';
LEVEL: 'LEVEL';
LIKE: 'LIKE';
ILIKE: 'ILIKE';
LIMIT: 'LIMIT';
LINEAR: 'LINEAR';
LINES: 'LINES';
LIST: 'LIST';
LOAD: 'LOAD';
LOCAL: 'LOCAL';
LOCALLY: 'LOCALLY';
LOCALTIME: 'LOCALTIME';
LOCATION: 'LOCATION';
LOCK: 'LOCK';
LOCKS: 'LOCKS';
LOGICAL: 'LOGICAL';
LONG: 'LONG';
LOOP: 'LOOP';
MACRO: 'MACRO';
MAP: 'MAP' {incComplexTypeLevelCounter();};
MATCHED: 'MATCHED';
MATCH_CONDITION: 'MATCH_CONDITION';
MATERIALIZED: 'MATERIALIZED';
MAX: 'MAX';
MEASURE: 'MEASURE';
MERGE: 'MERGE';
METRICS: 'METRICS';
MICROSECOND: 'MICROSECOND';
MICROSECONDS: 'MICROSECONDS';
MILLISECOND: 'MILLISECOND';
MILLISECONDS: 'MILLISECONDS';
MINUTE: 'MINUTE';
MINUTES: 'MINUTES';
MODIFIES: 'MODIFIES';
MONTH: 'MONTH';
MONTHS: 'MONTHS';
MSCK: 'MSCK';
NAME: 'NAME';
NAMESPACE: 'NAMESPACE';
NAMESPACES: 'NAMESPACES';
NANOSECOND: 'NANOSECOND';
NANOSECONDS: 'NANOSECONDS';
NATURAL: 'NATURAL';
NEAREST: 'NEAREST';
NEXT: 'NEXT';
NO: 'NO';
NONE: 'NONE';
NOT: 'NOT';
NULL: 'NULL';
NULLS: 'NULLS';
NUMERIC: 'NUMERIC';
NORELY: 'NORELY';
OBJECT: 'OBJECT';
OF: 'OF';
OFFSET: 'OFFSET';
OMIT: 'OMIT';
ON: 'ON';
ONLY: 'ONLY';
OPEN: 'OPEN';
OPTION: 'OPTION';
OPTIONS: 'OPTIONS';
OR: 'OR';
ORDER: 'ORDER';
ORDERED: 'ORDERED';
ORDINALITY: 'ORDINALITY';
OUT: 'OUT';
OUTER: 'OUTER';
OUTPUTFORMAT: 'OUTPUTFORMAT';
OVER: 'OVER';
OVERLAPS: 'OVERLAPS';
OVERLAY: 'OVERLAY';
OVERWRITE: 'OVERWRITE';
PARTITION: 'PARTITION';
PARTITIONED: 'PARTITIONED';
PARTITIONS: 'PARTITIONS';
PATH: 'PATH';
PERCENTLIT: 'PERCENT';
PIVOT: 'PIVOT';
PLACING: 'PLACING';
POSITION: 'POSITION';
PRECEDING: 'PRECEDING';
PRIMARY: 'PRIMARY';
PRINCIPALS: 'PRINCIPALS';
PROCEDURE: 'PROCEDURE';
PROCEDURES: 'PROCEDURES';
PROPERTIES: 'PROPERTIES';
PURGE: 'PURGE';
QUALIFY: 'QUALIFY';
QUARTER: 'QUARTER';
QUERY: 'QUERY';
QUOTES: 'QUOTES';
RANGE: 'RANGE';
READ: 'READ';
READS: 'READS';
REAL: 'REAL';
RECORDREADER: 'RECORDREADER';
RECORDWRITER: 'RECORDWRITER';
RECOVER: 'RECOVER';
RECURSION: 'RECURSION';
RECURSIVE: 'RECURSIVE';
REDUCE: 'REDUCE';
REFERENCES: 'REFERENCES';
REFRESH: 'REFRESH';
RELY: 'RELY';
RENAME: 'RENAME';
REPAIR: 'REPAIR';
REPEAT: 'REPEAT';
REPEATABLE: 'REPEATABLE';
REPLACE: 'REPLACE';
RESET: 'RESET';
RESPECT: 'RESPECT';
RESTRICT: 'RESTRICT';
RETURN: 'RETURN';
RETURNING: 'RETURNING';
RETURNS: 'RETURNS';
REVOKE: 'REVOKE';
RIGHT: 'RIGHT';
RLIKE: 'RLIKE' | 'REGEXP';
ROLE: 'ROLE';
ROLES: 'ROLES';
ROLLBACK: 'ROLLBACK';
ROLLUP: 'ROLLUP';
ROW: 'ROW';
ROWS: 'ROWS';
SECOND: 'SECOND';
SECONDS: 'SECONDS';
SCD: 'SCD';
SCHEMA: 'SCHEMA';
SCHEMAS: 'SCHEMAS';
SECURITY: 'SECURITY';
SELECT: 'SELECT';
SEMI: 'SEMI';
SEPARATED: 'SEPARATED';
SEQUENCE: 'SEQUENCE';
SERDE: 'SERDE';
SERDEPROPERTIES: 'SERDEPROPERTIES';
SESSION_USER: 'SESSION_USER';
SET: 'SET';
SETMINUS: 'MINUS';
SETS: 'SETS';
SHORT: 'SHORT';
SHOW: 'SHOW';
SIMILARITY: 'SIMILARITY';
SINGLE: 'SINGLE';
SKEWED: 'SKEWED';
SMALLINT: 'SMALLINT';
SOME: 'SOME';
SORT: 'SORT';
SORTED: 'SORTED';
SOURCE: 'SOURCE';
SPECIFIC: 'SPECIFIC';
SQL: 'SQL';
SQLEXCEPTION: 'SQLEXCEPTION';
SQLSTATE: 'SQLSTATE';
START: 'START';
STATISTICS: 'STATISTICS';
STORED: 'STORED';
STRATIFY: 'STRATIFY';
STREAM: 'STREAM';
STREAMING: 'STREAMING';
STRING: 'STRING';
STRUCT: 'STRUCT' {incComplexTypeLevelCounter();};
SUBSTR: 'SUBSTR';
SUBSTRING: 'SUBSTRING';
SYNC: 'SYNC';
SYSTEM: 'SYSTEM';
SYSTEM_TIME: 'SYSTEM_TIME';
SYSTEM_VERSION: 'SYSTEM_VERSION';
SYSTEM_PATH: 'SYSTEM_PATH';
TABLE: 'TABLE';
TABLES: 'TABLES';
TABLESAMPLE: 'TABLESAMPLE';
TARGET: 'TARGET';
TBLPROPERTIES: 'TBLPROPERTIES';
TEMPORARY: 'TEMPORARY' | 'TEMP';
TERMINATED: 'TERMINATED';
THEN: 'THEN';
TIME: 'TIME';
TIMEDIFF: 'TIMEDIFF';
TIMESTAMP: 'TIMESTAMP';
TIMESTAMP_LTZ: 'TIMESTAMP_LTZ';
TIMESTAMP_NTZ: 'TIMESTAMP_NTZ';
TIMESTAMPADD: 'TIMESTAMPADD';
TIMESTAMPDIFF: 'TIMESTAMPDIFF';
TINYINT: 'TINYINT';
TO: 'TO';
EXECUTE: 'EXECUTE';
TOUCH: 'TOUCH';
TRACK: 'TRACK';
TRAILING: 'TRAILING';
TRANSACTION: 'TRANSACTION';
TRANSACTIONS: 'TRANSACTIONS';
TRANSFORM: 'TRANSFORM';
TRIM: 'TRIM';
TRUE: 'TRUE';
TRUNCATE: 'TRUNCATE';
TRY_CAST: 'TRY_CAST';
TYPE: 'TYPE';
UNARCHIVE: 'UNARCHIVE';
UNBOUNDED: 'UNBOUNDED';
UNCACHE: 'UNCACHE';
UNCONDITIONAL: 'UNCONDITIONAL';
UNIFORM: 'UNIFORM';
UNION: 'UNION';
UNIQUE: 'UNIQUE';
UNKNOWN: 'UNKNOWN';
UNLOCK: 'UNLOCK';
UNNEST: 'UNNEST';
UNORDERED: 'UNORDERED';
UNPIVOT: 'UNPIVOT';
UNSET: 'UNSET';
UNTIL: 'UNTIL';
UPDATE: 'UPDATE';
UPDATES: 'UPDATES';
USE: 'USE';
USER: 'USER';
USING: 'USING';
UUID: 'UUID';
VALUE: 'VALUE';
VALUES: 'VALUES';
VARCHAR: 'VARCHAR';
VAR: 'VAR';
VARIABLE: 'VARIABLE';
VARIANT: 'VARIANT';
VECTOR: 'VECTOR';
VERSION: 'VERSION';
VIEW: 'VIEW';
VIEWS: 'VIEWS';
VOID: 'VOID';
WATERMARK: 'WATERMARK';
WEEK: 'WEEK';
WEEKS: 'WEEKS';
WHEN: 'WHEN';
WHERE: 'WHERE';
WHILE: 'WHILE';
WIDTH: 'WIDTH';
WINDOW: 'WINDOW';
WITH: 'WITH';
WITHIN: 'WITHIN';
WITHOUT: 'WITHOUT';
WRAPPER: 'WRAPPER';
YEAR: 'YEAR';
YEARS: 'YEARS';
ZONE: 'ZONE';
//--SPARK-KEYWORD-LIST-END
//============================
// End of the keywords list
//============================

EQ  : '=' | '==';
NSEQ: '<=>';
NEQ : '<>';
NEQJ: '!=';
LT  : '<' {incComplexTypeLevelCounterIfObjectTypeParameters();};
LTE : '<=' | '!>';
GT  : '>' {decComplexTypeLevelCounter();};
GTE : '>=' | '!<';
SHIFT_LEFT: '<<';
SHIFT_RIGHT: '>>' {isShiftRightOperator()}?;
SHIFT_RIGHT_UNSIGNED: '>>>' {isShiftRightOperator()}?;

PLUS: '+';
MINUS: '-';
ASTERISK: '*';
SLASH: '/';
PERCENT: '%';
TILDE: '~';
AMPERSAND: '&';
PIPE: '|';
CONCAT_PIPE: '||';
OPERATOR_PIPE: '|>';
HAT: '^';
COLON: ':';
DOUBLE_COLON: '::';
AT_SIGN: '@';
AT_VERSION: '@V';
ARROW: '->';
FAT_ARROW : '=>';
HENT_START: '/*+';
HENT_END: '*/';
// While optional references are enabled, a `?` that directly follows a name is a
// QUESTION_WITH_OPTIONAL_REFERENCES token, see `isOptionalReferenceMarker`. Any other `?` token is
// a QUESTION token, as it is without optional references. The type is set in an action and not
// chosen with a semantic predicate: ANTLR does not cache the start state of a lexer mode, or an
// edge into a lexer DFA state, when a semantic predicate can be reached from that state without
// consuming another character, which makes lexing much slower.
// See the test in `OptionalReferencesParserSuite`:
// "SPARK-63057: the lexer caches the start states and their edges on first characters".
QUESTION: '?' { if (isOptionalReferenceMarker()) setType(QUESTION_WITH_OPTIONAL_REFERENCES); };

STRING_LITERAL
    : '\'' ( ~('\''|'\\') | ('\\' .) | ('\'' '\'') )* '\''
    | 'R\'' (~'\'')* '\''
    | 'R"'(~'"')* '"'
    ;

BEGIN_DOLLAR_QUOTED_STRING
    : DOLLAR_QUOTED_TAG {tags.push(getText());} -> pushMode(DOLLAR_QUOTED_STRING_MODE)
    ;

DOUBLEQUOTED_STRING
    :'"' ( ~('"'|'\\') | '""' | ('\\' .) )* '"'
    ;

// NOTE: If you move a numeric literal, you should modify `ParserUtils.toExprAlias()`
// which assumes all numeric literals are between `BIGINT_LITERAL` and `BIGDECIMAL_LITERAL`.

BIGINT_LITERAL
    : DIGIT+ 'L'
    ;

SMALLINT_LITERAL
    : DIGIT+ 'S'
    ;

TINYINT_LITERAL
    : DIGIT+ 'Y'
    ;

INTEGER_VALUE
    : DIGIT+
    ;

EXPONENT_VALUE
    : DIGIT+ EXPONENT
    | DECIMAL_DIGITS EXPONENT {isValidDecimal()}?
    ;

DECIMAL_VALUE
    : DECIMAL_DIGITS {isValidDecimal()}?
    ;

FLOAT_LITERAL
    : DIGIT+ EXPONENT? 'F'
    | DECIMAL_DIGITS EXPONENT? 'F' {isValidDecimal()}?
    ;

DOUBLE_LITERAL
    : DIGIT+ EXPONENT? 'D'
    | DECIMAL_DIGITS EXPONENT? 'D' {isValidDecimal()}?
    ;

BIGDECIMAL_LITERAL
    : DIGIT+ EXPONENT? 'BD'
    | DECIMAL_DIGITS EXPONENT? 'BD' {isValidDecimal()}?
    ;

// Generalize the identifier to give a sensible INVALID_IDENTIFIER error message:
// * Unicode letters rather than a-z and A-Z only
// * URI paths for table references using paths
// We then narrow down to ANSI rules in exitUnquotedIdentifier() in the parser.
IDENTIFIER
    : (UNICODE_LETTER | DIGIT | '_')+
    | UNICODE_LETTER+ '://' (UNICODE_LETTER | DIGIT | '_' | '/' | '-' | '.' | '?' | '=' | '&' | '#' | '%')+
    ;

BACKQUOTED_IDENTIFIER
    : '`' ( ~'`' | '``' )* '`'
    ;

fragment DECIMAL_DIGITS
    : DIGIT+ '.' DIGIT*
    | '.' DIGIT+
    ;

fragment EXPONENT
    : 'E' [+-]? DIGIT+
    ;

fragment DIGIT
    : [0-9]
    ;

fragment LETTER
    : [A-Z]
    ;

fragment DOLLAR_QUOTED_TAG
    : '$' LETTER* '$'
    ;

fragment UNICODE_LETTER
    : [\p{L}]
    ;

SIMPLE_COMMENT
    : '--' ('\\\n' | ~[\r\n])* '\r'? '\n'? -> channel(HIDDEN)
    ;

BRACKETED_COMMENT
    : '/*' {!isHint()}? COMMENT_BODY ('*/' | {markUnclosedComment();} EOF) -> channel(HIDDEN)
    ;

fragment COMMENT_BODY
    : (NESTED_BRACKETED_COMMENT | .)*?
    ;

fragment NESTED_BRACKETED_COMMENT
    : '/*' COMMENT_BODY ('*/' | EOF)
    ;

WS
    : [ \t\n\f\r\u000B\u00A0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200A\u2028\u202F\u205F\u3000]+ -> channel(HIDDEN)
    ;

// Catch-all for anything we can't recognize.
// We use this to be able to ignore and recover all the text
// when splitting statements with DelimiterLexer
UNRECOGNIZED
    : .
    ;

mode DOLLAR_QUOTED_STRING_MODE;
DOLLAR_QUOTED_STRING_BODY
    : ~'$'+
    | '$' ~'$'*
    ;

END_DOLLAR_QUOTED_STRING
    : DOLLAR_QUOTED_TAG {getText().equals(tags.peek())}? {tags.pop();} -> popMode
    ;
