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

parser grammar SqlBaseParser;

options { tokenVocab = SqlBaseLexer; }

@members {
  /**
   * When false, INTERSECT is given the greater precedence over the other set
   * operations (UNION, EXCEPT and MINUS) as per the SQL standard.
   */
  public boolean legacy_setops_precedence_enabled = false;

  /**
   * When false, a literal with an exponent would be converted into
   * double type rather than decimal type.
   */
  public boolean legacy_exponent_literal_as_decimal_enabled = false;

  /**
   * When true, the behavior of keywords follows ANSI SQL standard.
   */
  public boolean SQL_standard_keyword_behavior = false;

  /**
   * When true, double quoted literals are identifiers rather than STRINGs.
   */
  public boolean double_quoted_identifiers = false;

  /**
   * When false, parameter markers (? and :param) are only allowed in constant contexts.
   * When true, parameter markers are allowed everywhere a literal is supported.
   */
  public boolean parameter_substitution_enabled = true;

  /**
   * When false (default), IDENTIFIER('literal') is resolved to an identifier at parse time (identifier-lite).
   * When true, only the legacy IDENTIFIER(expression) function syntax is allowed.
   * Controlled by spark.sql.legacy.identifierClause configuration.
   */
  public boolean legacy_identifier_clause_only = false;

  /**
   * When true, the single character pipe token '|' can be used as an alternative to '|>' for
   * SQL pipe operators. When false, only '|>' is recognized as a pipe operator.
   */
  public boolean single_character_pipe_operator_enabled = true;

  /**
   * When true, the FILE data type is recognized and supported.
   */
  public boolean file_type_enabled = false;

  /**
   * When true, the parser recognizes VECTOR in SQL type declarations.
   */
  public boolean vector_type_enabled = false;

  /**
   * Checks if the next token after PIPE can start an operator pipe right side.
   * This disambiguates between bitwise OR (|) in expressions and pipe operator (|) in queries.
   * Used to maintain backwards compatibility when allowing both | and |> as pipe operators.
   * Only applies when single_character_pipe_operator_enabled is true.
   */
  public boolean isOperatorPipeStart() {
    if (!single_character_pipe_operator_enabled) {
      return false;
    }
    int la = _input.LA(2); // Look ahead 2 tokens (current is PIPE, check what follows)
    return la == SELECT || la == EXTEND || la == SET || la == DROP ||
           la == AS || la == WHERE || la == PIVOT || la == UNPIVOT ||
           la == TABLESAMPLE || la == INNER || la == CROSS || la == LEFT ||
           la == RIGHT || la == FULL || la == NATURAL || la == SEMI ||
           la == ANTI || la == ASOF || la == JOIN || la == UNION || la == EXCEPT ||
           la == SETMINUS || la == INTERSECT || la == ORDER || la == CLUSTER ||
           la == DISTRIBUTE || la == SORT || la == LIMIT || la == OFFSET ||
           la == AGGREGATE || la == WINDOW || la == LATERAL || la == BIN ||
           (la == GAP && _input.LA(3) == FILL && _input.LA(4) == LEFT_PAREN &&
            (_input.LA(5) == PARTITION || _input.LA(5) == ORDER) && _input.LA(6) == BY) ||
           (la == EVAL && isOperatorPipeEvalAssignment());
  }

  /**
   * Checks if `| EVAL` is followed by an assignment: a column name and then `=`, or `.` for a
   * multi-part key, which the parser captures to report a dedicated error. Otherwise `eval` is a
   * column in a bitwise OR, as in `a | eval`, `(a | eval) = 1` or `CASE ... THEN a | eval END = 1`.
   * So a token that ends an expression can't start the name, and a column named end needs
   * backquotes after `|`.
   */
  private boolean isOperatorPipeEvalAssignment() {
    int nameStart = _input.LA(3); // LA(1) is the pipe and LA(2) is EVAL.
    if (nameStart == RIGHT_PAREN || nameStart == RIGHT_BRACKET || nameStart == END) {
      return false;
    }
    int afterName = 4;
    if (nameStart == IDENTIFIER_KW && _input.LA(4) == LEFT_PAREN) {
      // IDENTIFIER('name'): its argument has no parentheses, so the name ends at the next one.
      afterName = 5;
      while (_input.LA(afterName) != RIGHT_PAREN && _input.LA(afterName) != Token.EOF) {
        afterName++;
      }
      afterName++;
    }
    return _input.LA(afterName) == EQ || _input.LA(afterName) == DOT;
  }

  /**
   * Checks if the next token is a `?` that directly follows a named parameter marker in a string
   * literal while optional references are enabled: in a string literal, only the name of a named
   * parameter marker is a name that a QUESTION_WITH_OPTIONAL_REFERENCES token can follow. Such a
   * `?` makes the marker optional (`:name?`), so it is not a positional parameter marker that
   * continues the string literal. Without optional references, such a string literal is an error
   * because it mixes named and positional parameter markers.
   */
  public boolean isOptionalMarkerOfNamedParameterMarker() {
    return _input.LA(1) == QUESTION_WITH_OPTIONAL_REFERENCES;
  }

  /**
   * Checks if the next token is a top-level COLON inside a `jsonObjectColonKey`, i.e. the
   * JSON_OBJECT member separator, so the key does not absorb it as `k:v` or `'k' :v`.
   *
   * Scans the token stream, not the parse tree, because it runs during ANTLR prediction before the
   * rule-context stack above `_ctx` is materialized. The COLON separates only at the key's top
   * level: not inside parens/brackets and not inside a CASE branch. CASE and END are non-reserved,
   * so each is counted as CASE nesting only when a neighbouring token shows it is the keyword, not
   * a column (see the helpers below).
   */
  public boolean isJsonObjectColonSeparator() {
    Token next = _input.LT(1);
    if (next.getType() != COLON) {
      return false;
    }
    for (ParserRuleContext ctx = _ctx; ctx != null; ctx = ctx.getParent()) {
      if (ctx instanceof JsonObjectColonKeyContext) {
        int stop = next.getTokenIndex();
        int start = ctx.getStart().getTokenIndex();
        int depth = 0;
        int caseDepth = 0;
        int prevType = -1;
        for (int i = start; i < stop; i++) {
          Token tok = _input.get(i);
          // Skip hidden-channel whitespace/comments so neighbour-token checks see real tokens.
          if (tok.getChannel() != Token.DEFAULT_CHANNEL) {
            continue;
          }
          int type = tok.getType();
          switch (type) {
            case LEFT_PAREN: case LEFT_BRACKET: depth++; break;
            case RIGHT_PAREN: case RIGHT_BRACKET: depth--; break;
            case CASE:
              // Only count a top-level CASE: one inside parens/brackets has its colons balanced by
              // `depth` already, so counting it would misread a parenthesized `case` column (e.g.
              // `CAST(case AS ...)`) as keyword nesting no `END` clears. A `case` column, not the
              // keyword, when an operator/terminator follows -- except a following COLON, which is
              // ambiguous: `CASE :p WHEN ... END` (a simple CASE over a named-parameter operand)
              // and `case : value` (a `case` column before the member separator) both read as
              // `CASE COLON identifier`, so the one-token peek cannot tell them apart. Only a
              // complete CASE body ahead -- a top-level WHEN closed by its END -- proves the
              // keyword, so look ahead for that.
              if (depth == 0) {
                int follow = nextDefaultChannelType(i, stop);
                boolean caseKeyword = (follow == COLON)
                    ? caseKeywordBeforeColon(i)
                    : !jsonKeyTokenFollowsOperand(follow);
                if (caseKeyword) caseDepth++;
              }
              break;
            case END:
              // Matched to the top-level CASE above; an `end` column in an operand position.
              if (depth == 0 && caseDepth > 0 &&
                  !jsonKeyOperandExpectedAfter(prevType)) caseDepth--;
              break;
            default: break;
          }
          prevType = type;
        }
        return depth == 0 && caseDepth == 0 && stop > start;
      }
    }
    return false;
  }

  /**
   * Type of the first default-channel token after index {@code i}, up to and including
   * {@code stop}, or -1 if there is none.
   */
  private int nextDefaultChannelType(int i, int stop) {
    for (int j = i + 1; j <= stop; j++) {
      Token tok = _input.get(j);
      if (tok.getChannel() == Token.DEFAULT_CHANNEL) {
        return tok.getType();
      }
    }
    return -1;
  }

  /**
   * True when the `CASE` at {@code caseIdx} (sitting right before a COLON) opens a complete simple
   * CASE (`CASE operand WHEN ... END`), proving it is the keyword, not a `case` column before the
   * member separator. Requires the matching top-level END, not just a WHEN: a bare `when` value
   * column (non-reserved outside ANSI) would otherwise masquerade as the WHEN, e.g.
   * `JSON_OBJECT(case : when)`. Tracks paren/bracket depth and nested CASE...END; stops at depth-0
   * terminator (COMMA/SEMICOLON), an unmatched closer, or EOF. Reads ahead of the current token, so
   * it fetches via {@code tokenAt}.
   */
  private boolean caseKeywordBeforeColon(int caseIdx) {
    int depth = 0;        // paren/bracket depth
    int caseNesting = 0;  // nested CASE...END below this CASE
    boolean seenWhen = false;
    for (int i = caseIdx + 1; ; i++) {
      Token tok = tokenAt(i);
      if (tok == null || tok.getType() == Token.EOF) {
        return false;
      }
      if (tok.getChannel() != Token.DEFAULT_CHANNEL) {
        continue;
      }
      switch (tok.getType()) {
        case LEFT_PAREN: case LEFT_BRACKET: depth++; break;
        case RIGHT_PAREN: case RIGHT_BRACKET:
          if (depth == 0) return false;
          depth--;
          break;
        case CASE:
          if (depth == 0) caseNesting++;
          break;
        case WHEN:
          if (depth == 0 && caseNesting == 0) seenWhen = true;
          break;
        case END:
          if (depth == 0) {
            if (caseNesting == 0) return seenWhen;
            caseNesting--;
          }
          break;
        case COMMA: case SEMICOLON:
          if (depth == 0 && caseNesting == 0) return false;
          break;
        default: break;
      }
    }
  }

  /**
   * Returns the token at absolute index {@code i}, forcing a lazy fetch (via {@code LT}, which does
   * not consume) when {@code i} is at or ahead of the current position, or null past EOF. Needed
   * because {@code caseKeywordBeforeColon} scans ahead of the current token, which may not be
   * buffered.
   */
  private Token tokenAt(int i) {
    int cur = _input.index();
    if (i >= cur) {
      _input.LT(i - cur + 1);
    }
    return i < _input.size() ? _input.get(i) : null;
  }

  /**
   * True when an operand is expected after this token type, so a following `CASE`/`END` is a column
   * rather than the keyword. Lists only tokens that never complete an expression; any other
   * predecessor falls back to treating `CASE`/`END` as the keyword.
   */
  private boolean jsonKeyOperandExpectedAfter(int type) {
    switch (type) {
      case LEFT_PAREN: case LEFT_BRACKET: case COMMA:
      case EQ: case NEQ: case NEQJ: case LT: case LTE: case GT: case GTE:
      case PLUS: case MINUS: case ASTERISK: case SLASH: case PERCENT: case DIV:
      case TILDE: case AMPERSAND: case PIPE: case CONCAT_PIPE: case HAT:
      case AND: case OR: case NOT:
      case WHEN: case THEN: case ELSE: case CASE:
        return true;
      default:
        return false;
    }
  }

  /**
   * True when this token type can only follow a completed operand, so a preceding `CASE` is a
   * column rather than the keyword. Covers the postfix operators (`.`, `::`, `COLLATE`, `[`/`]`
   * subscript -- Spark has no `[...]` array literal, so `[` only ever subscripts an operand)
   * alongside the closers and binary/comparison operators. Any other follower falls back to
   * treating `CASE` as the keyword -- including `+`/`-`/`~`/`*`, which can also start a CASE value
   * and so do not prove `CASE` is a column.
   */
  private boolean jsonKeyTokenFollowsOperand(int type) {
    switch (type) {
      case COLON: case COMMA: case RIGHT_PAREN: case LEFT_BRACKET: case RIGHT_BRACKET:
      case DOUBLE_COLON: case DOT: case COLLATE: case SEMICOLON:
      case EQ: case NEQ: case NEQJ: case LT: case LTE: case GT: case GTE:
      case SLASH: case PERCENT: case AMPERSAND: case PIPE: case CONCAT_PIPE: case HAT:
      case AND: case OR:
        return true;
      default:
        return false;
    }
  }

  /**
   * True when the token after a leading `KEY` continues it as an operand, so the `KEY` is a column
   * (`JSON_OBJECT(key + 1 VALUE v)` is key expression `key + 1`, not the `KEY` keyword with key
   * `+ 1`). Delegates to the shared operand-follower set and adds `+`/`-` -- the only operators
   * that both continue `key` as an operand and open a key expression as a unary prefix. Without
   * this, `KEY +1 VALUE ...` also matches the optional-`KEY` alternative and swallows the `key`
   * column.
   * The shared set holds the purely infix/postfix operators, which cannot open a key expression and
   * so already fail that alternative. Used only to disable the optional-`KEY` alternative, never to
   * enable it.
   */
  private boolean jsonOptionalKeyFollowsOperand(int type) {
    switch (type) {
      case PLUS: case MINUS:
        return true;
      default:
        return jsonKeyTokenFollowsOperand(type);
    }
  }

  /**
   * Checks whether the next two tokens start an ASOF join, i.e. ASOF followed by JOIN.
   * ASOF is a non-reserved keyword, so without this check a table alias would consume it and
   * `FROM t ASOF JOIN u ON t.a = u.a` would silently parse as a plain inner join of `t AS asof`
   * with `u`. An alias spelled ASOF is still allowed when written explicitly, as in `t AS asof`.
   */
  public boolean isAsofJoinAhead() {
    return _input.LA(1) == ASOF && _input.LA(2) == JOIN;
  }
}

compoundOrSingleStatement
    : singleStatement
    | singleCompoundStatement
    ;

singleCompoundStatement
    : BEGIN (NOT ATOMIC)? compoundBody? END SEMICOLON? EOF
    ;

beginEndCompoundBlock
    : beginLabel? BEGIN (NOT ATOMIC)? compoundBody? END endLabel?
    ;

compoundBody
    : (compoundStatements+=compoundStatement SEMICOLON)+
    ;

compoundStatement
    : declareConditionStatement
    | statement
    | setStatementInsideSqlScript
    | beginEndCompoundBlock
    | declareHandlerStatement
    | ifElseStatement
    | caseStatement
    | whileStatement
    | repeatStatement
    | leaveStatement
    | iterateStatement
    | loopStatement
    | forStatement
    ;

setStatementInsideSqlScript
    : SET assignmentList                              #setVariableInsideSqlScript
    | SET LEFT_PAREN multipartIdentifierList RIGHT_PAREN EQ
        LEFT_PAREN query RIGHT_PAREN                  #setVariableInsideSqlScript
    ;

sqlStateValue
    : stringLit
    ;

declareConditionStatement
    : DECLARE strictIdentifier CONDITION (FOR SQLSTATE VALUE? sqlStateValue)?
    ;

conditionValue
    : SQLSTATE VALUE? sqlStateValue
    | SQLEXCEPTION
    | NOT FOUND
    | multipartIdentifier
    ;

conditionValues
    : cvList+=conditionValue (COMMA cvList+=conditionValue)*
    ;

declareHandlerStatement
    : DECLARE (CONTINUE | EXIT) HANDLER FOR conditionValues (beginEndCompoundBlock | statement | setStatementInsideSqlScript)
    ;

whileStatement
    : beginLabel? WHILE booleanExpression DO compoundBody END WHILE endLabel?
    ;

ifElseStatement
    : IF booleanExpression THEN conditionalBodies+=compoundBody
        (ELSEIF booleanExpression THEN conditionalBodies+=compoundBody)*
        (ELSE elseBody=compoundBody)? END IF
    ;

repeatStatement
    : beginLabel? REPEAT compoundBody UNTIL booleanExpression END REPEAT endLabel?
    ;

leaveStatement
    : LEAVE strictIdentifier
    ;

iterateStatement
    : ITERATE strictIdentifier
    ;

caseStatement
    : CASE (WHEN conditions+=booleanExpression THEN conditionalBodies+=compoundBody)+
        (ELSE elseBody=compoundBody)? END CASE                #searchedCaseStatement
    | CASE caseVariable=expression (WHEN conditionExpressions+=expression THEN conditionalBodies+=compoundBody)+
        (ELSE elseBody=compoundBody)? END CASE                #simpleCaseStatement
    ;

loopStatement
    : beginLabel? LOOP compoundBody END LOOP endLabel?
    ;

forStatement
    : beginLabel? FOR (strictIdentifier AS)? query DO compoundBody END FOR endLabel?
    ;

singleStatement
    : (statement|setResetStatement) SEMICOLON* EOF
    ;

beginLabel
    : strictIdentifier COLON
    ;

endLabel
    : strictIdentifier
    ;

singleExpression
    : namedExpression EOF
    ;

singleTableIdentifier
    : tableIdentifier EOF
    ;

singleTemporalTableIdentifier
    : temporalTableIdentifier EOF
    ;

singleMultipartIdentifier
    : multipartIdentifier EOF
    ;

singleFunctionIdentifier
    : functionIdentifier EOF
    ;

singleDataType
    : dataType EOF
    ;

singleTableSchema
    : colTypeList EOF
    ;

singlePathElementList
    : pathElement (COMMA pathElement)* EOF
    ;

singleRoutineParamList
    : colDefinitionList EOF
    ;

statement
    : query                                                            #statementDefault
    | executeImmediate                                                 #visitExecuteImmediate
    | ctes? dmlStatementNoWith                                         #dmlStatement
    | USE identifierReference                                          #use
    | USE namespace identifierReference                                #useNamespace
    | SET CATALOG expression                                           #setCatalog
    | CREATE namespace (IF errorCapturingNot EXISTS)? identifierReference
        (commentSpec |
         locationSpec |
         collationSpec |
         (WITH (DBPROPERTIES | PROPERTIES) propertyList))*             #createNamespace
    | ALTER namespace identifierReference
        SET (DBPROPERTIES | PROPERTIES) propertyList                   #setNamespaceProperties
    | ALTER namespace identifierReference
        UNSET (DBPROPERTIES | PROPERTIES) propertyList                 #unsetNamespaceProperties
    | ALTER namespace identifierReference
        collationSpec                                                  #setNamespaceCollation
    | ALTER namespace identifierReference
        SET locationSpec                                               #setNamespaceLocation
    | DROP namespace (IF EXISTS)? identifierReference
        (RESTRICT | CASCADE)?                                          #dropNamespace
    | SHOW namespaces ((FROM | IN) multipartIdentifier)?
        (LIKE? pattern=stringLit)?                                        #showNamespaces
    | createTableHeader (LEFT_PAREN tableElementList RIGHT_PAREN)? tableProvider?
        createTableClauses
        (AS? query)?                                                   #createTable
    | CREATE TABLE (IF errorCapturingNot EXISTS)? target=identifierReference
        LIKE source=identifierReference
        (tableProvider |
        rowFormat |
        createFileFormat |
        locationSpec |
        (TBLPROPERTIES tableProps=propertyList))*                      #createTableLike
    | replaceTableHeader (LEFT_PAREN tableElementList RIGHT_PAREN)? tableProvider?
        createTableClauses
        (AS? query)?                                                   #replaceTable
    | ANALYZE TABLE identifierReference partitionSpec? COMPUTE STATISTICS
        (simpleIdentifier | FOR COLUMNS identifierSeq | FOR ALL COLUMNS)?    #analyze
    | ANALYZE TABLES ((FROM | IN) identifierReference)? COMPUTE STATISTICS
        (simpleIdentifier)?                                            #analyzeTables
    | ALTER TABLE identifierReference
        ADD (COLUMN | COLUMNS)
        columns=qualifiedColTypeWithPositionList                       #addTableColumns
    | ALTER TABLE identifierReference
        ADD (COLUMN | COLUMNS)
        LEFT_PAREN columns=qualifiedColTypeWithPositionList RIGHT_PAREN #addTableColumns
    | ALTER TABLE table=identifierReference
        RENAME COLUMN
        from=multipartIdentifier TO to=errorCapturingIdentifier        #renameTableColumn
    | ALTER TABLE identifierReference
        DROP (COLUMN | COLUMNS) (IF EXISTS)?
        LEFT_PAREN columns=multipartIdentifierList RIGHT_PAREN         #dropTableColumns
    | ALTER TABLE identifierReference
        DROP (COLUMN | COLUMNS) (IF EXISTS)?
        columns=multipartIdentifierList                                #dropTableColumns
    | ALTER (TABLE | VIEW) from=identifierReference
        RENAME TO to=multipartIdentifier                               #renameTable
    | ALTER (TABLE | VIEW) identifierReference
        SET TBLPROPERTIES propertyList                                 #setTableProperties
    | ALTER (TABLE | VIEW) identifierReference
        UNSET TBLPROPERTIES (IF EXISTS)? propertyList                  #unsetTableProperties
    | ALTER TABLE table=identifierReference
        (ALTER | CHANGE) COLUMN? columns=alterColumnSpecList           #alterTableAlterColumn
    | ALTER TABLE table=identifierReference partitionSpec?
        CHANGE COLUMN?
        colName=multipartIdentifier colType colPosition?               #hiveChangeColumn
    | ALTER TABLE table=identifierReference partitionSpec?
        REPLACE COLUMNS
        LEFT_PAREN columns=qualifiedColTypeWithPositionList
        RIGHT_PAREN                                                    #hiveReplaceColumns
    | ALTER TABLE identifierReference (partitionSpec)?
        SET SERDE stringLit (WITH SERDEPROPERTIES propertyList)?       #setTableSerDe
    | ALTER TABLE identifierReference (partitionSpec)?
        SET SERDEPROPERTIES propertyList                               #setTableSerDe
    | ALTER (TABLE | VIEW) identifierReference ADD (IF errorCapturingNot EXISTS)?
        partitionSpecLocation+                                         #addTablePartition
    | ALTER TABLE identifierReference
        from=partitionSpec RENAME TO to=partitionSpec                  #renameTablePartition
    | ALTER (TABLE | VIEW) identifierReference
        DROP (IF EXISTS)? partitionSpec (COMMA partitionSpec)* PURGE?  #dropTablePartitions
    | ALTER TABLE identifierReference
        (partitionSpec)? SET locationSpec                              #setTableLocation
    | ALTER TABLE identifierReference RECOVER PARTITIONS                 #recoverPartitions
    | ALTER TABLE identifierReference
        (clusterBySpec | CLUSTER BY NONE)                              #alterClusterBy
    | ALTER TABLE identifierReference collationSpec                    #alterTableCollation
    | ALTER TABLE identifierReference ADD tableConstraintDefinition    #addTableConstraint
    | ALTER TABLE identifierReference
        DROP CONSTRAINT (IF EXISTS)? name=identifier
        (RESTRICT | CASCADE)?                                     #dropTableConstraint
    | DROP TABLE (IF EXISTS)? identifierReference PURGE?               #dropTable
    | DROP VIEW (IF EXISTS)? identifierReference                       #dropView
    | CREATE (OR REPLACE)? (GLOBAL? TEMPORARY)?
        VIEW (IF errorCapturingNot EXISTS)? identifierReference
        identifierCommentList?
        (commentSpec |
         schemaBinding |
         collationSpec |
         (PARTITIONED ON identifierList) |
         (TBLPROPERTIES propertyList))*
        AS query                                                       #createView
    | CREATE (OR REPLACE)?
        VIEW (IF errorCapturingNot EXISTS)? identifierReference
        identifierCommentList?
        ((WITH METRICS) |
         routineLanguage |
         commentSpec |
         (TBLPROPERTIES propertyList))*
        AS codeLiteral                                                 #createMetricView
    | CREATE (OR REPLACE)? GLOBAL? TEMPORARY VIEW
        tableIdentifier (LEFT_PAREN colTypeList RIGHT_PAREN)? tableProvider
        (OPTIONS propertyList)?                                        #createTempViewUsing
    | ALTER VIEW identifierReference AS? query                         #alterViewQuery
    | ALTER VIEW identifierReference schemaBinding                     #alterViewSchemaBinding
    | CREATE (OR REPLACE)? TEMPORARY? FUNCTION (IF errorCapturingNot EXISTS)?
        identifierReference AS className=stringLit
        (USING resource (COMMA resource)*)?                            #createFunction
    | CREATE (OR REPLACE)? TEMPORARY? FUNCTION (IF errorCapturingNot EXISTS)?
        identifierReference LEFT_PAREN parameters=colDefinitionList? RIGHT_PAREN
        (RETURNS (dataType | TABLE LEFT_PAREN returnParams=colTypeList RIGHT_PAREN))?
        routineCharacteristics
        RETURN (query | expression)                                    #createUserDefinedFunction
    | CREATE (OR REPLACE)? PROCEDURE (IF errorCapturingNot EXISTS)?
        identifierReference LEFT_PAREN parameters=procedureParamList? RIGHT_PAREN
        routineCharacteristics
        (AS)? body=beginEndCompoundBlock                               #createProcedure
    | DROP PROCEDURE (IF EXISTS)? identifierReference                  #dropProcedure
    | DROP TEMPORARY? FUNCTION (IF EXISTS)? identifierReference        #dropFunction
    | DECLARE (OR REPLACE)? variable?
        identifierReferences+=identifierReference
        (COMMA identifierReferences+=identifierReference)*
        dataType? variableDefaultExpression?                           #createVariable
    | DROP TEMPORARY variable (IF EXISTS)? identifierReference         #dropVariable
    | DECLARE name=errorCapturingIdentifier (ASENSITIVE | INSENSITIVE)? CURSOR FOR query (FOR READ ONLY)?
                                                                       #declareCursorStatement
    | OPEN multipartIdentifier (USING (LEFT_PAREN params=namedExpressionSeq RIGHT_PAREN | params=namedExpressionSeq))?
                                                                       #openCursorStatement
    | FETCH ((NEXT? FROM) | FROM)? cursorName=multipartIdentifier INTO targets=multipartIdentifierList
                                                                       #fetchCursorStatement
    | CLOSE multipartIdentifier                                        #closeCursorStatement
    | EXPLAIN (LOGICAL | FORMATTED | EXTENDED | CODEGEN | COST)?
        (statement|setResetStatement)                                  #explain
    | SHOW TABLES ((FROM | IN) identifierReference)?
        (LIKE? pattern=stringLit)? (AS JSON)?                            #showTables
    | SHOW TABLE EXTENDED ((FROM | IN) ns=identifierReference)?
        LIKE pattern=stringLit partitionSpec? (AS JSON)?                  #showTableExtended
    | SHOW TBLPROPERTIES table=identifierReference
        (LEFT_PAREN key=propertyKeyOrStringLit RIGHT_PAREN)?           #showTblProperties
    | SHOW COLUMNS (FROM | IN) table=identifierReference
        ((FROM | IN) ns=multipartIdentifier)?                          #showColumns
    | SHOW VIEWS ((FROM | IN) identifierReference)?
        (LIKE? pattern=stringLit)?                                        #showViews
    | SHOW PARTITIONS identifierReference partitionSpec? (AS JSON)?    #showPartitions
    | SHOW functionScope=simpleIdentifier? FUNCTIONS ((FROM | IN) ns=identifierReference)?
        (LIKE? (legacy=multipartIdentifier | pattern=stringLit))?      #showFunctions
    | SHOW PROCEDURES ((FROM | IN) identifierReference)?               #showProcedures
    | SHOW CREATE TABLE identifierReference (AS SERDE)?                #showCreateTable
    | SHOW CURRENT namespace                                           #showCurrentNamespace
    | SHOW CATALOGS (LIKE? pattern=stringLit)?                            #showCatalogs
    | SHOW COLLATIONS (LIKE? pattern=stringLit)?                          #showCollations
    | (DESC | DESCRIBE) FUNCTION EXTENDED? describeFuncName            #describeFunction
    | (DESC | DESCRIBE) PROCEDURE identifierReference                  #describeProcedure
    | (DESC | DESCRIBE) namespace EXTENDED?
        identifierReference                                            #describeNamespace
    | (DESC | DESCRIBE) TABLE? option=(EXTENDED | FORMATTED)?
        identifierReference partitionSpec? describeColName? (AS JSON)? #describeRelation
    | (DESC | DESCRIBE) QUERY? query                                   #describeQuery
    | COMMENT ON namespace identifierReference IS
        comment                                                        #commentNamespace
    | COMMENT ON TABLE identifierReference IS comment                  #commentTable
    | COMMENT ON TABLE identifierReference COLUMN
        LEFT_PAREN columns=columnCommentList RIGHT_PAREN               #commentColumn
    | COMMENT ON COLUMN columnComment                                  #commentColumn
    | REFRESH TABLE identifierReference                                #refreshTable
    | REFRESH FUNCTION identifierReference                             #refreshFunction
    | REFRESH (stringLit | .*?)                                        #refreshResource
    | CACHE LAZY? TABLE identifierReference
        (OPTIONS options=propertyList)? (AS? query)?                   #cacheTable
    | UNCACHE TABLE (IF EXISTS)? identifierReference                   #uncacheTable
    | CLEAR CACHE                                                      #clearCache
    | LOAD DATA LOCAL? INPATH path=stringLit OVERWRITE? INTO TABLE
        identifierReference partitionSpec?                             #loadData
    | TRUNCATE TABLE identifierReference partitionSpec?                #truncateTable
    | (MSCK)? REPAIR TABLE identifierReference
        (option=(ADD|DROP|SYNC) PARTITIONS)?                           #repairTable
    | op=(ADD | LIST) simpleIdentifier .*?                             #manageResource
    | CREATE INDEX (IF errorCapturingNot EXISTS)? identifier ON TABLE?
        identifierReference (USING indexType=identifier)?
        LEFT_PAREN columns=multipartIdentifierPropertyList RIGHT_PAREN
        (OPTIONS options=propertyList)?                                #createIndex
    | DROP INDEX (IF EXISTS)? identifier ON TABLE? identifierReference #dropIndex
    | CALL identifierReference
        LEFT_PAREN
        (functionArgument (COMMA functionArgument)*)?
        RIGHT_PAREN                                                    #call
    | unsupportedHiveNativeCommands .*?                                #failNativeCommand
    | createPipelineDatasetHeader (LEFT_PAREN tableElementList? RIGHT_PAREN)? tableProvider?
        createTableClauses
        (AS query | FLOW autoCdcBody)?                                 #createPipelineDataset
    | createPipelineFlowHeader insertInto query                        #createPipelineInsertIntoFlow
    | createPipelineFlowHeader autoCdcCommand                          #createFlowAutoCdc
    ;

materializedView
    : MATERIALIZED VIEW
    ;

streamingTable
    : STREAMING TABLE
    ;

createPipelineDatasetHeader
    : CREATE
      (materializedView | streamingTable)
      (IF errorCapturingNot EXISTS)?
      identifierReference
    ;

setResetStatement
    : SET ROLE .*?                                                     #failSetRole
    | SET TIME ZONE interval                                           #setTimeZone
    | SET TIME ZONE timezone                                           #setTimeZone
    | SET TIME ZONE .*?                                                #setTimeZone
    | SET PATH EQ pathElement (COMMA pathElement)*                     #setPath
    | SET variable assignmentList                                      #setVariable
    | SET variable LEFT_PAREN multipartIdentifierList RIGHT_PAREN EQ
        LEFT_PAREN query RIGHT_PAREN                                   #setVariable
    | SET configKey EQ configValue                                     #setQuotedConfiguration
    | SET configKey (EQ .*?)?                                          #setConfiguration
    | SET .*? EQ configValue                                           #setQuotedConfiguration
    | SET .*?                                                          #setConfiguration
    | RESET configKey                                                  #resetQuotedConfiguration
    | RESET .*?                                                        #resetConfiguration
    ;

pathElement
    : DEFAULT_PATH
    | SYSTEM_PATH
    | PATH
    | CURRENT_DATABASE
    | CURRENT_SCHEMA
    | multipartIdentifier
    ;

executeImmediate
    : EXECUTE IMMEDIATE queryParam=expression (INTO targetVariable=multipartIdentifierList)? executeImmediateUsing?
    ;

executeImmediateUsing
    : USING LEFT_PAREN params=namedExpressionSeq RIGHT_PAREN
    | USING params=namedExpressionSeq
    ;

timezone
    : stringLit
    | LOCAL
    ;

configKey
    : quotedIdentifier
    ;

configValue
    : backQuotedIdentifier
    ;

unsupportedHiveNativeCommands
    : kw1=CREATE kw2=ROLE
    | kw1=DROP kw2=ROLE
    | kw1=GRANT kw2=ROLE?
    | kw1=REVOKE kw2=ROLE?
    | kw1=SHOW kw2=GRANT
    | kw1=SHOW kw2=ROLE kw3=GRANT?
    | kw1=SHOW kw2=PRINCIPALS
    | kw1=SHOW kw2=ROLES
    | kw1=SHOW kw2=CURRENT kw3=ROLES
    | kw1=EXPORT kw2=TABLE
    | kw1=IMPORT kw2=TABLE
    | kw1=SHOW kw2=COMPACTIONS
    | kw1=SHOW kw2=CREATE kw3=TABLE
    | kw1=SHOW kw2=TRANSACTIONS
    | kw1=SHOW kw2=INDEXES
    | kw1=SHOW kw2=LOCKS
    | kw1=CREATE kw2=INDEX
    | kw1=DROP kw2=INDEX
    | kw1=ALTER kw2=INDEX
    | kw1=LOCK kw2=TABLE
    | kw1=LOCK kw2=DATABASE
    | kw1=UNLOCK kw2=TABLE
    | kw1=UNLOCK kw2=DATABASE
    | kw1=CREATE kw2=TEMPORARY kw3=MACRO
    | kw1=DROP kw2=TEMPORARY kw3=MACRO
    | kw1=ALTER kw2=TABLE tableIdentifier kw3=NOT kw4=CLUSTERED
    | kw1=ALTER kw2=TABLE tableIdentifier kw3=CLUSTERED kw4=BY
    | kw1=ALTER kw2=TABLE tableIdentifier kw3=NOT kw4=SORTED
    | kw1=ALTER kw2=TABLE tableIdentifier kw3=SKEWED kw4=BY
    | kw1=ALTER kw2=TABLE tableIdentifier kw3=NOT kw4=SKEWED
    | kw1=ALTER kw2=TABLE tableIdentifier kw3=NOT kw4=STORED kw5=AS kw6=DIRECTORIES
    | kw1=ALTER kw2=TABLE tableIdentifier kw3=SET kw4=SKEWED kw5=LOCATION
    | kw1=ALTER kw2=TABLE tableIdentifier kw3=EXCHANGE kw4=PARTITION
    | kw1=ALTER kw2=TABLE tableIdentifier kw3=ARCHIVE kw4=PARTITION
    | kw1=ALTER kw2=TABLE tableIdentifier kw3=UNARCHIVE kw4=PARTITION
    | kw1=ALTER kw2=TABLE tableIdentifier kw3=TOUCH
    | kw1=ALTER kw2=TABLE tableIdentifier partitionSpec? kw3=COMPACT
    | kw1=ALTER kw2=TABLE tableIdentifier partitionSpec? kw3=CONCATENATE
    | kw1=ALTER kw2=TABLE tableIdentifier partitionSpec? kw3=SET kw4=FILEFORMAT
    | kw1=ALTER kw2=TABLE tableIdentifier partitionSpec? kw3=REPLACE kw4=COLUMNS
    | kw1=START kw2=TRANSACTION
    | kw1=COMMIT
    | kw1=ROLLBACK
    | kw1=DFS
    ;

createTableHeader
    : CREATE TEMPORARY? EXTERNAL? TABLE (IF errorCapturingNot EXISTS)? identifierReference
    ;

replaceTableHeader
    : (CREATE OR)? REPLACE TABLE identifierReference
    ;

clusterBySpec
    : CLUSTER BY LEFT_PAREN multipartIdentifierList RIGHT_PAREN
    ;

bucketSpec
    : CLUSTERED BY identifierList
      (SORTED BY orderedIdentifierList)?
      INTO integerValue BUCKETS
    ;

skewSpec
    : SKEWED BY identifierList
      ON (constantList | nestedConstantList)
      (STORED AS DIRECTORIES)?
    ;

locationSpec
    : LOCATION stringLit
    ;

schemaBinding
    : WITH SCHEMA (BINDING | COMPENSATION | EVOLUTION | TYPE EVOLUTION)
    ;

commentSpec
    : COMMENT stringLit
    ;

singleQuery
    : query EOF
    ;

query
    : ctes? queryTerm queryOrganization
    ;

insertInto
    : INSERT (WITH SCHEMA EVOLUTION)? OVERWRITE TABLE? identifierReference optionsClause? (partitionSpec (IF errorCapturingNot EXISTS)?)?  ((BY NAME) | identifierList)? #insertOverwriteTable
    | INSERT (WITH SCHEMA EVOLUTION)? INTO TABLE? identifierReference optionsClause? partitionSpec? (IF errorCapturingNot EXISTS)? ((BY NAME) | identifierList)?   #insertIntoTable
    | INSERT (WITH SCHEMA EVOLUTION)? INTO TABLE? identifierReference tableAlias optionsClause? ((BY NAME) | identifierList)?
        REPLACE (WHERE | ON) replaceCondition=booleanExpression        #insertIntoReplaceBooleanCond
    | INSERT (WITH SCHEMA EVOLUTION)? INTO TABLE? identifierReference tableAlias optionsClause? (BY NAME)?
        REPLACE USING identifierList                                   #insertIntoReplaceUsing
    | INSERT OVERWRITE LOCAL? DIRECTORY path=stringLit rowFormat? createFileFormat?                     #insertOverwriteHiveDir
    | INSERT OVERWRITE LOCAL? DIRECTORY (path=stringLit)? tableProvider (OPTIONS options=propertyList)? #insertOverwriteDir
    ;

partitionSpecLocation
    : partitionSpec locationSpec?
    ;

partitionSpec
    : PARTITION LEFT_PAREN partitionVal (COMMA partitionVal)* RIGHT_PAREN
    ;

partitionVal
    : identifier (EQ constant)?
    | identifier EQ DEFAULT
    ;

createPipelineFlowHeader
    : CREATE FLOW flowName=identifierReference (commentSpec)? AS
    ;

namespace
    : NAMESPACE
    | DATABASE
    | SCHEMA
    ;

namespaces
    : NAMESPACES
    | DATABASES
    | SCHEMAS
    ;

variable
    : VARIABLE
    | VAR
    ;

describeFuncName
    : identifierReference
    | stringLit
    | comparisonOperator
    | arithmeticOperator
    | predicateOperator
    | shiftOperator
    | BANG
    ;

describeColName
    : nameParts+=errorCapturingIdentifier (DOT nameParts+=errorCapturingIdentifier)*
    ;

ctes
    : WITH RECURSIVE? namedQuery (COMMA namedQuery)*
    ;

namedQuery
    : name=errorCapturingIdentifier (columnAliases=identifierList)? (MAX RECURSION LEVEL integerValue)? AS? (NOT? MATERIALIZED)? LEFT_PAREN query RIGHT_PAREN
    ;

tableProvider
    : USING multipartIdentifier
    ;

createTableClauses
    :((OPTIONS options=expressionPropertyList) |
     (PARTITIONED BY partitioning=partitionFieldList) |
     skewSpec |
     clusterBySpec |
     bucketSpec |
     writeDistributionSpec |
     writeOrderingSpec |
     rowFormat |
     createFileFormat |
     locationSpec |
     commentSpec |
     collationSpec |
     (TBLPROPERTIES tableProps=propertyList))*
    ;

propertyList
    : LEFT_PAREN property (COMMA property)* RIGHT_PAREN
    ;

property
    : key=propertyKeyOrStringLit EQ value=propertyValue               #propertyWithKeyAndEquals
    | key=propertyKeyOrStringLitNoCoalesce value=propertyValue?       #propertyWithKeyNoEquals
    ;

propertyKey
    : errorCapturingIdentifier (DOT errorCapturingIdentifier)*
    ;

propertyKeyOrStringLit
    : propertyKey
    | stringLit
    ;

propertyKeyOrStringLitNoCoalesce
    : propertyKey
    | singleStringLit
    ;

propertyValue
    : INTEGER_VALUE
    | DECIMAL_VALUE
    | booleanValue
    | stringLit
    ;

expressionPropertyList
    : LEFT_PAREN expressionProperty (COMMA expressionProperty)* RIGHT_PAREN
    ;

expressionProperty
    : key=propertyKeyOrStringLit EQ value=expression                  #expressionPropertyWithKeyAndEquals
    | key=propertyKeyOrStringLitNoCoalesce value=expression?          #expressionPropertyWithKeyNoEquals
    ;

constantList
    : LEFT_PAREN constant (COMMA constant)* RIGHT_PAREN
    ;

nestedConstantList
    : LEFT_PAREN constantList (COMMA constantList)* RIGHT_PAREN
    ;

createFileFormat
    : STORED AS fileFormat
    | STORED BY storageHandler
    ;

fileFormat
    : INPUTFORMAT inFmt=stringLit OUTPUTFORMAT outFmt=stringLit    #tableFileFormat
    | simpleIdentifier                                             #genericFileFormat
    ;

storageHandler
    : stringLit (WITH SERDEPROPERTIES propertyList)?
    ;

resource
    : simpleIdentifier stringLit
    ;

dmlStatementNoWith
    : insertInto (query | LEFT_PAREN query RIGHT_PAREN queryAlias=tableAlias)      #singleInsertQuery
    | fromClause multiInsertQueryBody+                                             #multiInsertQuery
    | DELETE FROM identifierReference tableAlias optionsClause? whereClause?       #deleteFromTable
    | UPDATE identifierReference tableAlias optionsClause? setClause whereClause?  #updateTable
    | MERGE (WITH SCHEMA EVOLUTION)? INTO target=identifierReference targetAlias=tableAlias
        targetOptions=optionsClause?
        USING (source=identifierReference sourceOptions=optionsClause? |
          LEFT_PAREN sourceQuery=query RIGHT_PAREN) sourceAlias=tableAlias
        ON mergeCondition=booleanExpression
        matchedClause*
        notMatchedClause*
        notMatchedBySourceClause*                                                  #mergeIntoTable
    ;

autoCdcCommand
    : AUTO CDC INTO target=multipartIdentifier
        autoCdcParameters
    ;

autoCdcBody
    : AUTO CDC autoCdcParameters
    ;

autoCdcParameters
    : FROM source=relationPrimary
        KEYS LEFT_PAREN keys=identifierSeq RIGHT_PAREN
        (autoCdcDeleteClause
        | autoCdcSequenceByClause
        | autoCdcColumnsClause
        | autoCdcStoredAsClause
        | autoCdcTrackHistoryClause
        | autoCdcIgnoreNullClause)*
    ;

autoCdcDeleteClause
    : APPLY AS DELETE WHEN deleteCondition=booleanExpression
    ;

autoCdcSequenceByClause
    : SEQUENCE BY sequence=expression
    ;

autoCdcColumnsClause
    : COLUMNS (
        LEFT_PAREN columns=identifierSeq RIGHT_PAREN |
        ASTERISK EXCEPT LEFT_PAREN exceptCols=identifierSeq RIGHT_PAREN)
    ;

autoCdcStoredAsClause
    : STORED AS SCD TYPE scdType=INTEGER_VALUE
    ;

autoCdcTrackHistoryClause
    : TRACK HISTORY ON (
        LEFT_PAREN trackCols=identifierSeq RIGHT_PAREN |
        ASTERISK EXCEPT LEFT_PAREN nonTrackCols=identifierSeq RIGHT_PAREN)
    ;

autoCdcIgnoreNullClause
    : IGNORE NULL UPDATES (ON (
        LEFT_PAREN ignoreNullCols=identifierSeq RIGHT_PAREN |
        ASTERISK EXCEPT LEFT_PAREN ignoreNullExceptCols=identifierSeq RIGHT_PAREN))?
    ;

identifierReference
    : IDENTIFIER_KW LEFT_PAREN expression RIGHT_PAREN
    | multipartIdentifier
    ;

catalogIdentifierReference
    : IDENTIFIER_KW LEFT_PAREN expression RIGHT_PAREN
    | errorCapturingIdentifier
    | stringLit
    ;

queryOrganization
    : (ORDER BY order+=sortItem (COMMA order+=sortItem)*)?
      (CLUSTER BY clusterBy+=expression (COMMA clusterBy+=expression)*)?
      (DISTRIBUTE BY distributeBy+=expression (COMMA distributeBy+=expression)*)?
      (SORT BY sort+=sortItem (COMMA sort+=sortItem)*)?
      windowClause?
      (LIMIT (ALL | limit=expression))?
      (OFFSET offset=expression)?
    ;

multiInsertQueryBody
    : insertInto fromStatementBody
    ;

queryTerm
    : queryPrimary                                                                       #queryTermDefault
    | left=queryTerm {legacy_setops_precedence_enabled}?
        operator=(INTERSECT | UNION | EXCEPT | SETMINUS) setQuantifier? right=queryTerm  #setOperation
    | left=queryTerm {!legacy_setops_precedence_enabled}?
        operator=INTERSECT setQuantifier? right=queryTerm                                #setOperation
    | left=queryTerm {!legacy_setops_precedence_enabled}?
        operator=(UNION | EXCEPT | SETMINUS) setQuantifier? right=queryTerm              #setOperation
    | left=queryTerm OPERATOR_PIPE operatorPipeRightSide                                 #operatorPipeStatement
    | left=queryTerm {isOperatorPipeStart()}? PIPE operatorPipeRightSide                 #operatorPipeStatement
    ;

queryPrimary
    : querySpecification                                                    #queryPrimaryDefault
    | fromStatement                                                         #fromStmt
    | TABLE identifierReference                                             #table
    | inlineTable                                                           #inlineTableDefault1
    | LEFT_PAREN query RIGHT_PAREN                                          #subquery
    ;

sortItem
    : expression ordering=(ASC | DESC)? (NULLS nullOrder=(LAST | FIRST))?
    ;

fromStatement
    : fromClause fromStatementBody*
    ;

fromStatementBody
    : transformClause
      whereClause?
      queryOrganization
    | selectClause
      lateralView*
      whereClause?
      aggregationClause?
      havingClause?
      windowClause?
      qualifyClause?
      queryOrganization
    ;

querySpecification
    : transformClause
      fromClause?
      lateralView*
      whereClause?
      aggregationClause?
      havingClause?
      windowClause?                                                         #transformQuerySpecification
    | selectClause
      fromClause?
      lateralView*
      whereClause?
      aggregationClause?
      havingClause?
      windowClause?
      qualifyClause?                                                        #regularQuerySpecification
    ;

transformClause
    : (SELECT kind=TRANSFORM LEFT_PAREN setQuantifier? expressionSeq RIGHT_PAREN
            | kind=MAP setQuantifier? expressionSeq
            | kind=REDUCE setQuantifier? expressionSeq)
      inRowFormat=rowFormat?
      (RECORDWRITER recordWriter=stringLit)?
      USING script=stringLit
      (AS (identifierSeq | colTypeList | (LEFT_PAREN (identifierSeq | colTypeList) RIGHT_PAREN)))?
      outRowFormat=rowFormat?
      (RECORDREADER recordReader=stringLit)?
    ;

selectClause
    : SELECT (hints+=hint)* setQuantifier? namedExpressionSeq
    ;

setClause
    : SET assignmentList
    ;

matchedClause
    : WHEN MATCHED (AND matchedCond=booleanExpression)? THEN matchedAction
    ;
notMatchedClause
    : WHEN errorCapturingNot MATCHED (BY TARGET)? (AND notMatchedCond=booleanExpression)? THEN notMatchedAction
    ;

notMatchedBySourceClause
    : WHEN errorCapturingNot MATCHED BY SOURCE (AND notMatchedBySourceCond=booleanExpression)? THEN notMatchedBySourceAction
    ;

matchedAction
    : DELETE
    | UPDATE SET ASTERISK
    | UPDATE SET assignmentList
    ;

notMatchedAction
    : INSERT ASTERISK
    | INSERT LEFT_PAREN columns=multipartIdentifierList RIGHT_PAREN
        VALUES LEFT_PAREN expression (COMMA expression)* RIGHT_PAREN
    ;

notMatchedBySourceAction
    : DELETE
    | UPDATE SET assignmentList
    ;

exceptClause
    : EXCEPT LEFT_PAREN exceptCols=multipartIdentifierList RIGHT_PAREN
    ;

assignmentList
    : assignment (COMMA assignment)*
    ;

assignment
    : key=multipartIdentifier EQ value=expression
    ;

whereClause
    : WHERE booleanExpression
    ;

havingClause
    : HAVING booleanExpression
    ;

qualifyClause
    : QUALIFY booleanExpression
    ;

hint
    : HENT_START hintStatements+=hintStatement (COMMA? hintStatements+=hintStatement)* HENT_END
    ;

hintStatement
    : hintName=simpleIdentifier
    | hintName=simpleIdentifier LEFT_PAREN parameters+=primaryExpression (COMMA parameters+=primaryExpression)* RIGHT_PAREN
    ;

fromClause
    : FROM relation (COMMA relation)* lateralView* pivotClause? unpivotClause?
    ;

temporalClause
    : FOR? (SYSTEM_VERSION | VERSION) AS OF version
    | FOR? (SYSTEM_TIME | TIMESTAMP) AS OF timestamp=valueExpression
    ;

changesClause
    : CHANGES FROM (SYSTEM_VERSION | VERSION) startingVersion=version (INCLUSIVE | startExclusive=EXCLUSIVE)?
        (TO (SYSTEM_VERSION | VERSION) endingVersion=version (INCLUSIVE | endExclusive=EXCLUSIVE)?)?
    | CHANGES FROM (SYSTEM_TIME | TIMESTAMP) startingTimestamp=valueExpression (INCLUSIVE | startExclusive=EXCLUSIVE)?
        (TO (SYSTEM_TIME | TIMESTAMP) endingTimestamp=valueExpression (INCLUSIVE | endExclusive=EXCLUSIVE)?)?
    ;

// Like changesClause but startingVersion/startingTimestamp is optional (streaming can start
// without an explicit starting point) and there is no ending bound (streaming is open-ended).
streamChangesClause
    : CHANGES (FROM (SYSTEM_VERSION | VERSION) startingVersion=version (INCLUSIVE | startExclusive=EXCLUSIVE)?)?
    | CHANGES (FROM (SYSTEM_TIME | TIMESTAMP) startingTimestamp=valueExpression (INCLUSIVE | startExclusive=EXCLUSIVE)?)?
    ;

aggregationClause
    : GROUP BY groupingExpressionsWithGroupingAnalytics+=groupByClause
        (COMMA groupingExpressionsWithGroupingAnalytics+=groupByClause)*
    | GROUP BY groupingExpressions+=namedExpression (COMMA groupingExpressions+=namedExpression)* (
      WITH kind=ROLLUP
    | WITH kind=CUBE
    | kind=GROUPING SETS LEFT_PAREN groupingSet (COMMA groupingSet)* RIGHT_PAREN)?
    ;

groupByClause
    : groupingAnalytics
    | expression
    ;

groupingAnalytics
    : (ROLLUP | CUBE) LEFT_PAREN groupingSet (COMMA groupingSet)* RIGHT_PAREN
    | GROUPING SETS LEFT_PAREN groupingElement (COMMA groupingElement)* RIGHT_PAREN
    ;

groupingElement
    : groupingAnalytics
    | groupingSet
    ;

groupingSet
    : LEFT_PAREN (expression (COMMA expression)*)? RIGHT_PAREN
    | expression
    ;

// TODO(SPARK-61976): The trailing alias still consumes a following join keyword, such as LEFT,
// as an alias in the default keyword mode.
pivotClause
    : PIVOT LEFT_PAREN aggregates=namedExpressionSeq FOR pivotColumn IN LEFT_PAREN pivotValues+=pivotValue (COMMA pivotValues+=pivotValue)* RIGHT_PAREN RIGHT_PAREN (AS? errorCapturingIdentifier)?
    ;

pivotColumn
    : identifiers+=errorCapturingIdentifier
    | LEFT_PAREN identifiers+=errorCapturingIdentifier (COMMA identifiers+=errorCapturingIdentifier)* RIGHT_PAREN
    ;

pivotValue
    : expression (AS? errorCapturingIdentifier)?
    ;

// TODO(SPARK-61976): The trailing alias still consumes a following join keyword, such as LEFT,
// as an alias in the default keyword mode.
unpivotClause
    : UNPIVOT nullOperator=unpivotNullClause? LEFT_PAREN
        operator=unpivotOperator
      RIGHT_PAREN (AS? errorCapturingIdentifier)?
    ;

unpivotNullClause
    : (INCLUDE | EXCLUDE) NULLS
    ;

unpivotOperator
    : (unpivotSingleValueColumnClause | unpivotMultiValueColumnClause)
    ;

unpivotSingleValueColumnClause
    : unpivotValueColumn FOR unpivotNameColumn IN LEFT_PAREN unpivotColumns+=unpivotColumnAndAlias (COMMA unpivotColumns+=unpivotColumnAndAlias)* RIGHT_PAREN
    ;

unpivotMultiValueColumnClause
    : LEFT_PAREN unpivotValueColumns+=unpivotValueColumn (COMMA unpivotValueColumns+=unpivotValueColumn)* RIGHT_PAREN
      FOR unpivotNameColumn
      IN LEFT_PAREN unpivotColumnSets+=unpivotColumnSet (COMMA unpivotColumnSets+=unpivotColumnSet)* RIGHT_PAREN
    ;

unpivotColumnSet
    : LEFT_PAREN unpivotColumns+=unpivotColumn (COMMA unpivotColumns+=unpivotColumn)* RIGHT_PAREN unpivotAlias?
    ;

unpivotValueColumn
    : identifier
    ;

unpivotNameColumn
    : identifier
    ;

unpivotColumnAndAlias
    : unpivotColumn unpivotAlias?
    ;

unpivotColumn
    : multipartIdentifier
    ;

unpivotAlias
    : AS? errorCapturingIdentifier
    ;

binByClause
    : BIN BY LEFT_PAREN
        RANGE rangeStart=multipartIdentifier TO rangeEnd=multipartIdentifier
        BIN WIDTH binWidth=expression
        (ALIGN TO origin=expression)?
        DISTRIBUTE UNIFORM LEFT_PAREN
          distributeCol+=multipartIdentifier
          (COMMA distributeCol+=multipartIdentifier)* RIGHT_PAREN
        (BIN_START AS binStartAlias=errorCapturingIdentifier)?
        (BIN_END AS binEndAlias=errorCapturingIdentifier)?
        (BIN_DISTRIBUTE_RATIO AS binRatioAlias=errorCapturingIdentifier)?
      RIGHT_PAREN (AS? tblAlias=strictIdentifier)?
    ;

gapFillClause
    : GAP FILL LEFT_PAREN
        (PARTITION BY partitionCol+=multipartIdentifier
          (COMMA partitionCol+=multipartIdentifier)*)?
        ORDER BY timeCol=multipartIdentifier
        BIN WIDTH binWidth=expression
        (ALIGN TO origin=expression
          | RANGE BETWEEN rangeStart=valueExpression AND rangeEnd=valueExpression
          | gapFillFillClause
          | MAX GAP maxGap=expression
          | BIN_START (AS binStartAlias=errorCapturingIdentifier)?
          | IS_GENERATED (AS isGeneratedAlias=errorCapturingIdentifier)?
        )*
      RIGHT_PAREN (AS? tblAlias=strictIdentifier)?
    ;

gapFillFillClause
    : FILL LEFT_PAREN fillColumns+=gapFillColumn (COMMA fillColumns+=gapFillColumn)* RIGHT_PAREN
    ;

gapFillColumn
    : multipartIdentifier gapFillMethod
    ;

gapFillMethod
    : LINEAR
    | FFILL
    | FORWARD FILL
    | BFILL
    | BACKWARD FILL
    | CONSTANT fillValue=expression
    | NULL
    ;

lateralView
    : LATERAL VIEW (OUTER)? qualifiedName LEFT_PAREN (expression (COMMA expression)*)? RIGHT_PAREN tblName=identifier (AS? colName+=identifier (COMMA colName+=identifier)*)?
    ;

watermarkClause
    : WATERMARK colName=namedExpression DELAY OF delay=interval
    ;

setQuantifier
    : DISTINCT
    | ALL
    ;

relation
    : LATERAL? relationPrimary relationExtension*
    ;

relationExtension
    : joinRelation
    | pivotClause
    | unpivotClause
    | binByClause
    | gapFillClause
    ;

joinRelation
    : (joinType) JOIN LATERAL? right=relationPrimary joinPostfix?
    | NATURAL joinType JOIN LATERAL? right=relationPrimary
    | asofJoinType ASOF JOIN right=relationPrimary asofJoinCriteria
    ;

asofJoinType
    : INNER?
    | LEFT OUTER?
    ;

joinPostfix
    : joinCriteria
    | nearestByClause
    ;

// MATCH_CONDITION is required for an ASOF join, but it is optional here so that omitting it
// reaches the AST builder, which reports that it is missing, instead of failing as a generic
// syntax error.
asofJoinCriteria
    : ( MATCH_CONDITION LEFT_PAREN matchExpr=booleanExpression RIGHT_PAREN )?
      ( ON onExpr=booleanExpression | USING identifierList )?
    ;

joinType
    : INNER?
    | CROSS
    | LEFT OUTER?
    | LEFT? SEMI
    | RIGHT OUTER?
    | FULL OUTER?
    | LEFT? ANTI
    ;

joinCriteria
    : ON booleanExpression
    | USING identifierList
    ;

nearestByClause
    : (APPROX | EXACT) NEAREST num=INTEGER_VALUE? BY (DISTANCE | SIMILARITY) expression
    ;

sample
    : TABLESAMPLE (sampleType=(SYSTEM | BERNOULLI))?
      LEFT_PAREN sampleMethod? RIGHT_PAREN
      (REPEATABLE LEFT_PAREN seed=integerValue RIGHT_PAREN)?
    ;

sampleMethod
    : negativeSign=MINUS? (integerValue | DECIMAL_VALUE) PERCENTLIT   #sampleByPercentile
    | expression ROWS                                                             #sampleByRows
    | sampleType=BUCKET numerator=integerValue OUT OF denominator=integerValue
        (ON (identifier | qualifiedName LEFT_PAREN RIGHT_PAREN))?                 #sampleByBucket
    | bytes=expression                                                            #sampleByBytes
    ;

identifierList
    : LEFT_PAREN identifierSeq RIGHT_PAREN
    ;

identifierSeq
    : ident+=errorCapturingIdentifier (COMMA ident+=errorCapturingIdentifier)*
    ;

orderedIdentifierList
    : LEFT_PAREN orderedIdentifier (COMMA orderedIdentifier)* RIGHT_PAREN
    ;

orderedIdentifier
    : ident=errorCapturingIdentifier ordering=(ASC | DESC)?
    ;

identifierCommentList
    : LEFT_PAREN identifierComment (COMMA identifierComment)* RIGHT_PAREN
    ;

identifierComment
    : identifier commentSpec?
    ;

relationPrimary
    : STREAM (multipartIdentifier | LEFT_PAREN multipartIdentifier RIGHT_PAREN)
      streamChangesClause? optionsClause?
      identifiedByClause? watermarkClause? tableAlias       #streamRelation
    | STREAM (tableFunctionCall | LEFT_PAREN tableFunctionCall RIGHT_PAREN)
      identifiedByClause? watermarkClause? tableAlias       #streamRelation
    | identifierReference changesClause
      optionsClause? tableAlias                             #changelogTableName
    | temporalTableIdentifierReference temporalClause?
      optionsClause? sample? watermarkClause? tableAlias    #tableName
    | LEFT_PAREN query RIGHT_PAREN sample? watermarkClause?
      tableAlias                                            #aliasedQuery
    | LEFT_PAREN relation RIGHT_PAREN sample?
       watermarkClause? tableAlias                          #aliasedRelation
    | inlineTable                                           #inlineTableDefault2
    | unnest                                                #unnestTable
    | jsonTable                                             #jsonTableRelation
    | tableFunctionCallWithTrailingClauses                  #tableValuedFunction
    ;

// ANSI SQL UNNEST of one or more arrays in the FROM clause, with an optional
// trailing ordinality column (WITH ORDINALITY). Multiple arrays are expanded in
// parallel, padded with NULLs to the length of the longest array.
unnest
    : UNNEST LEFT_PAREN expression (COMMA expression)* RIGHT_PAREN
      (WITH ORDINALITY)? tableAlias
    ;

// The ANSI SQL:2016 JSON_TABLE table-valued function. Because the COLUMNS clause is not a normal
// function-argument list, it has a dedicated production rather than going through
// tableFunctionCall. Only the flat (non-NESTED) subset is currently supported.
jsonTable
    : JSON_TABLE LEFT_PAREN jsonExpr=expression COMMA rowPath=stringLit
        COLUMNS LEFT_PAREN jsonTableColumn (COMMA jsonTableColumn)* RIGHT_PAREN
        jsonTableOnErrorClause?
      RIGHT_PAREN tableAlias
    ;

jsonTableColumn
    : colName=errorCapturingIdentifier FOR ORDINALITY                           #jsonTableOrdinalityColumn
    | colName=errorCapturingIdentifier dataType
        EXISTS (PATH path=stringLit)?                                           #jsonTableExistsColumn
    | colName=errorCapturingIdentifier dataType (PATH path=stringLit)?          #jsonTableValueColumn
    ;

jsonTableOnErrorClause
    : (NULL | ERROR) ON ERROR
    ;

optionsClause
    : WITH options=propertyList
    ;

// Clause for naming streaming sources with IDENTIFIED BY
identifiedByClause
    : IDENTIFIED BY sourceName=errorCapturingIdentifier
    ;

// Unlike all other types of expression for relation, we do not support watermarkClause for
// inlineTable.
inlineTable
    : VALUES expression (COMMA expression)* tableAlias
    ;

functionTableSubqueryArgument
    : TABLE identifierReference tableArgumentPartitioning?
    | TABLE LEFT_PAREN identifierReference RIGHT_PAREN tableArgumentPartitioning?
    | TABLE LEFT_PAREN query RIGHT_PAREN tableArgumentPartitioning?
    ;

tableArgumentPartitioning
    : ((WITH SINGLE PARTITION)
        | ((PARTITION | DISTRIBUTE) BY
            (((LEFT_PAREN partition+=expression (COMMA partition+=expression)* RIGHT_PAREN))
            | (expression (COMMA invalidMultiPartitionExpression=expression)+)
            | partition+=expression)))
      ((ORDER | SORT) BY
        (((LEFT_PAREN sortItem (COMMA sortItem)* RIGHT_PAREN)
        | (sortItem (COMMA invalidMultiSortItem=sortItem)+)
        | sortItem)))?
    ;

functionTableNamedArgumentExpression
    : key=identifier FAT_ARROW table=functionTableSubqueryArgument
    ;

functionTableReferenceArgument
    : functionTableSubqueryArgument
    | functionTableNamedArgumentExpression
    ;

functionTableArgument
    : functionTableReferenceArgument
    | functionArgument
    ;

// A table function call including opening and closing parentheses.
tableFunctionCall
    : funcName=functionName LEFT_PAREN
      (functionTableArgument (COMMA functionTableArgument)*)?
      RIGHT_PAREN
    ;

// A table function call with optional trailing clauses. The identifiedByClause is parsed here so
// that the AST builder can reject it with a tailored error for non-streaming TVFs. It must come
// before watermarkClause and tableAlias to avoid ambiguity (since IDENTIFIED is non-reserved).
tableFunctionCallWithTrailingClauses
    : tableFunctionCall identifiedByClause? watermarkClause? tableAlias
    ;

tableAlias
    : ({!isAsofJoinAhead()}? AS? strictIdentifier identifierList?)?
    ;

rowFormat
    : ROW FORMAT SERDE name=stringLit (WITH SERDEPROPERTIES props=propertyList)?       #rowFormatSerde
    | ROW FORMAT DELIMITED
      (FIELDS TERMINATED BY fieldsTerminatedBy=stringLit (ESCAPED BY escapedBy=stringLit)?)?
      (COLLECTION ITEMS TERMINATED BY collectionItemsTerminatedBy=stringLit)?
      (MAP KEYS TERMINATED BY keysTerminatedBy=stringLit)?
      (LINES TERMINATED BY linesSeparatedBy=stringLit)?
      (NULL DEFINED AS nullDefinedAs=stringLit)?                                       #rowFormatDelimited
    ;

multipartIdentifierList
    : multipartIdentifier (COMMA multipartIdentifier)*
    ;

multipartIdentifier
    : parts+=errorCapturingIdentifier (DOT parts+=errorCapturingIdentifier)*
    ;

multipartIdentifierPropertyList
    : multipartIdentifierProperty (COMMA multipartIdentifierProperty)*
    ;

multipartIdentifierProperty
    : multipartIdentifier (OPTIONS options=propertyList)?
    ;

tableIdentifier
    : (db=errorCapturingIdentifier DOT)? table=errorCapturingIdentifier
    ;

temporalTableIdentifier
    : id=multipartIdentifier AT_SIGN timestamp=INTEGER_VALUE
    | id=multipartIdentifier AT_VERSION version
    | id=multipartIdentifier
    ;

temporalTableIdentifierReference
    : identifierReference AT_SIGN timestamp=INTEGER_VALUE
    | identifierReference AT_VERSION version
    | identifierReference
    ;

functionIdentifier
    : (db=errorCapturingIdentifier DOT)? function=errorCapturingIdentifier
    ;

namedExpression
    : expression (AS? (name=errorCapturingIdentifier | identifierList))?
    ;

namedExpressionSeq
    : namedExpression (COMMA namedExpression)*
    ;

partitionFieldList
    : LEFT_PAREN fields+=partitionField (COMMA fields+=partitionField)* RIGHT_PAREN
    ;

partitionField
    : transform  #partitionTransform
    | colType    #partitionColumn
    ;

transform
    : qualifiedName                                                                             #identityTransform
    | transformName=identifier
      LEFT_PAREN argument+=transformArgument (COMMA argument+=transformArgument)* RIGHT_PAREN   #applyTransform
    ;

transformArgument
    : qualifiedName
    | constant
    ;

writeDistributionSpec
    : DISTRIBUTED BY PARTITION
    ;

writeOrderingSpec
    : LOCALLY? ORDERED BY writeOrder
    | UNORDERED
    ;

writeOrder
    : fields+=writeOrderField (COMMA fields+=writeOrderField)*
    | LEFT_PAREN fields+=writeOrderField (COMMA fields+=writeOrderField)* RIGHT_PAREN
    ;

writeOrderField
    : transform direction=(ASC | DESC)? (NULLS nullOrder=(FIRST | LAST))?
    ;

expression
    : booleanExpression
    ;

namedArgumentExpression
    : key=identifier FAT_ARROW value=expression
    ;

functionArgument
    : expression
    | namedArgumentExpression
    ;

// Kept out of `primaryExpression` so its generated method stays under the JIT size limit.
functionArgumentOrder
    : ORDER BY sortItem (COMMA sortItem)*
    ;

expressionSeq
    : expression (COMMA expression)*
    ;

booleanExpression
    : (NOT | BANG) booleanExpression                               #logicalNot
    | EXISTS LEFT_PAREN query RIGHT_PAREN                          #exists
    | valueExpression predicate?                                   #predicated
    | left=booleanExpression operator=AND right=booleanExpression  #logicalBinary
    | left=booleanExpression operator=OR right=booleanExpression   #logicalBinary
    ;

predicate
    : errorCapturingNot? kind=BETWEEN lower=valueExpression AND upper=valueExpression
    | errorCapturingNot? kind=IN (LEFT_PAREN RIGHT_PAREN | LEFT_PAREN expression (COMMA expression)* RIGHT_PAREN)
    | errorCapturingNot? kind=IN LEFT_PAREN query RIGHT_PAREN
    | errorCapturingNot? kind=RLIKE pattern=valueExpression
    | errorCapturingNot? kind=(LIKE | ILIKE) quantifier=(ANY | SOME | ALL) (LEFT_PAREN RIGHT_PAREN | LEFT_PAREN expression (COMMA expression)* RIGHT_PAREN)
    | errorCapturingNot? kind=(LIKE | ILIKE) pattern=valueExpression (ESCAPE escapeChar=stringLit)?
    | IS errorCapturingNot? kind=NULL
    | IS errorCapturingNot? kind=(TRUE | FALSE | UNKNOWN)
    | IS errorCapturingNot? kind=DISTINCT FROM right=valueExpression
    ;

errorCapturingNot
    : NOT
    | BANG
    ;

valueExpression
    : primaryExpression                                                                      #valueExpressionDefault
    | operator=(MINUS | PLUS | TILDE) valueExpression                                        #arithmeticUnary
    | left=valueExpression operator=(ASTERISK | SLASH | PERCENT | DIV) right=valueExpression #arithmeticBinary
    | left=valueExpression operator=(PLUS | MINUS | CONCAT_PIPE) right=valueExpression       #arithmeticBinary
    | left=valueExpression shiftOperator right=valueExpression                               #shiftExpression
    | left=valueExpression operator=AMPERSAND right=valueExpression                          #arithmeticBinary
    | left=valueExpression operator=HAT right=valueExpression                                #arithmeticBinary
    | left=valueExpression {!isOperatorPipeStart()}? operator=PIPE right=valueExpression     #arithmeticBinary
    | left=valueExpression comparisonOperator right=valueExpression                          #comparison
    ;

shiftOperator
    : SHIFT_LEFT
    | SHIFT_RIGHT
    | SHIFT_RIGHT_UNSIGNED
    ;

datetimeUnit
    : YEAR | QUARTER | MONTH
    | WEEK | DAY | DAYOFYEAR
    | HOUR | MINUTE | SECOND | MILLISECOND | MICROSECOND | NANOSECOND
    ;

primaryExpression
    : name=(CURRENT_DATE | CURRENT_TIMESTAMP | CURRENT_USER | USER | SESSION_USER | CURRENT_TIME | CURRENT_PATH | LOCALTIME)             #currentLike
    | name=(TIMESTAMPADD | DATEADD | DATE_ADD) LEFT_PAREN (unit=datetimeUnit | invalidUnit=stringLit) COMMA unitsAmount=valueExpression COMMA timestamp=valueExpression RIGHT_PAREN             #timestampadd
    | name=(TIMESTAMPDIFF | DATEDIFF | DATE_DIFF | TIMEDIFF) LEFT_PAREN (unit=datetimeUnit | invalidUnit=stringLit) COMMA startTimestamp=valueExpression COMMA endTimestamp=valueExpression RIGHT_PAREN    #timestampdiff
    | CASE whenClause+ (ELSE elseExpression=expression)? END                                   #searchedCase
    | CASE value=expression whenClause+ (ELSE elseExpression=expression)? END                  #simpleCase
    | name=(CAST | TRY_CAST) LEFT_PAREN expression AS dataType RIGHT_PAREN                     #cast
    | primaryExpression collateClause                                                      #collate
    | primaryExpression DOUBLE_COLON dataType                                                  #castByColon
    | STRUCT LEFT_PAREN (argument+=namedExpression (COMMA argument+=namedExpression)*)? RIGHT_PAREN #struct
    | objectConstructorExpression                                                              #objectConstructor
    | FIRST LEFT_PAREN expression (IGNORE NULLS)? RIGHT_PAREN                                  #first
    | ANY_VALUE LEFT_PAREN expression (IGNORE NULLS)? RIGHT_PAREN                              #any_value
    | LAST LEFT_PAREN expression (IGNORE NULLS)? RIGHT_PAREN                                   #last
    | POSITION LEFT_PAREN substr=valueExpression IN str=valueExpression RIGHT_PAREN            #position
    | JSON_VALUE LEFT_PAREN jsonExpr=valueExpression COMMA path=stringLit
      (RETURNING returning=dataType)?
      (emptyBehavior=jsonValueBehavior ON EMPTY)?
      (errorBehavior=jsonValueBehavior ON ERROR)? RIGHT_PAREN                                  #jsonValue
    | JSON_EXISTS LEFT_PAREN jsonExpr=valueExpression COMMA path=stringLit
      (errorBehavior=jsonExistsErrorBehavior ON ERROR)? RIGHT_PAREN                             #jsonExists
    | JSON_QUERY LEFT_PAREN jsonExpr=valueExpression COMMA path=stringLit
      (RETURNING returning=dataType)?
      wrapper=jsonQueryArrayWrapper?
      quotes=jsonQueryQuotes?
      (emptyBehavior=jsonQueryBehavior ON EMPTY)?
      (errorBehavior=jsonQueryBehavior ON ERROR)? RIGHT_PAREN                                  #jsonQuery
    | JSON_ARRAY LEFT_PAREN
      (values+=jsonArrayValue (COMMA values+=jsonArrayValue)*)?
      (nullBehavior=jsonConstructorNullBehavior ON NULL)?
      (RETURNING returning=dataType)?
      RIGHT_PAREN                                  #jsonArray
    | jsonObjectConstructor                                                                    #jsonObject
    | constant                                                                                 #constantDefault
    | ASTERISK exceptClause?                                                                   #star
    | qualifiedName DOT ASTERISK exceptClause?                                                 #star
    | col=primaryExpression {!isJsonObjectColonSeparator()}?
      COLON path=semiStructuredExtractionPath                                                  #semiStructuredExtract
    | LEFT_PAREN namedExpression (COMMA namedExpression)+ RIGHT_PAREN                          #rowConstructor
    | LEFT_PAREN query RIGHT_PAREN                                                             #subqueryExpression
    | functionName LEFT_PAREN (setQuantifier? argument+=functionArgument
       (COMMA argument+=functionArgument)* functionArgumentOrder?)? RIGHT_PAREN
       (WITHIN GROUP LEFT_PAREN ORDER BY sortItem (COMMA sortItem)* RIGHT_PAREN)?
       (FILTER LEFT_PAREN WHERE where=booleanExpression RIGHT_PAREN)?
       (nullsOption=(IGNORE | RESPECT) NULLS)? ( OVER windowSpec)?                             #functionCall
    | identifier ARROW expression                                                              #lambda
    | LEFT_PAREN identifier (COMMA identifier)+ RIGHT_PAREN ARROW expression                   #lambda
    | value=primaryExpression LEFT_BRACKET index=valueExpression RIGHT_BRACKET                 #subscript
    | identifier optionalMarker=QUESTION_WITH_OPTIONAL_REFERENCES?                            #columnReference
    | IDENTIFIER_KW LEFT_PAREN expression RIGHT_PAREN QUESTION_WITH_OPTIONAL_REFERENCES         #optionalIdentifierClause
    | base=primaryExpression DOT fieldName=identifier
      optionalMarker=QUESTION_WITH_OPTIONAL_REFERENCES?                                        #dereference
    | LEFT_PAREN expression RIGHT_PAREN                                                        #parenthesizedExpression
    | EXTRACT LEFT_PAREN field=simpleIdentifier FROM source=valueExpression RIGHT_PAREN              #extract
    | (SUBSTR | SUBSTRING) LEFT_PAREN str=valueExpression (FROM | COMMA) pos=valueExpression
      ((FOR | COMMA) len=valueExpression)? RIGHT_PAREN                                         #substring
    | TRIM LEFT_PAREN trimOption=(BOTH | LEADING | TRAILING)? (trimStr=valueExpression)?
       FROM srcStr=valueExpression RIGHT_PAREN                                                 #trim
    | overlayExpression                                                                        #overlay
    ;

// Kept out of `primaryExpression` so its generated method stays under the JIT size limit: the
// optional `?` after a column reference and a dereferenced field (`#columnReference`,
// `#dereference`) and the `#optionalIdentifierClause` alternative, an IDENTIFIER clause with any
// expression as the name of a column that is a `#functionCall` without the `?`, are inlined there
// instead of being rules of their own, because a rule of their own would cost every column
// reference a rule invocation. The marker alternatives themselves still cost a lookahead check,
// which every parse pays, with optional references enabled or not: from about 2% of the parse
// time of the TPC-DS queries to about 9% for a statement with 1,000 nested field references.
// Keeping them out of parses without optional references would take a second generated parser
// for the parse with them, whose contexts `AstBuilder` cannot visit and whose grammar would have
// to accept every statement without `?` exactly as this one does.
overlayExpression
    : OVERLAY LEFT_PAREN input=valueExpression PLACING replace=valueExpression
      FROM position=valueExpression (FOR length=valueExpression)? RIGHT_PAREN
    ;

// Kept out of `primaryExpression` so its generated method stays under the JIT size limit. The form
// `OBJECT(name, value, ...)` and the empty `OBJECT()` are ordinary function calls.
objectConstructorExpression
    : OBJECT LEFT_PAREN values+=expression AS names+=errorCapturingIdentifier
      (COMMA values+=expression AS names+=errorCapturingIdentifier)* RIGHT_PAREN
    ;

// The behavior selected by a JSON_VALUE `... ON EMPTY` / `... ON ERROR` clause. NULL and ERROR are
// keywords; DEFAULT carries an expression evaluated in place of the missing/erroring value.
jsonValueBehavior
    : NULL                                                                                     #jsonValueBehaviorNull
    | ERROR                                                                                     #jsonValueBehaviorError
    | DEFAULT defaultExpr=expression                                                            #jsonValueBehaviorDefault
    ;

// The behavior selected by a JSON_EXISTS `... ON ERROR` clause: the boolean (or UNKNOWN, i.e. a
// BOOLEAN NULL) to produce when the input is not a single well-formed JSON value.
jsonExistsErrorBehavior
    : TRUE
    | FALSE
    | UNKNOWN
    | ERROR
    ;

// The JSON_QUERY array-wrapper clause. `WITH [UNCONDITIONAL]` always wraps the result in `[...]`;
// `WITH CONDITIONAL` wraps only a non-array/object (scalar) result; `WITHOUT` (default) never wraps.
// The `ARRAY` word is optional, matching the SQL standard (`WITH WRAPPER` == `WITH ARRAY WRAPPER`).
jsonQueryArrayWrapper
    : WITHOUT ARRAY? WRAPPER                                                                    #jsonQueryWrapperWithout
    | WITH wrapperType=(CONDITIONAL | UNCONDITIONAL)? ARRAY? WRAPPER                            #jsonQueryWrapperWith
    ;

// The JSON_QUERY quotes clause: `OMIT QUOTES` strips the surrounding quotes from a scalar string
// result; `KEEP QUOTES` (default) leaves them.
jsonQueryQuotes
    : KEEP QUOTES                                                                              #jsonQueryQuotesKeep
    | OMIT QUOTES                                                                              #jsonQueryQuotesOmit
    ;

// The behavior selected by a JSON_QUERY `... ON EMPTY` / `... ON ERROR` clause.
jsonQueryBehavior
    : NULL                                                                                     #jsonQueryBehaviorNull
    | ERROR                                                                                     #jsonQueryBehaviorError
    | EMPTY ARRAY                                                                              #jsonQueryBehaviorEmptyArray
    | EMPTY OBJECT                                                                             #jsonQueryBehaviorEmptyObject
    ;

// The behavior selected by JSON_ARRAY/JSON_OBJECT `... ON NULL` clause: NULL keeps nulls, ABSENT
// drops null elements/pairs.
jsonConstructorNullBehavior
    : NULL                                                                                     #jsonConstructorNullBehaviorNull
    | ABSENT                                                                                   #jsonConstructorNullBehaviorAbsent
    ;

// A JSON_ARRAY element. The optional `FORMAT JSON` clause marks a string argument as already-JSON
// text, so it is spliced into the array verbatim instead of being quoted as a JSON string. A
// lexically-nested JSON constructor (e.g. JSON_ARRAY(JSON_ARRAY(1))) carries this implicitly.
jsonArrayValue
    : value=expression (FORMAT JSON)?
    ;

// Kept out of `primaryExpression` so its generated method stays under the JIT size limit.
jsonObjectConstructor
    : JSON_OBJECT LEFT_PAREN (
        jsonObjectMember (COMMA jsonObjectMember)*
        | jsonObjectCommaMember (COMMA jsonObjectCommaMember)*)?
      (nullBehavior=jsonConstructorNullBehavior ON NULL)?
      (RETURNING returning=dataType)? RIGHT_PAREN
    ;

// A key-value pair in JSON_OBJECT: `key VALUE value`, `KEY key VALUE value`, or `key : value`.
// Both sides accept a full `expression` (not just `valueExpression`) so that ordinary predicates --
// e.g. `JSON_OBJECT('present' VALUE x IS NOT NULL)` -- work without parentheses, matching normal
// function-argument syntax. The optional `FORMAT JSON` clause marks a string value as already-JSON
// text to splice in raw instead of quoting; a lexically-nested JSON constructor carries it
// implicitly (see `jsonArrayValue`). The KEY form precedes the plain VALUE form (which would read
// `KEY 'k'` as a typed literal), except before a `value` identifier, so that
// `JSON_OBJECT(key VALUE value + 1)` reads `key` as the member name; the last alternative still
// accepts `KEY value VALUE ...`. The leading `KEY` is also skipped when the next token continues it
// as an operand (e.g. `key + 1 VALUE v`), so a `key` column is read as the key, not the keyword.
jsonObjectMember
    : {_input.LA(2) != VALUE && !jsonOptionalKeyFollowsOperand(_input.LA(2))}?
      KEY keyExpr=expression VALUE valueExpr=expression (FORMAT JSON)?
    | keyExpr=expression VALUE valueExpr=expression (FORMAT JSON)?
    | colonKey=jsonObjectColonKey COLON valueExpr=expression (FORMAT JSON)?
    | KEY keyExpr=expression VALUE valueExpr=expression (FORMAT JSON)?
    ;

// The key of a `key : value` member. A top-level `:` after the key's first token ends the key, so
// `JSON_OBJECT(k: v:x)` is key `k` with value `v:x`. A key that is itself an extraction, or that
// coalesces a trailing named parameter marker (`'k' :p`), needs parentheses -- `(v:x) : 1`,
// `('k' :p) : 1` -- or the VALUE form, else the key's own `:` reads as the member separator.
jsonObjectColonKey
    : keyExpr=expression
    ;

// Compatibility form used by systems such as MySQL: `JSON_OBJECT(key, value[, key, value]...)`.
// Kept as a separate alternative from `jsonObjectMember` because COMMA is both the key/value
// separator inside a member and the separator between members.
//
// The `jsonObjectMember` (colon/VALUE) list is listed first in `#jsonObject`, so when a token
// stream matches both forms the colon-member reading wins. This only overlaps when a comma-form
// argument itself contains a `:` extraction, e.g. `JSON_OBJECT(v:k, v:x)`: this parses as the two
// colon members `v:k` and `v:x` (the natural reading), not as one comma-form pair. To force the
// comma form on colon-bearing arguments, parenthesize them: `JSON_OBJECT((v:k), (v:x))`.
jsonObjectCommaMember
    : keyExpr=expression COMMA valueExpr=expression
    ;

semiStructuredExtractionPath
    : jsonPathFirstPart (jsonPathParts)*
    ;

jsonPathIdentifier
    : identifier
    | BACKQUOTED_IDENTIFIER
    ;

jsonPathBracketedIdentifier
    : LEFT_BRACKET stringLit RIGHT_BRACKET
    ;

jsonPathFirstPart
    : jsonPathIdentifier
    | jsonPathBracketedIdentifier
    | LEFT_BRACKET integerValue RIGHT_BRACKET
    | LEFT_BRACKET ASTERISK RIGHT_BRACKET
    ;

jsonPathParts
    : DOT jsonPathIdentifier
    | jsonPathBracketedIdentifier
    | LEFT_BRACKET integerValue RIGHT_BRACKET
    | LEFT_BRACKET ASTERISK RIGHT_BRACKET
    | LEFT_BRACKET identifier RIGHT_BRACKET
    ;

literalType
    : DATE
    | TIME
    | TIMESTAMP | TIMESTAMP_LTZ | TIMESTAMP_NTZ
    | INTERVAL
    | BINARY_HEX
    | UUID
    | unsupportedType=identifier
    ;

constant
    : NULL                                                                                     #nullLiteral
    | (QUESTION | QUESTION_WITH_OPTIONAL_REFERENCES)                                           #posParameterLiteral
    | namedParameterMarker optionalMarker=QUESTION_WITH_OPTIONAL_REFERENCES?                   #namedParameterLiteral
    | interval                                                                                 #intervalLiteral
    | literalType singleStringLitWithoutMarker                                                     #typeConstructor
    | number                                                                                   #numericLiteral
    | booleanValue                                                                             #booleanLiteral
    | stringLit                                                                                #stringLiteral
    ;

namedParameterMarker
    : COLON simpleIdentifier
    ;
comparisonOperator
    : EQ | NEQ | NEQJ | LT | LTE | GT | GTE | NSEQ
    ;

arithmeticOperator
    : PLUS | MINUS | ASTERISK | SLASH | PERCENT | DIV | TILDE | AMPERSAND | PIPE | CONCAT_PIPE | HAT
    ;

predicateOperator
    : OR | AND | IN | NOT
    ;

booleanValue
    : TRUE | FALSE
    ;

interval
    : INTERVAL (errorCapturingMultiUnitsInterval | errorCapturingUnitToUnitInterval)
    ;

errorCapturingMultiUnitsInterval
    : body=multiUnitsInterval unitToUnitInterval?
    ;

multiUnitsInterval
    : (intervalValue unit+=unitInMultiUnits)+
    ;

errorCapturingUnitToUnitInterval
    : body=unitToUnitInterval (error1=multiUnitsInterval | error2=unitToUnitInterval)?
    ;

unitToUnitInterval
    : value=intervalValue from=unitInUnitToUnit TO to=unitInUnitToUnit
    ;

intervalValue
    : (PLUS | MINUS)?
      (INTEGER_VALUE | DECIMAL_VALUE | stringLit)
    ;

unitInMultiUnits
    : NANOSECOND | NANOSECONDS | MICROSECOND | MICROSECONDS | MILLISECOND | MILLISECONDS
    | SECOND | SECONDS | MINUTE | MINUTES | HOUR | HOURS | DAY | DAYS | WEEK | WEEKS
    | MONTH | MONTHS | YEAR | YEARS
    ;

unitInUnitToUnit
    : SECOND | MINUTE | HOUR | DAY | MONTH | YEAR
    ;

colPosition
    : position=FIRST | position=AFTER afterCol=errorCapturingIdentifier
    ;

collationSpec
    : DEFAULT COLLATION collationName=identifier
    ;

collateClause
    : COLLATE collationName=multipartIdentifier
    ;

nonTrivialPrimitiveType
    : STRING collateClause?
    | (CHARACTER | CHAR) (LEFT_PAREN length=integerValue RIGHT_PAREN)? collateClause?
    | VARCHAR (LEFT_PAREN length=integerValue RIGHT_PAREN)? collateClause?
    | (DECIMAL | DEC | NUMERIC)
        (LEFT_PAREN precision=integerValue (COMMA scale=integerValue)? RIGHT_PAREN)?
    | INTERVAL
        (fromYearMonth=(YEAR | MONTH) (TO to=MONTH)? |
         fromDayTime=(DAY | HOUR | MINUTE | SECOND) (TO to=(HOUR | MINUTE | SECOND))?)?
    | TIMESTAMP (LEFT_PAREN precision=integerValue RIGHT_PAREN)?
        (withLocalTimeZone | withoutTimeZone)?
    | TIMESTAMP_LTZ (LEFT_PAREN precision=integerValue RIGHT_PAREN)?
    | TIMESTAMP_NTZ (LEFT_PAREN precision=integerValue RIGHT_PAREN)?
    | TIME (LEFT_PAREN precision=integerValue RIGHT_PAREN)? (withoutTimeZone)?
    | GEOGRAPHY LEFT_PAREN (srid=integerValue | any=ANY) RIGHT_PAREN
    | GEOMETRY LEFT_PAREN (srid=integerValue | any=ANY) RIGHT_PAREN
    | {file_type_enabled}? FILE (fileTypeMode=EXTERNAL)?
    ;

trivialPrimitiveType
    : BOOLEAN
    | TINYINT | BYTE
    | SMALLINT | SHORT
    | INT | INTEGER
    | BIGINT | LONG
    | FLOAT | REAL
    | DOUBLE
    | DATE
    | BINARY
    | VOID
    | VARIANT
    | UUID
    ;

withLocalTimeZone
    : WITH LOCAL TIME ZONE
    ;

withoutTimeZone
    : WITHOUT TIME ZONE
    ;

primitiveType
    : nonTrivialPrimitiveType
    | trivialPrimitiveType
    | unsupportedType=identifier (LEFT_PAREN integerValue(COMMA integerValue)* RIGHT_PAREN)?
    ;

dataType
    : complex=ARRAY (LT dataType GT)?                           #complexDataType
    | complex=MAP (LT dataType COMMA dataType GT)?              #complexDataType
    | complex=STRUCT ((LT complexColTypeList? GT) | NEQ {((SqlBaseLexer) getTokenStream().getTokenSource()).decComplexTypeLevelCounter();})?       #complexDataType
    | complex=OBJECT ((LT complexColTypeList? GT) | NEQ)        #complexDataType
    | {vector_type_enabled}? VECTOR LEFT_PAREN dimension=integerValue COMMA
        elementType=dataType RIGHT_PAREN                        #vectorDataType
    | primitiveType                                             #primitiveDataType
    ;

qualifiedColTypeWithPositionList
    : qualifiedColTypeWithPosition (COMMA qualifiedColTypeWithPosition)*
    ;

qualifiedColTypeWithPosition
    : name=multipartIdentifier dataType colDefinitionDescriptorWithPosition*
    ;

colDefinitionDescriptorWithPosition
    : errorCapturingNot NULL
    | defaultExpression
    | commentSpec
    | colPosition
    ;

defaultExpression
    : DEFAULT expression
    ;

variableDefaultExpression
    : (DEFAULT | EQ) expression
    ;

colTypeList
    : colType (COMMA colType)*
    ;

colType
    : colName=errorCapturingIdentifier dataType (errorCapturingNot NULL)? commentSpec?
    ;

tableElementList
    : tableElement (COMMA tableElement)*
    ;

tableElement
    : tableConstraintDefinition
    | colDefinition
    ;

colDefinitionList
    : colDefinition (COMMA colDefinition)*
    ;

colDefinition
    : colName=errorCapturingIdentifier dataType colDefinitionOption*
    ;

colDefinitionOption
    : errorCapturingNot NULL
    | defaultExpression
    | generationExpression
    | commentSpec
    | columnConstraintDefinition
    ;

generationExpression
    : GENERATED ALWAYS AS LEFT_PAREN expression RIGHT_PAREN     #generatedColumn
    | GENERATED (ALWAYS | BY DEFAULT) AS IDENTITY identityColSpec? #identityColumn
    ;

identityColSpec
    : LEFT_PAREN sequenceGeneratorOption* RIGHT_PAREN
    ;

sequenceGeneratorOption
    : START WITH start=sequenceGeneratorStartOrStep
    | INCREMENT BY step=sequenceGeneratorStartOrStep
    ;

sequenceGeneratorStartOrStep
    : MINUS? integerValue
    | MINUS? BIGINT_LITERAL
    ;

complexColTypeList
    : complexColType (COMMA complexColType)*
    ;

complexColType
    : errorCapturingIdentifier COLON? dataType (errorCapturingNot NULL)? commentSpec?
    ;

// The code literal is defined as a dollar quoted string.
// A dollar quoted string consists of
// - a begin tag which contains a dollar sign, an optional tag, and another dollar sign,
// - a string literal that is made up of arbitrary sequence of characters, and
// - an end tag which has to be exact the same as the begin tag.
// As the string literal can contain dollar signs, we add + to DOLLAR_QUOTED_STRING_BODY to avoid
// the parser eagarly matching END_DOLLAR_QUOTED_STRING when seeing a dollar sign.
codeLiteral
    : BEGIN_DOLLAR_QUOTED_STRING DOLLAR_QUOTED_STRING_BODY+ END_DOLLAR_QUOTED_STRING
    ;

routineCharacteristics
    : (routineLanguage
    | specificName
    | deterministic
    | sqlDataAccess
    | nullCall
    | commentSpec
    | collationSpec
    | rightsClause)*
    ;

routineLanguage
    : LANGUAGE (SQL | IDENTIFIER)
    ;

specificName
    : SPECIFIC specific=errorCapturingIdentifier
    ;

deterministic
    : DETERMINISTIC
    | errorCapturingNot DETERMINISTIC
    ;

sqlDataAccess
    : access=NO SQL
    | access=CONTAINS SQL
    | access=READS SQL DATA
    | access=MODIFIES SQL DATA
    ;

nullCall
    : RETURNS NULL ON NULL INPUT
    | CALLED ON NULL INPUT
    ;

rightsClause
    : SQL SECURITY INVOKER
    | SQL SECURITY DEFINER
   ;

procedureParamList
    : procedureParam (COMMA procedureParam)*
    ;

procedureParam
    : procedureParamMode? paramName=errorCapturingIdentifier dataType
        (errorCapturingNot NULL)? defaultExpression? commentSpec?
    ;

procedureParamMode
    : IN
    | INOUT
    | OUT
    ;

whenClause
    : WHEN condition=expression THEN result=expression
    ;

windowClause
    : WINDOW namedWindow (COMMA namedWindow)*
    ;

namedWindow
    : name=errorCapturingIdentifier AS windowSpec
    ;

windowSpec
    : name=errorCapturingIdentifier                         #windowRef
    | LEFT_PAREN name=errorCapturingIdentifier RIGHT_PAREN  #windowRef
    | LEFT_PAREN
      ( CLUSTER BY partition+=expression (COMMA partition+=expression)*
      | ((PARTITION | DISTRIBUTE) BY partition+=expression (COMMA partition+=expression)*)?
        ((ORDER | SORT) BY sortItem (COMMA sortItem)*)?)
      windowFrame?
      RIGHT_PAREN                                           #windowDef
    ;

windowFrame
    : frameType=RANGE start=frameBound
    | frameType=ROWS start=frameBound
    | frameType=RANGE BETWEEN start=frameBound AND end=frameBound
    | frameType=ROWS BETWEEN start=frameBound AND end=frameBound
    ;

frameBound
    : UNBOUNDED boundType=(PRECEDING | FOLLOWING)
    | boundType=CURRENT ROW
    | expression boundType=(PRECEDING | FOLLOWING)
    ;

qualifiedNameList
    : qualifiedName (COMMA qualifiedName)*
    ;

functionName
    : IDENTIFIER_KW LEFT_PAREN expression RIGHT_PAREN
    | identFunc=IDENTIFIER_KW   // IDENTIFIER itself is also a valid function name.
    | qualifiedName
    | FILTER
    | LEFT
    | RIGHT
    ;

qualifiedName
    : identifier (DOT identifier)*
    ;

// this rule is used for explicitly capturing wrong identifiers such as test-table, which should actually be `test-table`
// replace identifier with errorCapturingIdentifier where the immediate follow symbol is not an expression, otherwise
// valid expressions such as "a-b" can be recognized as an identifier
errorCapturingIdentifier
    : identifier errorCapturingIdentifierExtra
    ;

// extra left-factoring grammar
errorCapturingIdentifierExtra
    : (MINUS identifier)+    #errorIdent
    |                        #realIdent
    ;

identifier
    : strictIdentifier
    | {!SQL_standard_keyword_behavior}? strictNonReserved
    ;

// simpleIdentifier: like identifier but without IDENTIFIER('literal') support
// Use this for contexts where IDENTIFIER() syntax is not appropriate:
//   - Named parameters (:param_name)
//   - Extract field names (EXTRACT(field FROM ...))
//   - Other keyword-like or string-like uses
simpleIdentifier
    : simpleStrictIdentifier
    | {!SQL_standard_keyword_behavior}? strictNonReserved
    ;

strictIdentifier
    : IDENTIFIER              #unquotedIdentifier
    | quotedIdentifier        #quotedIdentifierAlternative
    | {!legacy_identifier_clause_only}? IDENTIFIER_KW LEFT_PAREN stringLit RIGHT_PAREN  #identifierLiteral
    | {SQL_standard_keyword_behavior}? ansiNonReserved #unquotedIdentifier
    | {!SQL_standard_keyword_behavior}? nonReserved    #unquotedIdentifier
    ;

// simpleStrictIdentifier: like strictIdentifier but without IDENTIFIER('literal') support
simpleStrictIdentifier
    : IDENTIFIER              #simpleUnquotedIdentifier
    | quotedIdentifier        #simpleQuotedIdentifierAlternative
    | {SQL_standard_keyword_behavior}? ansiNonReserved #simpleUnquotedIdentifier
    | {!SQL_standard_keyword_behavior}? nonReserved    #simpleUnquotedIdentifier
    ;

quotedIdentifier
    : BACKQUOTED_IDENTIFIER
    | {double_quoted_identifiers}? DOUBLEQUOTED_STRING
    ;

backQuotedIdentifier
    : BACKQUOTED_IDENTIFIER
    ;

number
    : {!legacy_exponent_literal_as_decimal_enabled}? MINUS? EXPONENT_VALUE #exponentLiteral
    | {!legacy_exponent_literal_as_decimal_enabled}? MINUS? DECIMAL_VALUE  #decimalLiteral
    | {legacy_exponent_literal_as_decimal_enabled}? MINUS? (EXPONENT_VALUE | DECIMAL_VALUE) #legacyDecimalLiteral
    | MINUS? INTEGER_VALUE            #integerLiteral
    | MINUS? BIGINT_LITERAL           #bigIntLiteral
    | MINUS? SMALLINT_LITERAL         #smallIntLiteral
    | MINUS? TINYINT_LITERAL          #tinyIntLiteral
    | MINUS? DOUBLE_LITERAL           #doubleLiteral
    | MINUS? FLOAT_LITERAL            #floatLiteral
    | MINUS? BIGDECIMAL_LITERAL       #bigDecimalLiteral
    ;

integerValue
    : INTEGER_VALUE                                                                          #integerVal
    | parameterMarker                                                                        #parameterIntegerValue
    ;

columnConstraintDefinition
    : (CONSTRAINT name=errorCapturingIdentifier)? columnConstraint constraintCharacteristic*
    ;

columnConstraint
    : checkConstraint
    | uniqueSpec
    | referenceSpec
    ;

tableConstraintDefinition
    : (CONSTRAINT name=errorCapturingIdentifier)? tableConstraint constraintCharacteristic*
    ;

tableConstraint
    : checkConstraint
    | uniqueConstraint
    | foreignKeyConstraint
    ;

checkConstraint
    : CHECK LEFT_PAREN (expr=booleanExpression) RIGHT_PAREN
    ;

uniqueSpec
    : UNIQUE
    | PRIMARY KEY
    ;

uniqueConstraint
    : uniqueSpec identifierList
    ;

referenceSpec
    : REFERENCES multipartIdentifier (parentColumns=identifierList)?
    ;

foreignKeyConstraint
    : FOREIGN KEY identifierList referenceSpec
    ;

constraintCharacteristic
    : enforcedCharacteristic
    | relyCharacteristic
    ;

enforcedCharacteristic
    : ENFORCED
    | NOT ENFORCED
    ;

relyCharacteristic
    : RELY
    | NORELY
    ;

alterColumnSpecList
    : alterColumnSpec (COMMA alterColumnSpec)*
    ;

alterColumnSpec
    : column=multipartIdentifier alterColumnAction?
    ;

alterColumnAction
    : TYPE dataType
    | commentSpec
    | colPosition
    | setOrDrop=(SET | DROP) errorCapturingNot NULL
    | SET defaultExpression
    | dropDefault=DROP DEFAULT
    ;

columnCommentList
    : columnComment (COMMA columnComment)*
    ;

columnComment
    : column=multipartIdentifier IS comment
    ;

// Matches exactly one string literal without coalescing or parameter markers.
// Used in type constructors where coalescing is not allowed.
singleStringLitWithoutMarker
    : STRING_LITERAL                                                                           #singleStringLiteralValue
    | {!double_quoted_identifiers}? DOUBLEQUOTED_STRING                                        #singleDoubleQuotedStringLiteralValue
    ;

// Matches one string literal or parameter marker (no coalescing).
singleStringLit
    : singleStringLitWithoutMarker
    | parameterMarker
    ;

parameterMarker
    : {parameter_substitution_enabled && !isJsonObjectColonSeparator()}? namedParameterMarker #namedParameterMarkerRule
    | {parameter_substitution_enabled}? (QUESTION | QUESTION_WITH_OPTIONAL_REFERENCES)         #positionalParameterMarkerRule
    ;

stringLit
    : singleStringLit ({!isOptionalMarkerOfNamedParameterMarker()}? singleStringLit)*
    ;

comment
    : stringLit
    | NULL
    ;

version
    : INTEGER_VALUE
    | stringLit
    ;

operatorPipeRightSide
    : selectClause aggregationClause? windowClause?
    | EXTEND extendList=namedExpressionSeq
    | SET operatorPipeSetAssignmentSeq
    | EVAL operatorPipeSetAssignmentSeq
    | DROP multipartIdentifierList
    | AS errorCapturingIdentifier
    // Note that the WINDOW clause is not allowed in the WHERE pipe operator, but we add it here in
    // the grammar simply for purposes of catching this invalid syntax and throwing a specific
    // dedicated error message.
    | whereClause windowClause?
    // The following two cases match the PIVOT or UNPIVOT clause, respectively.
    // For each one, we add the other clause as an option in order to return high-quality error
    // messages in the event that both are present (this is not allowed).
    | pivotClause unpivotClause?
    | unpivotClause pivotClause?
    | binByClause
    | gapFillClause
    | sample
    | joinRelation
    | operator=(UNION | EXCEPT | SETMINUS | INTERSECT) setQuantifier? right=queryPrimary
    | queryOrganization
    | AGGREGATE namedExpressionSeq? aggregationClause?
    ;

operatorPipeSetAssignmentSeq
    : ident+=errorCapturingIdentifier
        (DOT errorCapturingIdentifier)*  // This is invalid syntax; we just capture it here.
        EQ expression
        (COMMA ident+=errorCapturingIdentifier
          (DOT errorCapturingIdentifier)*  // This is invalid syntax; we just capture it here.
          EQ expression)*
    ;

// When `SQL_standard_keyword_behavior=true`, there are 2 kinds of keywords in Spark SQL.
// - Reserved keywords:
//     Keywords that are reserved and can't be used as identifiers for table, view, column,
//     function, alias, etc.
// - Non-reserved keywords:
//     Keywords that have a special meaning only in particular contexts and can be used as
//     identifiers in other contexts. For example, `EXPLAIN SELECT ...` is a command, but EXPLAIN
//     can be used as identifiers in other places.
// You can find the full keywords list by searching "Start of the keywords list" in this file.
// The non-reserved keywords are listed below. Keywords not in this list are reserved keywords.
ansiNonReserved
//--ANSI-NON-RESERVED-START
    : ABSENT
    | ADD
    | AFTER
    | AGGREGATE
    | ALIGN
    | ALTER
    | ALWAYS
    | ANALYZE
    | ANTI
    | ANY_VALUE
    | APPLY
    | APPROX
    | ARCHIVE
    | ARRAY
    | ASC
    | ASENSITIVE
    | ASOF
    | AT
    | ATOMIC
    | AUTO
    | BACKWARD
    | BEGIN
    | BERNOULLI
    | BETWEEN
    | BFILL
    | BIGINT
    | BIN
    | BIN_DISTRIBUTE_RATIO
    | BIN_END
    | BIN_START
    | BINARY
    | BINARY_HEX
    | BINDING
    | BOOLEAN
    | BUCKET
    | BUCKETS
    | BY
    | BYTE
    | CACHE
    | CALLED
    | CASCADE
    | CATALOG
    | CATALOGS
    | CDC
    | CHANGE
    | CHANGES
    | CHAR
    | CHARACTER
    | CLEAR
    | CLOSE
    | CLUSTER
    | CLUSTERED
    | CODEGEN
    | COLLECTION
    | COLUMNS
    | COMMENT
    | COMMIT
    | COMPACT
    | COMPACTIONS
    | COMPENSATION
    | COMPUTE
    | CONCATENATE
    | CONDITION
    | CONDITIONAL
    | CONSTANT
    | CONTAINS
    | CONTINUE
    | COST
    | CURSOR
    | CUBE
    | CURRENT
    | CURRENT_DATABASE
    | DATA
    | DATABASE
    | DATABASES
    | DATE
    | DATEADD
    | DATE_ADD
    | DATEDIFF
    | DATE_DIFF
    | DAY
    | DAYS
    | DAYOFYEAR
    | DBPROPERTIES
    | DEC
    | DECIMAL
    | DECLARE
    | DEFAULT
    | DEFAULT_PATH
    | DEFINED
    | DEFINER
    | DELAY
    | DELETE
    | DELIMITED
    | DESC
    | DESCRIBE
    | DETERMINISTIC
    | DFS
    | DIRECTORIES
    | DIRECTORY
    | DISTANCE
    | DISTRIBUTE
    | DISTRIBUTED
    | DIV
    | DO
    | DOUBLE
    | DROP
    | ELSEIF
    | EMPTY
    | ENFORCED
    | ERROR
    | ESCAPED
    | EVAL
    | EVOLUTION
    | EXACT
    | EXCHANGE
    | EXCLUDE
    | EXCLUSIVE
    | EXISTS
    | EXIT
    | EXPLAIN
    | EXPORT
    | EXTEND
    | EXTENDED
    | EXTERNAL
    | EXTRACT
    | FFILL
    | FIELDS
    | FILE
    | FILEFORMAT
    | FILL
    | FIRST
    | FLOAT
    | FLOW
    | FOLLOWING
    | FORMAT
    | FORMATTED
    | FORWARD
    | FOUND
    | FUNCTION
    | FUNCTIONS
    | GAP
    | GENERATED
    | GEOGRAPHY
    | GEOMETRY
    | GLOBAL
    | GROUPING
    | HANDLER
    | HISTORY
    | HOUR
    | HOURS
    | IDENTIFIER_KW
    | IDENTIFIED
    | IDENTITY
    | IF
    | IGNORE
    | IMMEDIATE
    | IMPORT
    | INCLUDE
    | INCLUSIVE
    | INCREMENT
    | INDEX
    | INDEXES
    | INOUT
    | INPATH
    | INPUT
    | INPUTFORMAT
    | INSERT
    | INSENSITIVE
    | INT
    | INTEGER
    | INTERVAL
    | INVOKER
    | IS_GENERATED
    | ITEMS
    | ITERATE
    | JSON
    | JSON_ARRAY
    | JSON_EXISTS
    | JSON_OBJECT
    | JSON_QUERY
    | JSON_TABLE
    | JSON_VALUE
    | KEEP
    | KEY
    | KEYS
    | LANGUAGE
    | LAST
    | LAZY
    | LEAVE
    | LEVEL
    | LIKE
    | ILIKE
    | LIMIT
    | LINEAR
    | LINES
    | LIST
    | LOAD
    | LOCAL
    | LOCALLY
    | LOCATION
    | LOCK
    | LOCKS
    | LOGICAL
    | LONG
    | LOOP
    | MACRO
    | MAP
    | MATCHED
    | MATCH_CONDITION
    | MATERIALIZED
    | MAX
    | MEASURE
    | MERGE
    | METRICS
    | MICROSECOND
    | MICROSECONDS
    | MILLISECOND
    | MILLISECONDS
    | MINUTE
    | MINUTES
    | MODIFIES
    | MONTH
    | MONTHS
    | MSCK
    | NAME
    | NAMESPACE
    | NAMESPACES
    | NANOSECOND
    | NANOSECONDS
    | NEAREST
    | NEXT
    | NO
    | NONE
    | NORELY
    | NULLS
    | NUMERIC
    | OBJECT
    | OF
    | OMIT
    | OPEN
    | OPTION
    | OPTIONS
    | ORDERED
    | ORDINALITY
    | OUT
    | OUTPUTFORMAT
    | OVER
    | OVERLAY
    | OVERWRITE
    | PARTITION
    | PARTITIONED
    | PARTITIONS
    | PATH
    | PERCENTLIT
    | PIVOT
    | PLACING
    | POSITION
    | PRECEDING
    | PRINCIPALS
    | PROCEDURE
    | PROCEDURES
    | PROPERTIES
    | PURGE
    | QUALIFY
    | QUARTER
    | QUERY
    | QUOTES
    | RANGE
    | READ
    | READS
    | REAL
    | RECORDREADER
    | RECORDWRITER
    | RECOVER
    | RECURSION
    | REDUCE
    | REFRESH
    | RELY
    | RENAME
    | REPAIR
    | REPEAT
    | REPEATABLE
    | REPLACE
    | RESET
    | RESPECT
    | RESTRICT
    | RETURN
    | RETURNING
    | RETURNS
    | REVOKE
    | RLIKE
    | ROLE
    | ROLES
    | ROLLBACK
    | ROLLUP
    | ROW
    | ROWS
    | SCD
    | SCHEMA
    | SCHEMAS
    | SECOND
    | SECONDS
    | SECURITY
    | SEMI
    | SEPARATED
    | SEQUENCE
    | SERDE
    | SERDEPROPERTIES
    | SET
    | SETMINUS
    | SETS
    | SHORT
    | SHOW
    | SIMILARITY
    | SINGLE
    | SKEWED
    | SMALLINT
    | SORT
    | SORTED
    | SOURCE
    | SPECIFIC
    | SQLEXCEPTION
    | SQLSTATE
    | START
    | STATISTICS
    | STORED
    | STRATIFY
    | STRING
    | STRUCT
    | STREAM
    | STREAMING
    | SUBSTR
    | SUBSTRING
    | SYNC
    | SYSTEM
    | SYSTEM_PATH
    | SYSTEM_TIME
    | SYSTEM_VERSION
    | TABLES
    | TABLESAMPLE
    | TARGET
    | TBLPROPERTIES
    | TEMPORARY
    | TERMINATED
    | TIMEDIFF
    | TIMESTAMP
    | TIMESTAMP_LTZ
    | TIMESTAMP_NTZ
    | TIMESTAMPADD
    | TIMESTAMPDIFF
    | TINYINT
    | TOUCH
    | TRACK
    | TRANSACTION
    | TRANSACTIONS
    | TRANSFORM
    | TRIM
    | TRUE
    | TRUNCATE
    | TRY_CAST
    | TYPE
    | UNARCHIVE
    | UNBOUNDED
    | UNCACHE
    | UNCONDITIONAL
    | UNIFORM
    | UNLOCK
    | UNNEST
    | UNORDERED
    | UNPIVOT
    | UNSET
    | UNTIL
    | UPDATE
    | UPDATES
    | USE
    | UUID
    | VALUE
    | VALUES
    | VARCHAR
    | VAR
    | VARIABLE
    | VARIANT
    | VECTOR
    | VERSION
    | VIEW
    | VIEWS
    | VOID
    | WEEK
    | WEEKS
    | WHILE
    | WATERMARK
    | WIDTH
    | WINDOW
    | WITHOUT
    | WRAPPER
    | YEAR
    | YEARS
    | ZONE
//--ANSI-NON-RESERVED-END
    ;

// When `SQL_standard_keyword_behavior=false`, there are 2 kinds of keywords in Spark SQL.
// - Non-reserved keywords:
//     Same definition as the one when `SQL_standard_keyword_behavior=true`.
// - Strict-non-reserved keywords:
//     A strict version of non-reserved keywords, which can not be used as table alias.
// You can find the full keywords list by searching "Start of the keywords list" in this file.
// The strict-non-reserved keywords are listed in `strictNonReserved`.
// The non-reserved keywords are listed in `nonReserved`.
// These 2 together contain all the keywords.
strictNonReserved
    : ANTI
    | CROSS
    | EXCEPT
    | FULL
    | INNER
    | INTERSECT
    | JOIN
    | LATERAL
    | LEFT
    | NATURAL
    | ON
    | RIGHT
    | SEMI
    | SETMINUS
    | UNION
    | USING
    ;

nonReserved
//--DEFAULT-NON-RESERVED-START
    : ABSENT
    | ADD
    | AFTER
    | AGGREGATE
    | ALIGN
    | ALL
    | ALTER
    | ALWAYS
    | ANALYZE
    | AND
    | ANY
    | ANY_VALUE
    | APPLY
    | APPROX
    | ARCHIVE
    | ARRAY
    | AS
    | ASC
    | ASENSITIVE
    | ASOF
    | AT
    | ATOMIC
    | AUTHORIZATION
    | AUTO
    | BACKWARD
    | BEGIN
    | BERNOULLI
    | BETWEEN
    | BFILL
    | BIGINT
    | BIN
    | BIN_DISTRIBUTE_RATIO
    | BIN_END
    | BIN_START
    | BINARY
    | BINARY_HEX
    | BINDING
    | BOOLEAN
    | BOTH
    | BUCKET
    | BUCKETS
    | BY
    | BYTE
    | CACHE
    | CALL
    | CALLED
    | CASCADE
    | CASE
    | CAST
    | CATALOG
    | CATALOGS
    | CDC
    | CHANGE
    | CHANGES
    | CHAR
    | CHARACTER
    | CHECK
    | CLEAR
    | CLOSE
    | CLUSTER
    | CLUSTERED
    | CODEGEN
    | COLLATE
    | COLLATION
    | COLLATIONS
    | COLLECTION
    | COLUMN
    | COLUMNS
    | COMMENT
    | COMMIT
    | COMPACT
    | COMPACTIONS
    | COMPENSATION
    | COMPUTE
    | CONCATENATE
    | CONDITION
    | CONDITIONAL
    | CONSTANT
    | CONSTRAINT
    | CONTAINS
    | CONTINUE
    | COST
    | CREATE
    | CUBE
    | CURRENT
    | CURSOR
    | CURRENT_DATABASE
    | CURRENT_DATE
    | CURRENT_PATH
    | CURRENT_SCHEMA
    | CURRENT_TIME
    | CURRENT_TIMESTAMP
    | CURRENT_USER
    | DATA
    | DATABASE
    | DATABASES
    | DATE
    | DATEADD
    | DATE_ADD
    | DATEDIFF
    | DATE_DIFF
    | DAY
    | DAYS
    | DAYOFYEAR
    | DBPROPERTIES
    | DEC
    | DECIMAL
    | DECLARE
    | DEFAULT
    | DEFAULT_PATH
    | DEFINED
    | DEFINER
    | DELAY
    | DELETE
    | DELIMITED
    | DESC
    | DESCRIBE
    | DETERMINISTIC
    | DFS
    | DIRECTORIES
    | DIRECTORY
    | DISTANCE
    | DISTINCT
    | DISTRIBUTE
    | DISTRIBUTED
    | DIV
    | DO
    | DOUBLE
    | DROP
    | ELSE
    | ELSEIF
    | EMPTY
    | END
    | ENFORCED
    | ERROR
    | ESCAPE
    | ESCAPED
    | EVAL
    | EVOLUTION
    | EXACT
    | EXCHANGE
    | EXCLUDE
    | EXCLUSIVE
    | EXECUTE
    | EXISTS
    | EXIT
    | EXPLAIN
    | EXPORT
    | EXTEND
    | EXTENDED
    | EXTERNAL
    | EXTRACT
    | FALSE
    | FETCH
    | FFILL
    | FILTER
    | FIELDS
    | FILE
    | FILEFORMAT
    | FILL
    | FIRST
    | FLOAT
    | FLOW
    | FOLLOWING
    | FOR
    | FOREIGN
    | FORMAT
    | FORMATTED
    | FORWARD
    | FROM
    | FOUND
    | FUNCTION
    | FUNCTIONS
    | GAP
    | GENERATED
    | GEOGRAPHY
    | GEOMETRY
    | GLOBAL
    | GRANT
    | GROUP
    | GROUPING
    | HANDLER
    | HAVING
    | HISTORY
    | HOUR
    | HOURS
    | IDENTIFIER_KW
    | IDENTIFIED
    | IDENTITY
    | IF
    | IGNORE
    | IMMEDIATE
    | IMPORT
    | IN
    | INCLUDE
    | INCLUSIVE
    | INCREMENT
    | INDEX
    | INDEXES
    | INOUT
    | INPATH
    | INPUT
    | INPUTFORMAT
    | INSERT
    | INSENSITIVE
    | INT
    | INTEGER
    | INTERVAL
    | INTO
    | INVOKER
    | IS
    | IS_GENERATED
    | ITEMS
    | ITERATE
    | JSON
    | JSON_ARRAY
    | JSON_EXISTS
    | JSON_OBJECT
    | JSON_QUERY
    | JSON_TABLE
    | JSON_VALUE
    | KEEP
    | KEY
    | KEYS
    | LANGUAGE
    | LAST
    | LAZY
    | LEADING
    | LEAVE
    | LEVEL
    | LIKE
    | LONG
    | ILIKE
    | LIMIT
    | LINEAR
    | LINES
    | LIST
    | LOAD
    | LOCAL
    | LOCALLY
    | LOCALTIME
    | LOCATION
    | LOCK
    | LOCKS
    | LOGICAL
    | LONG
    | LOOP
    | MACRO
    | MAP
    | MATCHED
    | MATCH_CONDITION
    | MATERIALIZED
    | MAX
    | MEASURE
    | MERGE
    | METRICS
    | MICROSECOND
    | MICROSECONDS
    | MILLISECOND
    | MILLISECONDS
    | MINUTE
    | MINUTES
    | MODIFIES
    | MONTH
    | MONTHS
    | MSCK
    | NAME
    | NAMESPACE
    | NAMESPACES
    | NANOSECOND
    | NANOSECONDS
    | NEAREST
    | NEXT
    | NO
    | NONE
    | NORELY
    | NOT
    | NULL
    | NULLS
    | NUMERIC
    | OBJECT
    | OF
    | OFFSET
    | OMIT
    | ONLY
    | OPEN
    | OPTION
    | OPTIONS
    | OR
    | ORDER
    | ORDERED
    | ORDINALITY
    | OUT
    | OUTER
    | OUTPUTFORMAT
    | OVER
    | OVERLAPS
    | OVERLAY
    | OVERWRITE
    | PARTITION
    | PARTITIONED
    | PARTITIONS
    | PATH
    | PERCENTLIT
    | PIVOT
    | PLACING
    | POSITION
    | PRECEDING
    | PRIMARY
    | PRINCIPALS
    | PROCEDURE
    | PROCEDURES
    | PROPERTIES
    | PURGE
    | QUALIFY
    | QUARTER
    | QUERY
    | QUOTES
    | RANGE
    | READ
    | READS
    | REAL
    | RECORDREADER
    | RECORDWRITER
    | RECOVER
    | RECURSION
    | RECURSIVE
    | REDUCE
    | REFERENCES
    | REFRESH
    | RELY
    | RENAME
    | REPAIR
    | REPEAT
    | REPEATABLE
    | REPLACE
    | RESET
    | RESPECT
    | RESTRICT
    | RETURN
    | RETURNING
    | RETURNS
    | REVOKE
    | RLIKE
    | ROLE
    | ROLES
    | ROLLBACK
    | ROLLUP
    | ROW
    | ROWS
    | SCD
    | SCHEMA
    | SCHEMAS
    | SECOND
    | SECONDS
    | SECURITY
    | SELECT
    | SEPARATED
    | SEQUENCE
    | SERDE
    | SERDEPROPERTIES
    | SESSION_USER
    | SET
    | SETS
    | SHORT
    | SHOW
    | SIMILARITY
    | SINGLE
    | SKEWED
    | SMALLINT
    | SOME
    | SORT
    | SORTED
    | SOURCE
    | SPECIFIC
    | SQL
    | SQLEXCEPTION
    | SQLSTATE
    | START
    | STATISTICS
    | STORED
    | STRATIFY
    | STREAM
    | STREAMING
    | STRING
    | STRUCT
    | SUBSTR
    | SUBSTRING
    | SYNC
    | SYSTEM
    | SYSTEM_PATH
    | SYSTEM_TIME
    | SYSTEM_VERSION
    | TABLE
    | TABLES
    | TABLESAMPLE
    | TARGET
    | TBLPROPERTIES
    | TEMPORARY
    | TERMINATED
    | THEN
    | TIME
    | TIMEDIFF
    | TIMESTAMP
    | TIMESTAMP_LTZ
    | TIMESTAMP_NTZ
    | TIMESTAMPADD
    | TIMESTAMPDIFF
    | TINYINT
    | TO
    | TOUCH
    | TRACK
    | TRAILING
    | TRANSACTION
    | TRANSACTIONS
    | TRANSFORM
    | TRIM
    | TRUE
    | TRUNCATE
    | TRY_CAST
    | TYPE
    | UNARCHIVE
    | UNBOUNDED
    | UNCACHE
    | UNCONDITIONAL
    | UNIFORM
    | UNIQUE
    | UNKNOWN
    | UNLOCK
    | UNNEST
    | UNORDERED
    | UNPIVOT
    | UNSET
    | UNTIL
    | UPDATE
    | UPDATES
    | USE
    | USER
    | UUID
    | VALUE
    | VALUES
    | VARCHAR
    | VAR
    | VARIABLE
    | VARIANT
    | VECTOR
    | VERSION
    | VIEW
    | VIEWS
    | VOID
    | WATERMARK
    | WEEK
    | WEEKS
    | WHILE
    | WHEN
    | WHERE
    | WIDTH
    | WINDOW
    | WITH
    | WITHIN
    | WITHOUT
    | WRAPPER
    | YEAR
    | YEARS
    | ZONE
//--DEFAULT-NON-RESERVED-END
    ;
