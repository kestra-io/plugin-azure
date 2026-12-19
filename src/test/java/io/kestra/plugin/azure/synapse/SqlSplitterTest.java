package io.kestra.plugin.azure.synapse;

import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.Test;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

class SqlSplitterTest {
    @Test
    void shouldReturnASingleStatementWithoutSemicolon() {
        assertSplit("SELECT 1", "SELECT 1");
    }

    @Test
    void shouldSplitOnSemicolons() {
        assertSplit("SELECT 1; SELECT 2;", "SELECT 1", "SELECT 2");
    }

    @Test
    void shouldKeepTheLastStatementWithoutTrailingSemicolon() {
        assertSplit("SELECT 1; SELECT 2", "SELECT 1", "SELECT 2");
    }

    @Test
    void shouldSplitTheServerlessExampleFromTheIssue() {
        var sql = """
            SELECT COUNT(*) AS n FROM OPENROWSET(BULK 'https://acct.dfs.core.windows.net/data/*.parquet', FORMAT = 'PARQUET') AS r;
            SELECT 1;
            """;

        assertSplit(
            sql,
            "SELECT COUNT(*) AS n FROM OPENROWSET(BULK 'https://acct.dfs.core.windows.net/data/*.parquet', FORMAT = 'PARQUET') AS r",
            "SELECT 1"
        );
    }

    @Test
    void shouldNotSplitOnSemicolonsInStrings() {
        assertSplit("SELECT 'a;b'; SELECT 2", "SELECT 'a;b'", "SELECT 2");
    }

    @Test
    void shouldHandleDoubledQuotesInStrings() {
        assertSplit("SELECT 'it''s; ok'; SELECT 2", "SELECT 'it''s; ok'", "SELECT 2");
    }

    @Test
    void shouldHandleUnicodeStrings() {
        assertSplit("SELECT N'x;y'; SELECT 2", "SELECT N'x;y'", "SELECT 2");
    }

    @Test
    void shouldNotSplitOnSemicolonsInBracketIdentifiers() {
        assertSplit("SELECT [a;b] FROM t; SELECT 2", "SELECT [a;b] FROM t", "SELECT 2");
    }

    @Test
    void shouldHandleEscapedClosingBracketInIdentifiers() {
        assertSplit("SELECT [a]];b] FROM t; SELECT 2", "SELECT [a]];b] FROM t", "SELECT 2");
    }

    @Test
    void shouldNotSplitOnSemicolonsInDoubleQuotedIdentifiers() {
        assertSplit("SELECT \"a;b\" FROM t; SELECT 2", "SELECT \"a;b\" FROM t", "SELECT 2");
    }

    @Test
    void shouldIgnoreSemicolonsInLineComments() {
        assertSplit("SELECT 1 -- a; b\n; SELECT 2", "SELECT 1 -- a; b", "SELECT 2");
    }

    @Test
    void shouldIgnoreSemicolonsInBlockComments() {
        assertSplit("SELECT 1 /* a; b */; SELECT 2", "SELECT 1 /* a; b */", "SELECT 2");
    }

    @Test
    void shouldHandleNestedBlockComments() {
        assertSplit("SELECT 1 /* a /* b; */ c; */; SELECT 2", "SELECT 1 /* a /* b; */ c; */", "SELECT 2");
    }

    @Test
    void shouldDropTrailingCommentOnlyStatements() {
        assertSplit("SELECT 1; -- done", "SELECT 1");
    }

    @Test
    void shouldDropEmptyStatements() {
        assertSplit("SELECT 1;;  ;\nSELECT 2;", "SELECT 1", "SELECT 2");
    }

    @Test
    void shouldReturnNothingForBlankInput() {
        assertThat(SqlSplitter.split("  \n "), is(empty()));
    }

    @Test
    void shouldKeepBeginEndBlocksTogether() {
        assertSplit("BEGIN SELECT 1; SELECT 2; END; SELECT 3", "BEGIN SELECT 1; SELECT 2; END", "SELECT 3");
    }

    @Test
    void shouldKeepNestedBlocksTogether() {
        assertSplit(
            "BEGIN BEGIN SELECT 1; END; SELECT 2; END; SELECT 3",
            "BEGIN BEGIN SELECT 1; END; SELECT 2; END",
            "SELECT 3"
        );
    }

    @Test
    void shouldKeepIfElseBlocksTogether() {
        assertSplit(
            "IF 1=1 BEGIN SELECT 1; END ELSE BEGIN SELECT 2; END; SELECT 3",
            "IF 1=1 BEGIN SELECT 1; END ELSE BEGIN SELECT 2; END",
            "SELECT 3"
        );
    }

    @Test
    void shouldKeepAProcedureBodyTogether() {
        assertSplit(
            "CREATE PROCEDURE p AS BEGIN SELECT 1; SELECT 2; END; EXEC p",
            "CREATE PROCEDURE p AS BEGIN SELECT 1; SELECT 2; END",
            "EXEC p"
        );
    }

    @Test
    void shouldSplitTransactionStatementsInsteadOfTreatingBeginAsABlock() {
        assertSplit(
            "BEGIN TRANSACTION; INSERT INTO t VALUES (1); COMMIT;",
            "BEGIN TRANSACTION",
            "INSERT INTO t VALUES (1)",
            "COMMIT"
        );
        assertSplit("BEGIN TRAN; SELECT 1; COMMIT TRAN;", "BEGIN TRAN", "SELECT 1", "COMMIT TRAN");
    }

    @Test
    void shouldRecognizeBeginTransactionIgnoringCaseAndComments() {
        assertSplit("begin /* x */ transaction; select 1; commit;", "begin /* x */ transaction", "select 1", "commit");
    }

    @Test
    void shouldKeepTheFirstStatementAfterBeginTranWithoutSemicolon() {
        assertSplit(
            "BEGIN TRAN\nINSERT INTO t VALUES (1); COMMIT;",
            "BEGIN TRAN\nINSERT INTO t VALUES (1)",
            "COMMIT"
        );
    }

    @Test
    void shouldNotTreatCaseEndAsTheEndOfABlock() {
        assertSplit(
            "BEGIN SELECT CASE WHEN 1=1 THEN 1 ELSE 0 END; SELECT 2; END; SELECT 3",
            "BEGIN SELECT CASE WHEN 1=1 THEN 1 ELSE 0 END; SELECT 2; END",
            "SELECT 3"
        );
    }

    @Test
    void shouldSplitAfterACaseExpressionAtTopLevel() {
        assertSplit(
            "SELECT CASE WHEN 1=1 THEN 1 END AS x; SELECT 2",
            "SELECT CASE WHEN 1=1 THEN 1 END AS x",
            "SELECT 2"
        );
    }

    @Test
    void shouldHandleNestedCaseExpressions() {
        assertSplit(
            "SELECT CASE WHEN a=1 THEN CASE WHEN b=1 THEN 1 END END; SELECT 2",
            "SELECT CASE WHEN a=1 THEN CASE WHEN b=1 THEN 1 END END",
            "SELECT 2"
        );
    }

    @Test
    void shouldKeepTryAndCatchTogether() {
        assertSplit(
            "BEGIN TRY SELECT 1; END TRY BEGIN CATCH SELECT ERROR_MESSAGE(); END CATCH; SELECT 3",
            "BEGIN TRY SELECT 1; END TRY BEGIN CATCH SELECT ERROR_MESSAGE(); END CATCH",
            "SELECT 3"
        );
    }

    @Test
    void shouldKeepTryAndCatchTogetherEvenWithASemicolonBetweenThem() {
        assertSplit(
            "BEGIN TRY SELECT 1; END TRY; BEGIN CATCH SELECT 2; END CATCH; SELECT 3",
            "BEGIN TRY SELECT 1; END TRY; BEGIN CATCH SELECT 2; END CATCH",
            "SELECT 3"
        );
    }

    @Test
    void shouldNotTreatVariablesNamedLikeKeywordsAsKeywords() {
        assertSplit(
            "DECLARE @begin INT = 1, @end INT = 2; SELECT @begin, @end; SELECT 3",
            "DECLARE @begin INT = 1, @end INT = 2",
            "SELECT @begin, @end",
            "SELECT 3"
        );
    }

    @Test
    void shouldNotTreatTemporaryTablesNamedLikeKeywordsAsKeywords() {
        assertSplit("SELECT 1 INTO #end; SELECT * FROM #end", "SELECT 1 INTO #end", "SELECT * FROM #end");
    }

    @Test
    void shouldNotMatchKeywordsInsideLongerWords() {
        assertSplit(
            "SELECT beginning, ending, casement FROM t; SELECT 2",
            "SELECT beginning, ending, casement FROM t",
            "SELECT 2"
        );
    }

    @Test
    void shouldIgnoreKeywordsInStringsIdentifiersAndComments() {
        assertSplit(
            "SELECT 'BEGIN', [END], \"CASE\"; SELECT 2",
            "SELECT 'BEGIN', [END], \"CASE\"",
            "SELECT 2"
        );
        assertSplit("SELECT 1 /* BEGIN */ -- BEGIN\n; SELECT 2", "SELECT 1 /* BEGIN */ -- BEGIN", "SELECT 2");
    }

    @Test
    void shouldKeepAnUnterminatedStringInOneStatement() {
        assertSplit("SELECT 'abc; SELECT 2", "SELECT 'abc; SELECT 2");
    }

    @Test
    void shouldPreserveInnerNewlinesAndIndentation() {
        assertSplit("SELECT a,\n       b\nFROM t;\nSELECT 2", "SELECT a,\n       b\nFROM t", "SELECT 2");
    }

    @Test
    void shouldStayLinearOnLargeScripts() {
        var sql = "/* " + "x".repeat(2_000_000) + " */ BEGIN " + "SELECT 1; ".repeat(100_000) + " END;";

        var statements = assertTimeoutPreemptively(Duration.ofSeconds(5), () -> SqlSplitter.split(sql));

        assertThat(statements.size(), is(1));
    }

    private static void assertSplit(String sql, String... expected) {
        assertThat(SqlSplitter.split(sql), is(List.of(expected)));
    }
}