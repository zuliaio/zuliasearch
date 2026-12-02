package io.zulia.queryparser.test;

import io.zulia.DefaultAnalyzers;
import io.zulia.message.ZuliaIndex;
import io.zulia.server.analysis.ZuliaFieldAnalyzer;
import io.zulia.server.analysis.ZuliaPerFieldAnalyzer;
import io.zulia.server.config.ServerIndexConfig;
import io.zulia.server.field.FieldTypeUtil;
import io.zulia.server.search.queryparser.ZuliaFlexibleQueryParser;
import io.zulia.server.search.queryparser.parser.EscapeQuerySyntaxImpl;
import io.zulia.server.search.queryparser.parser.ParseException;
import org.apache.lucene.queryparser.flexible.core.QueryNodeParseException;
import org.apache.lucene.queryparser.flexible.core.parser.EscapeQuerySyntax;
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.MultiTermQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermInSetQuery;
import org.apache.lucene.util.BytesRef;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Locale;
import java.util.regex.PatternSyntaxException;

public class QueryParserEdgeCaseTest {

	@Test
	public void invalidFieldBoostTest() {
		ZuliaFlexibleQueryParser parser = parser();

		IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class, () -> parser.setDefaultFields(List.of("title^abc")));
		Assertions.assertEquals("Invalid boost <abc> for query field <title^abc>. Boost must be a number, for example title^2", e.getMessage());

		e = Assertions.assertThrows(IllegalArgumentException.class, () -> parser.setDefaultFields(List.of("title^")));
		Assertions.assertEquals("Invalid boost <> for query field <title^>. Boost must be a number, for example title^2", e.getMessage());
	}

	@Test
	public void validFieldBoostTest() throws Exception {
		ZuliaFlexibleQueryParser parser = parser();
		parser.setDefaultFields(List.of("abstract", "title^2"));

		Query query = parser.parse("cancer");
		Assertions.assertEquals("abstract:cancer (title:cancer)^2.0", query.toString());
	}

	@Test
	public void fractionalWholeNumberTokenTest() {
		ZuliaFlexibleQueryParser parser = parser();
		parser.setDefaultFields(List.of("title"));

		// a fractional minimum should match is a typed ParseException instead of a raw NumberFormatException escaping parse
		// the whole number detail from parseInt is replaced by the generic syntax error because ZuliaSyntaxParser.parse calls setQuery on the exception
		ParseException minMatch = Assertions.assertThrows(ParseException.class, () -> parser.parse("title:(cancer lung)@2.5"));
		Assertions.assertTrue(minMatch.getMessage().contains("title:(cancer lung)@2.5"), minMatch.getMessage());

		// phrase slop takes a whole number as well
		ParseException slop = Assertions.assertThrows(ParseException.class, () -> parser.parse("title:\"cancer lung\"~1.5"));
		Assertions.assertTrue(slop.getMessage().contains("title:\"cancer lung\"~1.5"), slop.getMessage());
	}

	@Test
	public void numericSetInvalidValueTest() {
		ZuliaFlexibleQueryParser parser = parser();

		IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class, () -> parser.parse("count:zl:ns(1 abc 3)"));
		Assertions.assertEquals("Invalid value <abc> for numeric set query on int field <count>. Every value must be a valid int", e.getMessage());

		// a valid number that is not a whole number still fails for an int field
		e = Assertions.assertThrows(IllegalArgumentException.class, () -> parser.parse("count:zl:ns(1 2.5 3)"));
		Assertions.assertEquals("Invalid value <2.5> for numeric set query on int field <count>. Every value must be a valid int", e.getMessage());

		// one past Long.MAX_VALUE overflows the long parse
		e = Assertions.assertThrows(IllegalArgumentException.class, () -> parser.parse("longField:zl:ns(9223372036854775808)"));
		Assertions.assertEquals("Invalid value <9223372036854775808> for numeric set query on long field <longField>. Every value must be a valid long",
				e.getMessage());

		e = Assertions.assertThrows(IllegalArgumentException.class, () -> parser.parse("floatField:zl:ns(notafloat)"));
		Assertions.assertEquals("Invalid value <notafloat> for numeric set query on float field <floatField>. Every value must be a valid float",
				e.getMessage());
	}

	@Test
	public void numericSetValidTest() throws Exception {
		ZuliaFlexibleQueryParser parser = parser();

		Query query = parser.parse("count:zl:ns(1 2 3)");
		Assertions.assertEquals("count_NUMERIC_INT:{1 2 3}", query.toString());
	}

	@Test
	public void exclusiveRangeAtIntExtremesTest() throws Exception {
		ZuliaFlexibleQueryParser parser = parser();

		// an exclusive lower bound of Integer.MAX_VALUE used to overflow to Integer.MIN_VALUE and match everything
		Query lowerAtMax = parser.parse("count:{2147483647 TO 2147483647]");
		Assertions.assertInstanceOf(MatchNoDocsQuery.class, lowerAtMax);

		Query upperAtMin = parser.parse("count:[-2147483648 TO -2147483648}");
		Assertions.assertInstanceOf(MatchNoDocsQuery.class, upperAtMin);

		// one step inside the extreme still builds a normal range
		Query stillMatchesMax = parser.parse("count:{2147483646 TO 2147483647]");
		Assertions.assertEquals("count_NUMERIC_INT:[2147483647 TO 2147483647]", stillMatchesMax.toString());
	}

	@Test
	public void exclusiveRangeAtLongExtremesTest() throws Exception {
		ZuliaFlexibleQueryParser parser = parser();

		Query lowerAtMax = parser.parse("longField:{9223372036854775807 TO 9223372036854775807]");
		Assertions.assertInstanceOf(MatchNoDocsQuery.class, lowerAtMax);

		Query upperAtMin = parser.parse("longField:[-9223372036854775808 TO -9223372036854775808}");
		Assertions.assertInstanceOf(MatchNoDocsQuery.class, upperAtMin);

		Query stillMatchesMax = parser.parse("longField:{9223372036854775806 TO 9223372036854775807]");
		Assertions.assertEquals("longField_NUMERIC_LONG:[9223372036854775807 TO 9223372036854775807]", stillMatchesMax.toString());
	}

	@Test
	public void escapeQuotedTest() {
		EscapeQuerySyntaxImpl escaper = new EscapeQuerySyntaxImpl();

		// quoted strings only escape quotes
		Assertions.assertEquals("say \\\"hi\\\"", escaper.escape("say \"hi\"", Locale.ROOT, EscapeQuerySyntax.Type.STRING).toString());
		Assertions.assertEquals("12:30", escaper.escape("12:30", Locale.ROOT, EscapeQuerySyntax.Type.STRING).toString());

		// terms escape the full parser syntax set
		Assertions.assertEquals("12\\:30", escaper.escape("12:30", Locale.ROOT, EscapeQuerySyntax.Type.NORMAL).toString());
	}

	@Test
	public void termSetEscapeTest() throws Exception {
		ZuliaFlexibleQueryParser parser = parser();

		// a slash must be quoted or escaped, and every version reaches the index as the same term
		Query bareSlashQuoted = parser.parse("title:zl:tq(\"10.1000/jrnl.2011-0102-a\" \"10.1000/jrnl.2011-0345-b\")");
		Query escapedSlashQuoted = parser.parse("title:zl:tq(\"10.1000\\/jrnl.2011-0102-a\" \"10.1000\\/jrnl.2011-0345-b\")");
		Query escapedSlashUnquoted = parser.parse("title:zl:tq(10.1000\\/jrnl.2011-0102-a 10.1000\\/jrnl.2011-0345-b)");
		Query expected = new TermInSetQuery("title", List.of(new BytesRef("10.1000/jrnl.2011-0102-a"), new BytesRef("10.1000/jrnl.2011-0345-b")));
		Assertions.assertEquals(expected, bareSlashQuoted);
		Assertions.assertEquals(expected, escapedSlashQuoted);
		Assertions.assertEquals(expected, escapedSlashUnquoted);

		// an unquoted bare slash starts a regex, so the parser rejects it before the term set is built
		Assertions.assertThrows(QueryNodeParseException.class, () -> parser.parse("title:zl:tq(10.1000/jrnl.2011-0102-a)"));

		// a literal backslash is written doubled, a single backslash escapes the next character
		Assertions.assertEquals(new TermInSetQuery("title", List.of(new BytesRef("share\\reports"))), parser.parse("title:zl:tq(\"share\\\\reports\")"));
		Assertions.assertEquals(new TermInSetQuery("title", List.of(new BytesRef("sharereports"))), parser.parse("title:zl:tq(\"share\\reports\")"));

		// escaped quotes and unicode escapes follow the same rules as the rest of the syntax
		Assertions.assertEquals(new TermInSetQuery("title", List.of(new BytesRef("12\" monitor"))), parser.parse("title:zl:tq(\"12\\\" monitor\")"));
		Assertions.assertEquals(new TermInSetQuery("title", List.of(new BytesRef("Abc"))), parser.parse("title:zl:tq(\"\\u0041bc\")"));
		Assertions.assertThrows(ParseException.class, () -> parser.parse("title:zl:tq(\"\\uzzzz\")"));
	}

	@Test
	public void normalizedTermSetTest() throws Exception {
		ZuliaFlexibleQueryParser parser = parser();

		// zl:ntq lowercases for a lowercase keyword field, and zl:tq still sends the term as written
		Query lowercased = new TermInSetQuery("code", List.of(new BytesRef("10.1000/jrnl.2011-0102-a"), new BytesRef("10.1000/jrnl.2011-0345-b")));
		Assertions.assertEquals(lowercased, parser.parse("code:zl:ntq(\"10.1000/JRNL.2011-0102-A\" \"10.1000/Jrnl.2011-0345-B\")"));
		Assertions.assertEquals(lowercased, parser.parse("code:zl:normalizedTermQuery(\"10.1000/JRNL.2011-0102-A\" \"10.1000/Jrnl.2011-0345-B\")"));
		Assertions.assertEquals(new TermInSetQuery("code", List.of(new BytesRef("10.1000/JRNL.2011-0102-A"))),
				parser.parse("code:zl:tq(\"10.1000/JRNL.2011-0102-A\")"));

		// a value is never split into tokens
		Assertions.assertEquals(new TermInSetQuery("code", List.of(new BytesRef("lung cancer"))), parser.parse("code:zl:ntq(\"Lung Cancer\")"));

		// a keyword field has no filters, so the term keeps its case
		Assertions.assertEquals(new TermInSetQuery("codeExact", List.of(new BytesRef("Lung Cancer"))), parser.parse("codeExact:zl:ntq(\"Lung Cancer\")"));

		// stemming applies, and a stopword stays because the stopword filter is not a single term filter
		Assertions.assertEquals(new TermInSetQuery("stemmed", List.of(new BytesRef("cancer"), new BytesRef("the"))),
				parser.parse("stemmed:zl:ntq(Cancers The)"));

		// a term the analyzer removes is left out instead of failing the query
		Assertions.assertEquals(new TermInSetQuery("concat", List.of(new BytesRef("ab"))), parser.parse("concat:zl:ntq(\"-\" \"A-B\")"));
		Assertions.assertEquals(new TermInSetQuery("concat", List.<BytesRef>of()), parser.parse("concat:zl:ntq(\"-\")"));

		// each field normalizes with its own analyzer, given on the term set or as default fields
		Assertions.assertEquals("code:(abc) codeExact:(ABC)", parser.parse("code,codeExact:zl:ntq(ABC)").toString());
		parser.setDefaultFields(List.of("code", "codeExact"));
		Assertions.assertEquals("code:(abc) codeExact:(ABC)", parser.parse("zl:ntq(ABC)").toString());

		// a lowercase keyword field with a lowercase sort also checks doc values, and both sides get the normalized term
		List<BytesRef> sortedTerms = List.of(new BytesRef("abc"));
		String sortField = FieldTypeUtil.getSortField("codeSorted", ZuliaIndex.FieldConfig.FieldType.STRING);
		Assertions.assertEquals(new IndexOrDocValuesQuery(new TermInSetQuery("codeSorted", sortedTerms),
				new TermInSetQuery(MultiTermQuery.DOC_VALUES_REWRITE, sortField, sortedTerms)), parser.parse("codeSorted:zl:ntq(ABC)"));

		IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class, () -> parser.parse("count:zl:ntq(1)"));
		Assertions.assertEquals("Field type of NUMERIC_INT is not supported for term queries.  Only STRING is supported.", e.getMessage());
	}

	@Test
	public void normalizeGivesAtMostOneTokenTest() {
		// a normalized term set leaves out a term that normalize rejects, which is only right while no filter splits a term in two
		List<String> terms = List.of("Lung Cancer", "A-B c", "it's", "The", "colour", "Müller-Straße", "-", "");
		for (ZuliaIndex.AnalyzerSettings.Filter filter : ZuliaIndex.AnalyzerSettings.Filter.values()) {
			if (filter == ZuliaIndex.AnalyzerSettings.Filter.UNRECOGNIZED) {
				continue;
			}
			ZuliaIndex.AnalyzerSettings settings = ZuliaIndex.AnalyzerSettings.newBuilder().setName(filter.name())
					.setTokenizer(ZuliaIndex.AnalyzerSettings.Tokenizer.KEYWORD).addFilter(filter).build();
			try (ZuliaFieldAnalyzer analyzer = new ZuliaFieldAnalyzer(settings)) {
				for (String term : terms) {
					try {
						analyzer.normalize("field", term);
					}
					catch (IllegalStateException e) {
						Assertions.assertTrue(e.getMessage().contains("but got 0 for"), filter + " on <" + term + ">: " + e.getMessage());
					}
				}
			}
		}
	}

	@Test
	public void missingDefaultFieldsTest() {
		ZuliaFlexibleQueryParser parser = parser();

		// a fieldless term without default fields reports the missing configuration instead of a NullPointerException
		IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class, () -> parser.parse("cancer"));
		Assertions.assertTrue(e.getMessage().contains("MULTI_FIELDS should be set"), e.getMessage());
	}

	@Test
	public void failedParseDoesNotAffectNextParseTest() throws Exception {
		// one parser instance is reused across queries, the same way the server pools parsers
		ZuliaFlexibleQueryParser parser = parser();

		// no default fields are set yet, so a term without a field throws part way through field expansion
		Assertions.assertThrows(IllegalArgumentException.class, () -> parser.parse("cancer"));
		Assertions.assertEquals("title:cancer abstract:lung", parser.parse("ti*:cancer abs*:lung").toString());

		parser.setDefaultFields(List.of("title"));

		// this field pattern becomes an invalid regular expression, so field expansion throws again
		Assertions.assertThrows(PatternSyntaxException.class, () -> parser.parse("a\\\\E*:foo"));
		Assertions.assertEquals("title:cancer title:lung", parser.parse("cancer lung").toString());
	}

	@Test
	public void multiTermOnRemovedTokenTest() throws Exception {
		ZuliaFlexibleQueryParser parser = parser();

		// the standard analyzer drops stopwords, so a wildcard, fuzzy or regexp term that is a stopword must still parse
		Assertions.assertEquals("title:the*", parser.parse("title:The*").toString());
		Assertions.assertEquals("title:in*ion", parser.parse("title:in*ion").toString());
		Assertions.assertEquals("title:the~1", parser.parse("title:the~1").toString());
		Assertions.assertEquals("title:/the/", parser.parse("title:/the/").toString());

		// a shingle filter turns one token into none, and other filters still apply
		Assertions.assertEquals("shingles:lung*", parser.parse("shingles:Lung*").toString());
	}

	private static ZuliaFlexibleQueryParser parser() {
		ZuliaIndex.IndexSettings.Builder builder = ZuliaIndex.IndexSettings.newBuilder();
		builder.addFieldConfig(stringField("title"));
		builder.addFieldConfig(stringField("abstract"));
		builder.addFieldConfig(stringField("shingles", DefaultAnalyzers.TWO_TWO_SHINGLE));
		builder.addFieldConfig(stringField("code", DefaultAnalyzers.LC_KEYWORD));
		builder.addFieldConfig(stringField("codeExact", DefaultAnalyzers.KEYWORD));
		builder.addFieldConfig(stringField("stemmed", DefaultAnalyzers.KSTEMMED));
		builder.addFieldConfig(stringField("concat", DefaultAnalyzers.LC_CONCAT_ALL));
		builder.addFieldConfig(stringField("codeSorted", DefaultAnalyzers.LC_KEYWORD).toBuilder()
				.addSortAs(ZuliaIndex.SortAs.newBuilder().setSortFieldName("codeSorted").setStringHandling(ZuliaIndex.SortAs.StringHandling.LOWERCASE))
				.build());
		builder.addFieldConfig(numericField("count", ZuliaIndex.FieldConfig.FieldType.NUMERIC_INT));
		builder.addFieldConfig(numericField("longField", ZuliaIndex.FieldConfig.FieldType.NUMERIC_LONG));
		builder.addFieldConfig(numericField("floatField", ZuliaIndex.FieldConfig.FieldType.NUMERIC_FLOAT));

		ServerIndexConfig serverIndexConfig = new ServerIndexConfig(builder.build());
		return new ZuliaFlexibleQueryParser(new ZuliaPerFieldAnalyzer(serverIndexConfig), serverIndexConfig);
	}

	private static ZuliaIndex.FieldConfig stringField(String name) {
		return stringField(name, DefaultAnalyzers.STANDARD);
	}

	private static ZuliaIndex.FieldConfig stringField(String name, String analyzerName) {
		return ZuliaIndex.FieldConfig.newBuilder()
				.addIndexAs(ZuliaIndex.IndexAs.newBuilder().setAnalyzerName(analyzerName).setIndexFieldName(name).build())
				.setFieldType(ZuliaIndex.FieldConfig.FieldType.STRING).setStoredFieldName(name).build();
	}

	private static ZuliaIndex.FieldConfig numericField(String name, ZuliaIndex.FieldConfig.FieldType type) {
		return ZuliaIndex.FieldConfig.newBuilder().addIndexAs(ZuliaIndex.IndexAs.newBuilder().setIndexFieldName(name).build()).setFieldType(type)
				.setStoredFieldName(name).build();
	}

}
