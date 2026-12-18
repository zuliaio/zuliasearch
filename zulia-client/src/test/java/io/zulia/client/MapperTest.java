package io.zulia.client;

import io.zulia.fields.Mapper;
import org.bson.Document;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Set;

public class MapperTest {

	@Test
	public void testSimpleCase() {

		Date d = new Date();
		TestObj1 testObj1 = new TestObj1("test", 14, Arrays.asList("1", "2"), Set.of(4, 6, 7), d, Long.MIN_VALUE, true);

		Mapper<TestObj1> mapper = new Mapper<>(TestObj1.class);

		Document doc = mapper.toDocument(testObj1);

		Assertions.assertEquals("test", doc.getString("field1"));
		Assertions.assertEquals(14, (int) doc.getInteger("field2"));
		Assertions.assertEquals(2, doc.getList("field3", String.class).size());
		Assertions.assertEquals(3, doc.getList("field4", Integer.class).size());
		Assertions.assertEquals(doc.getDate("field5"), d);
		Assertions.assertEquals(Long.MIN_VALUE, doc.getLong("field6"));
		Assertions.assertEquals(true, doc.getBoolean("field7"));

		TestObj1 testObj1a = mapper.fromDocument(doc);
		Assertions.assertEquals(testObj1a.getField1(), testObj1.getField1());
		Assertions.assertEquals(testObj1a.getField2(), testObj1.getField2());
		Assertions.assertEquals(testObj1a.getField3(), testObj1.getField3());
		Assertions.assertEquals(testObj1a.getField4(), testObj1.getField4());
		Assertions.assertEquals(testObj1a.getField5(), testObj1.getField5());
		Assertions.assertEquals(testObj1a.getField6(), testObj1.getField6());
		Assertions.assertEquals(testObj1a.isField7(), testObj1.isField7());

	}

	// Document.toJson writes a date outside 1970 to 9999 as epoch milliseconds instead of an ISO string
	@ParameterizedTest
	@ValueSource(strings = { "-0043-03-15T12:00:00Z", "0001-01-01T00:00:00Z", "1957-10-04T19:28:34Z", "1969-12-31T23:59:59.999Z", "1970-01-01T00:00:00Z",
			"1970-01-01T00:00:00.001Z", "2024-02-29T13:45:30.120Z", "9999-12-31T23:59:59.999Z", "+10000-01-01T00:00:00Z" })
	public void dateRoundTrip(String instant) {
		Date date = Date.from(Instant.parse(instant));
		Mapper<TestObj1> mapper = new Mapper<>(TestObj1.class);

		Document doc = mapper.toDocument(new TestObj1("test", 14, List.of(), Set.of(), date, 1L, true));
		Assertions.assertEquals(date, doc.getDate("field5"));

		TestObj1 mapped = mapper.fromDocument(doc);
		Assertions.assertEquals(date, mapped.getField5());

		// saving what was read must not move the date
		Assertions.assertEquals(date, mapper.toDocument(mapped).getDate("field5"));
	}

	@Test
	public void nullDateRoundTrip() {
		Mapper<TestObj1> mapper = new Mapper<>(TestObj1.class);
		Document doc = mapper.toDocument(new TestObj1("test", 14, List.of(), Set.of(), null, 1L, true));
		Assertions.assertNull(mapper.fromDocument(doc).getField5());

		doc.put("field5", null);
		Assertions.assertNull(mapper.fromDocument(doc).getField5());
	}

}
