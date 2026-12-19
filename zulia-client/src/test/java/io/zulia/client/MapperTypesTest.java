package io.zulia.client;

import com.google.gson.JsonParseException;
import io.zulia.fields.Mapper;
import io.zulia.fields.annotations.DefaultValue;
import io.zulia.fields.annotations.Indexed;
import io.zulia.fields.annotations.Settings;
import io.zulia.fields.annotations.Sorted;
import io.zulia.fields.annotations.UniqueId;
import io.zulia.message.ZuliaIndex.FieldConfig;
import io.zulia.message.ZuliaIndex.FieldConfig.FieldType;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

public class MapperTypesTest {

	@Settings(indexName = "mapperTypes", numberOfShards = 1)
	private static class Payment {

		@UniqueId
		private String id;

		@Indexed
		@Sorted
		private Instant received;

		@Indexed
		@DefaultValue("1970-01-01")
		private LocalDate due;

		@Indexed
		@DefaultValue("0.5")
		private BigDecimal amount;

		private List<LocalDate> reminders;

		private List<BigDecimal> parts;

		private Payment(String id, Instant received, LocalDate due, BigDecimal amount) {
			this.id = id;
			this.received = received;
			this.due = due;
			this.amount = amount;
		}
	}

	private static final Mapper<Payment> MAPPER = new Mapper<>(Payment.class);

	@Test
	public void fieldTypes() {
		Map<String, FieldConfig> configs = MAPPER.createOrUpdateIndex().getRequest().getIndexSettings().getFieldConfigList().stream()
				.collect(Collectors.toMap(FieldConfig::getStoredFieldName, Function.identity()));

		Assertions.assertEquals(FieldType.DATE, configs.get("received").getFieldType());
		Assertions.assertEquals(FieldType.DATE, configs.get("due").getFieldType());
		Assertions.assertEquals(FieldType.NUMERIC_DOUBLE, configs.get("amount").getFieldType());
		Assertions.assertEquals(FieldType.DATE, configs.get("reminders").getFieldType());
		Assertions.assertEquals(FieldType.NUMERIC_DOUBLE, configs.get("parts").getFieldType());

		Assertions.assertEquals(0L, configs.get("due").getDefaultValue().getDateValue());
		Assertions.assertEquals(0.5, configs.get("amount").getDefaultValue().getDoubleValue());
	}

	@Test
	public void storedForms() {
		Instant received = Instant.parse("2024-02-29T13:45:30.120Z");
		LocalDate due = LocalDate.of(2024, 3, 31);
		BigDecimal amount = new BigDecimal("1234.50");

		Payment payment = new Payment("1", received, due, amount);
		payment.reminders = List.of(LocalDate.of(2024, 3, 1), LocalDate.of(2024, 3, 15));
		payment.parts = List.of(new BigDecimal("1000.25"), new BigDecimal("234.25"));
		Document doc = MAPPER.toDocument(payment);

		Assertions.assertEquals(Date.from(received), doc.get("received"));
		Assertions.assertEquals(Date.from(due.atStartOfDay(ZoneOffset.UTC).toInstant()), doc.get("due"));
		Assertions.assertEquals(new Decimal128(amount), doc.get("amount"));
		Assertions.assertEquals(2, doc.getList("reminders", Date.class).size());
		Assertions.assertEquals(2, doc.getList("parts", Decimal128.class).size());

		Payment mapped = MAPPER.fromDocument(doc);
		Assertions.assertEquals(payment.reminders, mapped.reminders);
		Assertions.assertEquals(payment.parts, mapped.parts);
	}

	// Document.toJson writes a date outside 1970 to 9999 as epoch milliseconds instead of an ISO string
	@ParameterizedTest
	@ValueSource(strings = { "-0043-03-15T12:00:00Z", "1957-10-04T19:28:34Z", "1969-12-31T23:59:59.999Z", "1970-01-01T00:00:00Z", "2024-02-29T13:45:30.120Z",
			"9999-12-31T23:59:59.999Z", "+10000-01-01T00:00:00Z" })
	public void instantRoundTrip(String text) {
		Instant instant = Instant.parse(text);
		Payment mapped = MAPPER.fromDocument(MAPPER.toDocument(new Payment("1", instant, null, null)));
		Assertions.assertEquals(instant, mapped.received);
	}

	@Test
	public void instantKeepsMilliseconds() {
		Instant instant = Instant.parse("2024-02-29T13:45:30.123456789Z");
		Payment mapped = MAPPER.fromDocument(MAPPER.toDocument(new Payment("1", instant, null, null)));
		Assertions.assertEquals(Instant.parse("2024-02-29T13:45:30.123Z"), mapped.received);
	}

	@ParameterizedTest
	@ValueSource(strings = { "-0043-03-15", "0001-01-01", "1957-10-04", "1969-12-31", "1970-01-01", "2024-02-29", "9999-12-31", "+10000-01-01" })
	public void localDateRoundTrip(String text) {
		LocalDate date = LocalDate.parse(text);
		Payment mapped = MAPPER.fromDocument(MAPPER.toDocument(new Payment("1", null, date, null)));
		Assertions.assertEquals(date, mapped.due);
	}

	// equals on a BigDecimal also compares the scale, so 1.50 must not come back as 1.5
	@ParameterizedTest
	@ValueSource(strings = { "0", "0.00", "1.50", "-1.50", "0.1", "1E+3", "1E-10", "1234567890123456789012345.678901234", "-9999999999999999999999999999999999" })
	public void bigDecimalRoundTrip(String text) {
		BigDecimal amount = new BigDecimal(text);
		Payment mapped = MAPPER.fromDocument(MAPPER.toDocument(new Payment("1", null, null, amount)));
		Assertions.assertEquals(amount, mapped.amount);
	}

	@Test
	public void nullsRoundTrip() {
		Document doc = MAPPER.toDocument(new Payment("1", null, null, null));
		Assertions.assertFalse(doc.containsKey("received"));

		doc.append("received", null).append("due", null).append("amount", null);
		Payment mapped = MAPPER.fromDocument(doc);
		Assertions.assertNull(mapped.received);
		Assertions.assertNull(mapped.due);
		Assertions.assertNull(mapped.amount);
	}

	@Test
	public void readsFormsStoredByEarlierVersions() {
		Document doc = new Document("id", "1");
		doc.append("received", new Document("seconds", 1709214330L).append("nanos", 120_000_000));
		doc.append("due", new Document("year", 2024).append("month", 3).append("day", 31));
		doc.append("amount", 1234.5);
		doc.append("parts", List.of(7, 8_000_000_000L, 0.25));

		Payment mapped = MAPPER.fromDocument(doc);
		Assertions.assertEquals(Instant.parse("2024-02-29T13:45:30.120Z"), mapped.received);
		Assertions.assertEquals(LocalDate.of(2024, 3, 31), mapped.due);
		Assertions.assertEquals(new BigDecimal("1234.5"), mapped.amount);
		Assertions.assertEquals(List.of(new BigDecimal("7"), new BigDecimal("8000000000"), new BigDecimal("0.25")), mapped.parts);
	}

	@Test
	public void outOfRangeValuesAreRejected() {
		BigDecimal tooLong = new BigDecimal("1.2345678901234567890123456789012345");
		IllegalArgumentException decimal = Assertions.assertThrows(IllegalArgumentException.class,
				() -> MAPPER.toDocument(new Payment("1", null, null, tooLong)));
		Assertions.assertTrue(decimal.getMessage().contains(tooLong.toString()) && decimal.getMessage().contains("34 digits"), decimal.getMessage());

		IllegalArgumentException instant = Assertions.assertThrows(IllegalArgumentException.class,
				() -> MAPPER.toDocument(new Payment("1", Instant.MAX, null, null)));
		Assertions.assertTrue(instant.getMessage().contains("Instant <" + Instant.MAX + ">"), instant.getMessage());

		IllegalArgumentException localDate = Assertions.assertThrows(IllegalArgumentException.class,
				() -> MAPPER.toDocument(new Payment("1", null, LocalDate.MAX, null)));
		Assertions.assertTrue(localDate.getMessage().contains("LocalDate <" + LocalDate.MAX + ">"), localDate.getMessage());
	}

	@Test
	public void wrongStoredFormNamesTheTypeAndValue() {
		JsonParseException instant = Assertions.assertThrows(JsonParseException.class,
				() -> MAPPER.fromDocument(new Document("id", "1").append("received", "yesterday")));
		Assertions.assertTrue(instant.getMessage().contains("Instant") && instant.getMessage().contains("yesterday"), instant.getMessage());

		JsonParseException localDate = Assertions.assertThrows(JsonParseException.class, () -> MAPPER.fromDocument(new Document("id", "1").append("due", 20240331)));
		Assertions.assertTrue(localDate.getMessage().contains("LocalDate") && localDate.getMessage().contains("20240331"), localDate.getMessage());

		JsonParseException amount = Assertions.assertThrows(JsonParseException.class,
				() -> MAPPER.fromDocument(new Document("id", "1").append("amount", "a lot")));
		Assertions.assertTrue(amount.getMessage().contains("BigDecimal") && amount.getMessage().contains("a lot"), amount.getMessage());

		JsonParseException notFinite = Assertions.assertThrows(JsonParseException.class,
				() -> MAPPER.fromDocument(new Document("id", "1").append("amount", Decimal128.POSITIVE_INFINITY)));
		Assertions.assertTrue(notFinite.getMessage().contains("BigDecimal") && notFinite.getMessage().contains("Infinity"), notFinite.getMessage());
	}

}
