package io.zulia.fields;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonDeserializationContext;
import com.google.gson.JsonDeserializer;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.JsonPrimitive;
import com.google.gson.JsonSerializationContext;
import com.google.gson.JsonSerializer;
import io.zulia.client.result.BatchFetchResult;
import io.zulia.client.result.FetchResult;
import io.zulia.message.ZuliaQuery;
import io.zulia.util.ResultHelper;
import org.bson.Document;
import org.bson.types.Decimal128;

import java.lang.reflect.Type;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.Date;
import java.util.List;

public class GsonDocumentMapper<T> {

	private static final String DATE = "$date";
	private static final String NUMBER_LONG = "$numberLong";
	private static final String NUMBER_DECIMAL = "$numberDecimal";

	private static final DateTimeFormatter MONGO_UTC_FORMAT = new DateTimeFormatterBuilder().appendPattern("yyyy-MM-dd'T'HH:mm:ss").optionalStart()
			.appendFraction(ChronoField.MILLI_OF_SECOND, 1, 3, true).optionalEnd().appendPattern("'Z'").toFormatter();

	private final Class<T> clazz;
	private final Gson gson = new GsonBuilder().registerTypeAdapter(Date.class, new DateAdapter()).registerTypeAdapter(Instant.class, new InstantAdapter())
			.registerTypeAdapter(LocalDate.class, new LocalDateAdapter()).registerTypeAdapter(BigDecimal.class, new BigDecimalAdapter()).create();

	private static class DateAdapter implements JsonSerializer<Date>, JsonDeserializer<Date> {

		@Override
		public JsonElement serialize(Date src, Type typeOfSrc, JsonSerializationContext context) {
			return storedDate(src.getTime());
		}

		@Override
		public Date deserialize(JsonElement json, Type typeOfT, JsonDeserializationContext context) throws JsonParseException {
			return new Date(epochMilli(json, Date.class));
		}
	}

	/**
	 * Stored as a date, which keeps milliseconds. Smaller units of the instant are dropped.
	 */
	private static class InstantAdapter implements JsonSerializer<Instant>, JsonDeserializer<Instant> {

		@Override
		public JsonElement serialize(Instant src, Type typeOfSrc, JsonSerializationContext context) {
			return storedDate(toEpochMilli(src, src));
		}

		@Override
		public Instant deserialize(JsonElement json, Type typeOfT, JsonDeserializationContext context) throws JsonParseException {
			// Gson stored an Instant as seconds and nanos before this type was mapped to a date
			if (json instanceof JsonObject object && object.has("seconds")) {
				return Instant.ofEpochSecond(object.get("seconds").getAsLong(), object.get("nanos").getAsLong());
			}
			return Instant.ofEpochMilli(epochMilli(json, Instant.class));
		}
	}

	/**
	 * Stored as a date at the start of the day in UTC.
	 */
	private static class LocalDateAdapter implements JsonSerializer<LocalDate>, JsonDeserializer<LocalDate> {

		@Override
		public JsonElement serialize(LocalDate src, Type typeOfSrc, JsonSerializationContext context) {
			return storedDate(toEpochMilli(src.atStartOfDay(ZoneOffset.UTC).toInstant(), src));
		}

		@Override
		public LocalDate deserialize(JsonElement json, Type typeOfT, JsonDeserializationContext context) throws JsonParseException {
			// Gson stored a LocalDate as year, month and day before this type was mapped to a date
			if (json instanceof JsonObject object && object.has("year")) {
				return LocalDate.of(object.get("year").getAsInt(), object.get("month").getAsInt(), object.get("day").getAsInt());
			}
			return LocalDate.ofInstant(Instant.ofEpochMilli(epochMilli(json, LocalDate.class)), ZoneOffset.UTC);
		}
	}

	/**
	 * Stored as a decimal, which keeps the value exact up to 34 digits.
	 */
	private static class BigDecimalAdapter implements JsonSerializer<BigDecimal>, JsonDeserializer<BigDecimal> {

		@Override
		public JsonElement serialize(BigDecimal src, Type typeOfSrc, JsonSerializationContext context) {
			JsonObject decimal = new JsonObject();
			try {
				decimal.addProperty(NUMBER_DECIMAL, new Decimal128(src).toString());
			}
			catch (NumberFormatException e) {
				throw new IllegalArgumentException("BigDecimal <" + src + "> cannot be stored exactly, a stored decimal holds at most 34 digits", e);
			}
			return decimal;
		}

		@Override
		public BigDecimal deserialize(JsonElement json, Type typeOfT, JsonDeserializationContext context) throws JsonParseException {
			try {
				// a BigDecimal was stored as a plain number before this type was mapped to a decimal
				if (json instanceof JsonPrimitive number && number.isNumber()) {
					return number.getAsBigDecimal();
				}
				if (json instanceof JsonObject object && object.get(NUMBER_DECIMAL) instanceof JsonPrimitive decimal) {
					return new BigDecimal(decimal.getAsString());
				}
			}
			catch (NumberFormatException e) {
				throw new JsonParseException("Cannot read <" + json + "> as a BigDecimal", e);
			}
			throw new JsonParseException("Expected a stored number for a BigDecimal field but found <" + json + ">");
		}
	}

	private static JsonElement storedDate(long epochMilli) {
		// milliseconds hold every date, the ISO form drops the sign of a year before 1
		JsonObject millis = new JsonObject();
		millis.addProperty(NUMBER_LONG, Long.toString(epochMilli));
		JsonObject date = new JsonObject();
		date.add(DATE, millis);
		return date;
	}

	private static long toEpochMilli(Instant instant, Object source) {
		try {
			return instant.toEpochMilli();
		}
		catch (ArithmeticException e) {
			throw new IllegalArgumentException(
					source.getClass().getSimpleName() + " <" + source + "> is outside the range a stored date holds, which is a long count of milliseconds", e);
		}
	}

	private static long epochMilli(JsonElement json, Class<?> target) {
		if (json instanceof JsonObject object) {
			// the driver writes a date outside 1970 to 9999 as epoch milliseconds
			if (object.get(DATE) instanceof JsonObject millis && millis.get(NUMBER_LONG) instanceof JsonPrimitive number) {
				return number.getAsLong();
			}
			if (object.get(DATE) instanceof JsonPrimitive text) {
				return LocalDateTime.from(MONGO_UTC_FORMAT.parse(text.getAsString())).toInstant(ZoneOffset.UTC).toEpochMilli();
			}
		}
		throw new JsonParseException("Expected a stored date for a " + target.getSimpleName() + " field but found <" + json + ">");
	}

	public GsonDocumentMapper(Class<T> clazz) {
		this.clazz = clazz;
	}

	public Document toDocument(T object) {
		String json = gson.toJson(object);
		return Document.parse(json);
	}

	public T fromDocument(Document savedDocument) {
		if (savedDocument != null) {
			String json = savedDocument.toJson();
			return gson.fromJson(json, clazz);
		}
		return null;
	}

	public T fromScoredResult(ZuliaQuery.ScoredResult scoredResult) {
		return fromDocument(ResultHelper.getDocumentFromScoredResult(scoredResult));
	}

	public List<T> fromBatchFetchResult(BatchFetchResult batchFetchResult) throws Exception {
		return batchFetchResult.getDocuments(this);
	}

	public T fromFetchResult(FetchResult fetchResult) throws Exception {
		return fetchResult.getDocument(this);
	}

}
