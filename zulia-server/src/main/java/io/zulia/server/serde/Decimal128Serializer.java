package io.zulia.server.serde;

import io.micronaut.core.type.Argument;
import io.micronaut.serde.Encoder;
import io.micronaut.serde.Serializer;
import jakarta.inject.Singleton;
import org.bson.types.Decimal128;

import java.io.IOException;
import java.math.BigDecimal;

/**
 * Writes a stored decimal as a JSON number. Without it a search over REST fails on any document that holds one.
 */
@Singleton
public class Decimal128Serializer implements Serializer<Decimal128> {

	@Override
	public void serialize(Encoder encoder, EncoderContext context, Argument<? extends Decimal128> type, Decimal128 value) throws IOException {
		if (value.isFinite()) {
			// the text form also covers negative zero, which bigDecimalValue rejects
			encoder.encodeBigDecimal(new BigDecimal(value.toString()));
		}
		else {
			// JSON has no number for NaN or Infinity
			encoder.encodeString(value.toString());
		}
	}

}
