package com.PriceRenewal;

import java.time.Instant;
import java.util.Objects;

/**
 * Immutable price record.
 */
public final class PriceRecord {
	private final String id;
	private final Instant asOf;
	private final Object payload; // flexible structure

	public PriceRecord(String id, Instant asOf, Object payload) {
		this.id = Objects.requireNonNull(id);
		this.asOf = Objects.requireNonNull(asOf);
		this.payload = payload;
	}

	public String getId() {
		return id;
	}

	public Instant getAsOf() {
		return asOf;
	}

	public Object getPayload() {
		return payload;
	}
}