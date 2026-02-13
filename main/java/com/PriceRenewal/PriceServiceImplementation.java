package com.PriceRenewal;

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

public class PriceServiceImplementation {

	private enum BatchState {
		OPEN, COMPLETED, CANCELLED
	}

	private static final class Batch {
		private final Map<String, PriceRecord> records = new ConcurrentHashMap<>();
		private volatile BatchState state = BatchState.OPEN;
	}

	private final Map<String, Batch> batches = new ConcurrentHashMap<>();

	private final AtomicReference<Map<String, PriceRecord>> committedPrices = new AtomicReference<>(
			Collections.emptyMap());

	public void startBatch(String batchId) {
		Objects.requireNonNull(batchId);

		Batch newBatch = new Batch();
		if (batches.putIfAbsent(batchId, newBatch) != null) {
			throw new IllegalStateException("Batch already exists: " + batchId);
		}
	}

	public void uploadChunk(String batchId, Collection<PriceRecord> records) {
		Batch batch = getOpenBatch(batchId);

		for (PriceRecord record : records) {
			batch.records.merge(record.getId(), record,
					(existing, incoming) -> incoming.getAsOf().isAfter(existing.getAsOf()) ? incoming : existing);
		}
	}

	public void completeBatch(String batchId) {
		Batch batch = getOpenBatch(batchId);

		synchronized (batch) {
			if (batch.state != BatchState.OPEN) {
				throw new IllegalStateException("Batch is not open: " + batchId);
			}

			Map<String, PriceRecord> currentSnapshot = committedPrices.get();
			Map<String, PriceRecord> newSnapshot = new HashMap<>(currentSnapshot);

			// Merge batch records
			for (PriceRecord record : batch.records.values()) {
				newSnapshot.merge(record.getId(), record,
						(existing, incoming) -> incoming.getAsOf().isAfter(existing.getAsOf()) ? incoming : existing);
			}

			committedPrices.set(Collections.unmodifiableMap(newSnapshot));

			batch.state = BatchState.COMPLETED;
			batches.remove(batchId);
		}
	}

	public void cancelBatch(String batchId) {
		Batch batch = getOpenBatch(batchId);

		synchronized (batch) {
			batch.state = BatchState.CANCELLED;
			batches.remove(batchId);
		}
	}

	public Map<String, PriceRecord> getLastPrices(Collection<String> ids) {
		Map<String, PriceRecord> snapshot = committedPrices.get();
		Map<String, PriceRecord> result = new HashMap<>();

		for (String id : ids) {
			PriceRecord record = snapshot.get(id);
			if (record != null) {
				result.put(id, record);
			}
		}
		return result;
	}

	private Batch getOpenBatch(String batchId) {
		Batch batch = batches.get(batchId);
		if (batch == null) {
			throw new IllegalStateException("Batch not found: " + batchId);
		}
		if (batch.state != BatchState.OPEN) {
			throw new IllegalStateException("Batch not open: " + batchId);
		}
		return batch;
	}

}
