package com.PriceRenewal;

import java.time.Instant;
import java.util.List;
import java.util.Map;

public class EntryPoint {

	public static void main(String[] args) {
		// TODO Auto-generated method stub
		PriceServiceImplementation service = new PriceServiceImplementation();

		System.out.println("Starting batch...");

		service.startBatch("batch-1");

		service.uploadChunk("batch-1", List.of(new PriceRecord("AAPL", Instant.now(), 150.25),
				new PriceRecord("MSFT", Instant.now(), 320.10)));

		// Demonstrate that data which is not visible yet
		Map<String, PriceRecord> beforeCommit = service.getLastPrices(List.of("AAPL", "MSFT"));

		System.out.println("Prices before commit: " + beforeCommit.size()); // Expect 0

		service.completeBatch("batch-1");

		Map<String, PriceRecord> afterCommit = service.getLastPrices(List.of("AAPL", "MSFT"));

		System.out.println("Prices after commit:");
		afterCommit.forEach((id, record) -> System.out.println(id + " -> " + record.getPayload()));

	}

}
