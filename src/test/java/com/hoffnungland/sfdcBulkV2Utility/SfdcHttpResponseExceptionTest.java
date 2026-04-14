package com.hoffnungland.sfdcBulkV2Utility;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class SfdcHttpResponseExceptionTest {

	@Test
	void shouldExposeProvidedMessage() {
		String expected = "HTTP 400 from Salesforce";

		SfdcHttpResponseException exception = new SfdcHttpResponseException(expected);

		assertEquals(expected, exception.getMessage());
	}
}
