package com.hoffnungland.sfdcBulkV2Utility;

/**
 * Exception representing a non-successful response from Salesforce API calls.
 */
public class SfdcHttpResponseException extends RuntimeException {

	private static final long serialVersionUID = -7266513732060486712L;

	/**
	 * Creates a new exception with a response message.
	 *
	 * @param message response details to surface to callers.
	 */
	public SfdcHttpResponseException(String message) {
		super(message);
	}

}
