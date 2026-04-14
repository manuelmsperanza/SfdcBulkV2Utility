package com.hoffnungland.sfdcBulkV2Utility;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.util.Properties;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Main entry point for running Salesforce Bulk API v2 extraction.
 */
public class App {

	private static final Logger logger = LogManager.getLogger(App.class);

	/**
	 * Loads properties for the provided project name and executes query ingestion.
	 *
	 * @param args command-line arguments where {@code args[0]} is the project name.
	 */
	public static void main(String[] args) {

		logger.traceEntry();

		if (args.length < 1) {
			logger.error("Wrong input parameter. Params is: ProjectName");
			return;
		}

		String projectName = args[0];

		Properties projectPropsFile = new Properties();
		try (FileInputStream projectFile = new FileInputStream("./etc/" + projectName + ".properties")) {
			projectPropsFile.load(projectFile);
		} catch (IOException e) {
			logger.error("Unable to load project properties for {}", projectName, e);
			return;
		}

		String sessionId = projectPropsFile.getProperty("sessionId");
		String baseUrl = projectPropsFile.getProperty("baseUrl");
		String apiVersion = projectPropsFile.getProperty("apiVersion");
		String jobName = projectPropsFile.getProperty("jobName");
		int sleepTime = Integer.parseInt(projectPropsFile.getProperty("sleepTime"));
		String operation = projectPropsFile.getProperty("operation");
		String query = projectPropsFile.getProperty("query");
		String columnDelimiter = projectPropsFile.getProperty("columnDelimiter");
		String tmpDir = projectPropsFile.getProperty("tmpDir");
		String outputDir = projectPropsFile.getProperty("outputDir");
		String archiveFilenamePrefix = projectPropsFile.getProperty("archiveFilenamePrefix");
		String delTmpFilenamePrefix = projectPropsFile.getProperty("delTmpFilenamePrefix");

		try {

			V2Query.extractV2Query(sessionId, baseUrl, apiVersion, jobName, sleepTime, operation, query, columnDelimiter,
					tmpDir, outputDir, archiveFilenamePrefix, delTmpFilenamePrefix);

			String tmpFileName = tmpDir + jobName + ".json";
			File jsonFile = new File(tmpFileName);
			if (jsonFile.delete()) {
				logger.info("Deleted the file: {}", jsonFile.getName());
			} else {
				logger.error("Failed to delete the file: {}", jsonFile.getName());
			}

		} catch (IOException | InterruptedException e) {
			logger.error(e);
		}

		logger.traceExit();
	}
}
