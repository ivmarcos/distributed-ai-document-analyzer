#!/usr/bin/env node

/**
 * Test client for the Document Analyzer API
 * Usage: node test-client.js <file-path> [analysis-type]
 */

import fetch from 'node-fetch';
import FormData from 'form-data';
import fs from 'fs';
import path from 'path';

const API_URL = process.env.API_URL || 'http://localhost:3000';

async function uploadDocument(filePath, analysisType = 'full') {
  console.log(`Uploading ${filePath}...`);

  const form = new FormData();
  form.append('document', fs.createReadStream(filePath));
  form.append('analysisType', analysisType);

  const response = await fetch(`${API_URL}/analyze`, {
    method: 'POST',
    body: form
  });

  if (!response.ok) {
    throw new Error(`Upload failed: ${response.statusText}`);
  }

  const result = await response.json();
  console.log('Upload successful:', result);

  return result.jobId;
}

async function checkStatus(jobId) {
  const response = await fetch(`${API_URL}/status/${jobId}`);

  if (!response.ok) {
    throw new Error(`Status check failed: ${response.statusText}`);
  }

  return await response.json();
}

async function pollStatus(jobId, maxAttempts = 60, interval = 2000) {
  console.log(`\nPolling status for job ${jobId}...`);

  for (let i = 0; i < maxAttempts; i++) {
    const status = await checkStatus(jobId);

    console.log(`\n[Attempt ${i + 1}/${maxAttempts}]`);
    console.log(`Status: ${status.status}`);
    console.log(`Progress: ${status.progress}%`);
    console.log(`Message: ${status.message || 'N/A'}`);

    if (status.results) {
      console.log('\nResults received:');
      console.log(JSON.stringify(status.results, null, 2));
    }

    if (status.status === 'completed' || status.status === 'failed') {
      return status;
    }

    // Wait before next poll
    await new Promise(resolve => setTimeout(resolve, interval));
  }

  throw new Error('Polling timeout - job did not complete');
}

async function getMetrics() {
  const response = await fetch(`${API_URL}/metrics`);

  if (!response.ok) {
    throw new Error(`Metrics fetch failed: ${response.statusText}`);
  }

  return await response.json();
}

async function main() {
  const args = process.argv.slice(2);

  if (args.length === 0) {
    console.log('Usage: node test-client.js <file-path> [analysis-type]');
    console.log('Analysis types: full (default), sentiment, entities');
    console.log('\nExample: node test-client.js sample.pdf full');
    process.exit(1);
  }

  const filePath = args[0];
  const analysisType = args[1] || 'full';

  if (!fs.existsSync(filePath)) {
    console.error(`Error: File not found: ${filePath}`);
    process.exit(1);
  }

  try {
    // Check API health
    console.log('Checking API health...');
    const healthResponse = await fetch(`${API_URL}/health`);
    const health = await healthResponse.json();
    console.log('API Status:', health.status);

    // Get initial metrics
    console.log('\nInitial metrics:');
    const initialMetrics = await getMetrics();
    console.log(JSON.stringify(initialMetrics, null, 2));

    // Upload document
    const jobId = await uploadDocument(filePath, analysisType);

    // Poll for completion
    const finalStatus = await pollStatus(jobId);

    console.log('\n' + '='.repeat(50));
    console.log('FINAL RESULTS');
    console.log('='.repeat(50));
    console.log(JSON.stringify(finalStatus, null, 2));

    // Get final metrics
    console.log('\nFinal metrics:');
    const finalMetrics = await getMetrics();
    console.log(JSON.stringify(finalMetrics, null, 2));

  } catch (error) {
    console.error('Error:', error.message);
    process.exit(1);
  }
}

// Run if called directly
if (import.meta.url === `file://${process.argv[1]}`) {
  main();
}
