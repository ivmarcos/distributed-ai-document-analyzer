import amqp from 'amqplib';
import { createClient } from 'redis';
import pdf from 'pdf-parse';
import fs from 'fs/promises';

const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://admin:admin123@localhost:5672';
const REDIS_URL = process.env.REDIS_URL || 'redis://localhost:6379';

let channel, redisClient, connection;

async function initializeConnections() {
  try {
    console.log('Connecting to Redis...');
    redisClient = createClient({ url: REDIS_URL });
    redisClient.on('error', (err) => console.error('Redis Client Error:', err));
    await redisClient.connect();
    console.log('Redis connected successfully');

    console.log('Connecting to RabbitMQ...');
    connection = await amqp.connect(RABBITMQ_URL);
    channel = await connection.createChannel();

    await channel.assertQueue('document_analysis', { durable: true });
    await channel.assertQueue('sentiment_analysis', { durable: true });
    await channel.assertQueue('entity_extraction', { durable: true });

    console.log('RabbitMQ connected successfully');
  } catch (error) {
    console.error('Failed to initialize connections:', error);
    process.exit(1);
  }
}

async function updateProgress(jobId, progress, message, status = null) {
  try {
    const jobKey = `job:${jobId}`;
    const data = await redisClient.get(jobKey);

    if (data) {
      const jobData = JSON.parse(data);
      jobData.progress = progress;
      jobData.message = message;

      if (status) {
        jobData.status = status;
      } else if (progress < 0) {
        jobData.status = 'failed';
      } else if (progress >= 100) {
        jobData.status = 'completed';
      } else {
        jobData.status = 'processing';
      }

      await redisClient.set(jobKey, JSON.stringify(jobData), { EX: 86400 });
      console.log(`Job ${jobId}: ${progress}% - ${message}`);
    }
  } catch (error) {
    console.error(`Error updating progress for job ${jobId}:`, error);
  }
}

async function storeResult(jobId, resultType, data) {
  try {
    const resultKey = `job:${jobId}:${resultType}`;
    await redisClient.set(resultKey, JSON.stringify(data), { EX: 86400 });
    console.log(`Stored ${resultType} result for job ${jobId}`);
  } catch (error) {
    console.error(`Error storing result for job ${jobId}:`, error);
  }
}

async function publishTask(queueName, task) {
  try {
    const { jobId, text } = task;
    const taskId = `${jobId}-${Date.now()}`;

    // Determine Celery task name based on queue
    const taskName = queueName === 'sentiment_analysis'
      ? 'tasks.analyze_sentiment'
      : 'tasks.extract_entities';

    // Format message in Celery format
    const celeryMessage = {
      task: taskName,
      id: taskId,
      args: [jobId, text],  // positional arguments
      kwargs: {},  // keyword arguments
      retries: 0,
      eta: null,
      expires: null
    };

    channel.sendToQueue(queueName,
      Buffer.from(JSON.stringify(celeryMessage)),
      {
        persistent: true,
        contentType: 'application/json',
        contentEncoding: 'utf-8'
      }
    );
    console.log(`Published ${taskName} task to ${queueName} for job ${jobId}`);
  } catch (error) {
    console.error(`Error publishing to ${queueName}:`, error);
  }
}

async function extractTextFromPDF(filePath) {
  try {
    const dataBuffer = await fs.readFile(filePath);
    const pdfData = await pdf(dataBuffer);

    return {
      text: pdfData.text,
      pages: pdfData.numpages,
      metadata: pdfData.info,
      wordCount: pdfData.text.split(/\s+/).filter(w => w.length > 0).length
    };
  } catch (error) {
    console.error('Error extracting text from PDF:', error);
    throw error;
  }
}

async function processDocument(task) {
  const { jobId, filePath, fileName, analysisType } = task;

  console.log(`Processing document ${fileName} for job ${jobId}`);

  try {
    await updateProgress(jobId, 5, 'Starting document processing');

    // Determine file type
    const fileExtension = fileName.toLowerCase().split('.').pop();

    let extractedData;

    if (fileExtension === 'pdf') {
      await updateProgress(jobId, 10, 'Extracting text from PDF');
      extractedData = await extractTextFromPDF(filePath);
    } else if (fileExtension === 'txt') {
      await updateProgress(jobId, 10, 'Reading text file');
      const text = await fs.readFile(filePath, 'utf-8');
      extractedData = {
        text: text,
        pages: 1,
        metadata: {},
        wordCount: text.split(/\s+/).filter(w => w.length > 0).length
      };
    } else {
      throw new Error(`Unsupported file type: ${fileExtension}`);
    }

    // Validate extracted text
    if (!extractedData.text || extractedData.text.trim().length === 0) {
      throw new Error('No text could be extracted from the document');
    }

    // Store extraction results
    await storeResult(jobId, 'extraction', {
      fileName,
      fileType: fileExtension,
      pages: extractedData.pages,
      wordCount: extractedData.wordCount,
      characterCount: extractedData.text.length,
      metadata: extractedData.metadata,
      extractedAt: new Date().toISOString()
    });

    await updateProgress(jobId, 20, `Text extracted successfully (${extractedData.wordCount} words)`);

    // Queue analysis tasks based on analysisType
    const text = extractedData.text;

    if (analysisType === 'full' || analysisType === 'sentiment') {
      console.log(`Queueing sentiment analysis for job ${jobId}`);
      await publishTask('sentiment_analysis', { jobId, text });
    }

    if (analysisType === 'full' || analysisType === 'entities') {
      console.log(`Queueing entity extraction for job ${jobId}`);
      await publishTask('entity_extraction', { jobId, text });
    }

    await updateProgress(jobId, 25, 'Document processing complete, AI analysis in progress');

    // Clean up uploaded file
    try {
      await fs.unlink(filePath);
      console.log(`Cleaned up file: ${filePath}`);
    } catch (err) {
      console.warn(`Could not delete file ${filePath}:`, err.message);
    }

  } catch (error) {
    console.error(`Error processing document ${jobId}:`, error);
    await updateProgress(jobId, -1, `Error: ${error.message}`, 'failed');
  }
}

async function startWorker() {
  await initializeConnections();

  // Set prefetch to 1 to ensure fair distribution
  channel.prefetch(1);

  console.log('Node.js worker ready and waiting for documents...');

  channel.consume('document_analysis', async (msg) => {
    if (msg) {
      try {
        const task = JSON.parse(msg.content.toString());
        await processDocument(task);
        channel.ack(msg);
      } catch (error) {
        console.error('Error processing message:', error);
        // Reject and requeue if it's a parsing error or temporary failure
        channel.nack(msg, false, true);
      }
    }
  });
}

// Graceful shutdown
process.on('SIGINT', async () => {
  console.log('Shutting down worker gracefully...');

  if (channel) await channel.close();
  if (connection) await connection.close();
  if (redisClient) await redisClient.quit();

  process.exit(0);
});

process.on('SIGTERM', async () => {
  console.log('Received SIGTERM, shutting down...');

  if (channel) await channel.close();
  if (connection) await connection.close();
  if (redisClient) await redisClient.quit();

  process.exit(0);
});

// Start the worker
startWorker().catch((error) => {
  console.error('Failed to start worker:', error);
  process.exit(1);
});
