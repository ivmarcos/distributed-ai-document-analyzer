import express from 'express';
import amqp from 'amqplib';
import { createClient } from 'redis';
import multer from 'multer';
import { v4 as uuidv4 } from 'uuid';
import cors from 'cors';
import path from 'path';
import { fileURLToPath } from 'url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const app = express();
const upload = multer({ dest: 'uploads/' });

let channel, redisClient, connection;

// Middleware
app.use(cors());
app.use(express.json());

async function initializeConnections() {
  try {
    console.log('Connecting to RabbitMQ...');
    connection = await amqp.connect(process.env.RABBITMQ_URL || 'amqp://admin:admin123@localhost:5672');
    channel = await connection.createChannel();

    await channel.assertQueue('document_analysis', { durable: true });
    await channel.assertQueue('sentiment_analysis', { durable: true });
    await channel.assertQueue('entity_extraction', { durable: true });

    console.log('RabbitMQ connected successfully');

    console.log('Connecting to Redis...');
    redisClient = createClient({ url: process.env.REDIS_URL || 'redis://localhost:6379' });

    redisClient.on('error', (err) => console.error('Redis Client Error', err));
    await redisClient.connect();

    console.log('Redis connected successfully');
  } catch (error) {
    console.error('Failed to initialize connections:', error);
    process.exit(1);
  }
}

// Health check endpoint
app.get('/health', async (req, res) => {
  try {
    await redisClient.ping();
    res.json({ status: 'healthy', timestamp: new Date().toISOString() });
  } catch (error) {
    res.status(503).json({ status: 'unhealthy', error: error.message });
  }
});

// Upload and analyze document
app.post('/analyze', upload.single('document'), async (req, res) => {
  try {
    if (!req.file) {
      return res.status(400).json({ error: 'No document uploaded' });
    }

    const jobId = uuidv4();
    const { analysisType = 'full' } = req.body;

    const task = {
      jobId,
      filePath: req.file.path,
      fileName: req.file.originalname,
      analysisType,
      createdAt: new Date().toISOString()
    };

    // Publish to RabbitMQ
    channel.sendToQueue('document_analysis',
      Buffer.from(JSON.stringify(task)),
      { persistent: true }
    );

    // Store initial status in Redis
    await redisClient.set(`job:${jobId}`, JSON.stringify({
      status: 'queued',
      progress: 0,
      createdAt: task.createdAt,
      fileName: task.fileName,
      analysisType: task.analysisType
    }), { EX: 86400 }); // 24 hour expiry

    console.log(`Job ${jobId} queued for analysis`);

    res.json({
      jobId,
      status: 'queued',
      message: 'Document uploaded successfully and queued for analysis'
    });
  } catch (error) {
    console.error('Error in /analyze:', error);
    res.status(500).json({ error: 'Failed to process upload' });
  }
});

// Get job status
app.get('/status/:jobId', async (req, res) => {
  try {
    const jobData = await redisClient.get(`job:${req.params.jobId}`);

    if (!jobData) {
      return res.status(404).json({ error: 'Job not found' });
    }

    const job = JSON.parse(jobData);

    // Get all result keys for this job
    const resultKeys = await redisClient.keys(`job:${req.params.jobId}:*`);
    const results = {};

    for (const key of resultKeys) {
      const parts = key.split(':');
      const resultType = parts[2];
      const data = await redisClient.get(key);

      if (data) {
        try {
          results[resultType] = JSON.parse(data);
        } catch (e) {
          results[resultType] = data;
        }
      }
    }

    res.json({
      jobId: req.params.jobId,
      ...job,
      results: Object.keys(results).length > 0 ? results : undefined
    });
  } catch (error) {
    console.error('Error in /status:', error);
    res.status(500).json({ error: 'Failed to retrieve job status' });
  }
});

// Get all jobs
app.get('/jobs', async (req, res) => {
  try {
    const keys = await redisClient.keys('job:*');
    const jobs = [];

    for (const key of keys) {
      // Skip result keys (they have more than 2 colons)
      if (key.split(':').length > 2) continue;

      const data = await redisClient.get(key);
      if (data) {
        const jobId = key.replace('job:', '');
        jobs.push({
          jobId,
          ...JSON.parse(data)
        });
      }
    }

    // Sort by creation date, newest first
    jobs.sort((a, b) => new Date(b.createdAt) - new Date(a.createdAt));

    res.json({ jobs, count: jobs.length });
  } catch (error) {
    console.error('Error in /jobs:', error);
    res.status(500).json({ error: 'Failed to retrieve jobs' });
  }
});

// Get queue metrics
app.get('/metrics', async (req, res) => {
  try {
    const queues = ['document_analysis', 'sentiment_analysis', 'entity_extraction'];
    const metrics = {};

    for (const queueName of queues) {
      const queue = await channel.checkQueue(queueName);
      metrics[queueName] = {
        messageCount: queue.messageCount,
        consumerCount: queue.consumerCount
      };
    }

    // Get job statistics from Redis
    const allKeys = await redisClient.keys('job:*');
    const jobKeys = allKeys.filter(key => key.split(':').length === 2);

    const jobStats = {
      total: 0,
      queued: 0,
      processing: 0,
      completed: 0,
      failed: 0
    };

    for (const key of jobKeys) {
      const data = await redisClient.get(key);
      if (data) {
        const job = JSON.parse(data);
        jobStats.total++;
        jobStats[job.status] = (jobStats[job.status] || 0) + 1;
      }
    }

    res.json({
      queues: metrics,
      jobs: jobStats,
      timestamp: new Date().toISOString()
    });
  } catch (error) {
    console.error('Error in /metrics:', error);
    res.status(500).json({ error: 'Failed to retrieve metrics' });
  }
});

// Graceful shutdown
process.on('SIGINT', async () => {
  console.log('Shutting down gracefully...');

  if (channel) await channel.close();
  if (connection) await connection.close();
  if (redisClient) await redisClient.quit();

  process.exit(0);
});

// Initialize and start server
await initializeConnections();

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => {
  console.log(`API server running on port ${PORT}`);
  console.log(`Health check: http://localhost:${PORT}/health`);
  console.log(`Metrics: http://localhost:${PORT}/metrics`);
});
