from celery import Celery
import redis
import json
import os
import pika
from transformers import pipeline
import spacy
import logging

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Initialize Celery
app = Celery('tasks',
             broker=os.getenv('CELERY_BROKER_URL', 'amqp://admin:admin123@localhost:5672'),
             backend=os.getenv('CELERY_RESULT_BACKEND', 'redis://localhost:6379'))

# Celery configuration
app.conf.update(
    task_serializer='json',
    accept_content=['json'],
    result_serializer='json',
    timezone='UTC',
    enable_utc=True,
    task_track_started=True,
    task_acks_late=True,
    worker_prefetch_multiplier=1,
    task_routes={
        'tasks.analyze_sentiment': {'queue': 'sentiment_analysis'},
        'tasks.extract_entities': {'queue': 'entity_extraction'},
    },
)

# Initialize Redis client
redis_client = redis.from_url(os.getenv('CELERY_RESULT_BACKEND', 'redis://localhost:6379'))

# Load models once at startup
logger.info("Loading AI models...")
try:
    nlp = spacy.load('en_core_web_sm')
    logger.info("spaCy model loaded successfully")
except Exception as e:
    logger.warning(f"Could not load spaCy model: {e}")
    nlp = None

try:
    sentiment_analyzer = pipeline('sentiment-analysis', model='distilbert-base-uncased-finetuned-sst-2-english')
    logger.info("Sentiment analysis model loaded successfully")
except Exception as e:
    logger.warning(f"Could not load sentiment model: {e}")
    sentiment_analyzer = None

logger.info("Python worker ready to process tasks")


def update_progress(job_id, progress, message, status=None):
    """Update job progress in Redis"""
    try:
        job_key = f'job:{job_id}'
        data = redis_client.get(job_key)

        if data:
            job_data = json.loads(data)
            job_data['progress'] = progress
            job_data['message'] = message

            if status:
                job_data['status'] = status
            elif progress < 0:
                job_data['status'] = 'failed'
            elif progress >= 100:
                job_data['status'] = 'completed'
            else:
                job_data['status'] = 'processing'

            redis_client.set(job_key, json.dumps(job_data), ex=86400)
            logger.info(f"Job {job_id}: {progress}% - {message}")
    except Exception as e:
        logger.error(f"Error updating progress for job {job_id}: {e}")


def store_result(job_id, result_type, data):
    """Store task result in Redis"""
    try:
        result_key = f'job:{job_id}:{result_type}'
        redis_client.set(result_key, json.dumps(data), ex=86400)
        logger.info(f"Stored {result_type} result for job {job_id}")
    except Exception as e:
        logger.error(f"Error storing result for job {job_id}: {e}")


@app.task(bind=True, name='tasks.analyze_sentiment')
def analyze_sentiment(self, job_id, text):
    """Analyze sentiment of document text"""
    logger.info(f"Starting sentiment analysis for job {job_id}")

    try:
        if not sentiment_analyzer:
            raise Exception("Sentiment analyzer not available")

        update_progress(job_id, 30, 'Analyzing sentiment')

        # Process in chunks if text is large (transformers have token limits)
        chunk_size = 512
        words = text.split()
        chunks = []

        for i in range(0, len(words), chunk_size):
            chunk = ' '.join(words[i:i + chunk_size])
            if chunk.strip():
                chunks.append(chunk)

        if not chunks:
            raise Exception("No text to analyze")

        sentiments = []
        for i, chunk in enumerate(chunks[:10]):  # Limit to first 10 chunks for speed
            try:
                result = sentiment_analyzer(chunk[:512])[0]  # Ensure max length
                sentiments.append(result)

                # Update progress
                progress = 30 + int((i + 1) / min(len(chunks), 10) * 20)
                update_progress(job_id, progress, f'Analyzing sentiment ({i + 1}/{min(len(chunks), 10)} chunks)')
            except Exception as e:
                logger.warning(f"Error processing chunk {i}: {e}")

        if not sentiments:
            raise Exception("Failed to analyze any text chunks")

        # Aggregate results
        avg_score = sum(s['score'] for s in sentiments) / len(sentiments)
        label_counts = {}
        for s in sentiments:
            label_counts[s['label']] = label_counts.get(s['label'], 0) + 1

        dominant_label = max(label_counts.keys(), key=lambda x: label_counts[x])

        result = {
            'sentiment': dominant_label,
            'confidence': round(avg_score, 4),
            'chunksAnalyzed': len(sentiments),
            'labelDistribution': label_counts,
            'details': sentiments[:5]  # First 5 chunks for detail
        }

        store_result(job_id, 'sentiment', result)
        update_progress(job_id, 50, 'Sentiment analysis complete')

        return result

    except Exception as e:
        logger.error(f"Error in sentiment analysis for job {job_id}: {e}")
        update_progress(job_id, -1, f'Sentiment analysis failed: {str(e)}')

        # Retry with exponential backoff
        if self.request.retries < 3:
            raise self.retry(exc=e, countdown=60 * (2 ** self.request.retries))

        raise


@app.task(bind=True, name='tasks.extract_entities')
def extract_entities(self, job_id, text):
    """Extract named entities using spaCy"""
    logger.info(f"Starting entity extraction for job {job_id}")

    try:
        if not nlp:
            raise Exception("spaCy model not available")

        update_progress(job_id, 60, 'Extracting named entities')

        # Limit text length for processing
        max_length = 100000
        if len(text) > max_length:
            text = text[:max_length]
            logger.info(f"Text truncated to {max_length} characters for entity extraction")

        doc = nlp(text)

        # Collect entities by type
        entities = {}
        entity_counts = {}

        for ent in doc.ents:
            entity_type = ent.label_

            if entity_type not in entities:
                entities[entity_type] = []
                entity_counts[entity_type] = 0

            # Store unique entities (avoid duplicates)
            entity_text = ent.text.strip()
            if entity_text and entity_text not in [e['text'] for e in entities[entity_type]]:
                entities[entity_type].append({
                    'text': entity_text,
                    'start': ent.start_char,
                    'end': ent.end_char
                })

            entity_counts[entity_type] += 1

        # Calculate statistics
        total_entities = sum(entity_counts.values())

        result = {
            'entities': entities,
            'counts': entity_counts,
            'totalEntities': total_entities,
            'uniqueTypes': len(entities)
        }

        store_result(job_id, 'entities', result)
        update_progress(job_id, 80, f'Entity extraction complete ({total_entities} entities found)')

        return result

    except Exception as e:
        logger.error(f"Error in entity extraction for job {job_id}: {e}")
        update_progress(job_id, -1, f'Entity extraction failed: {str(e)}')

        # Retry with exponential backoff
        if self.request.retries < 3:
            raise self.retry(exc=e, countdown=60 * (2 ** self.request.retries))

        raise


@app.task(bind=True, name='tasks.process_python_task')
def process_python_task(self, job_id, task_type, data):
    """Generic task processor for Python tasks"""
    logger.info(f"Processing {task_type} task for job {job_id}")

    try:
        if task_type == 'sentiment':
            return analyze_sentiment(job_id, data.get('text', ''))
        elif task_type == 'entities':
            return extract_entities(job_id, data.get('text', ''))
        else:
            raise Exception(f"Unknown task type: {task_type}")

    except Exception as e:
        logger.error(f"Error processing task {task_type} for job {job_id}: {e}")
        raise


# Consumer for RabbitMQ queues
def consume_queue():
    """Consume tasks from RabbitMQ queues"""
    try:
        params = pika.URLParameters(os.getenv('CELERY_BROKER_URL', 'amqp://admin:admin123@localhost:5672'))
        connection = pika.BlockingConnection(params)
        channel = connection.channel()

        # Declare queues
        channel.queue_declare(queue='sentiment_analysis', durable=True)
        channel.queue_declare(queue='entity_extraction', durable=True)

        def sentiment_callback(ch, method, properties, body):
            try:
                task = json.loads(body)
                analyze_sentiment.delay(task['jobId'], task['text'])
                ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception as e:
                logger.error(f"Error processing sentiment task: {e}")
                ch.basic_nack(delivery_tag=method.delivery_tag)

        def entity_callback(ch, method, properties, body):
            try:
                task = json.loads(body)
                extract_entities.delay(task['jobId'], task['text'])
                ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception as e:
                logger.error(f"Error processing entity task: {e}")
                ch.basic_nack(delivery_tag=method.delivery_tag)

        channel.basic_consume(queue='sentiment_analysis', on_message_callback=sentiment_callback)
        channel.basic_consume(queue='entity_extraction', on_message_callback=entity_callback)

        logger.info('Python worker consuming from RabbitMQ queues...')
        channel.start_consuming()

    except Exception as e:
        logger.error(f"Error in queue consumer: {e}")


if __name__ == '__main__':
    consume_queue()
