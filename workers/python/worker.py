#!/usr/bin/env python3
"""
Celery worker entry point
"""
import os
from tasks import app

if __name__ == '__main__':
    # Start Celery worker
    app.worker_main([
        'worker',
        '--loglevel=info',
        '--concurrency=2',
        '--max-tasks-per-child=100'
    ])
