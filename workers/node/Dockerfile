FROM node:20-alpine

WORKDIR /app

# Install dependencies
COPY package*.json ./
RUN npm install --production

# Copy application code
COPY . .

# Create uploads directory (for accessing shared volume)
RUN mkdir -p /app/uploads

CMD ["node", "worker.js"]
