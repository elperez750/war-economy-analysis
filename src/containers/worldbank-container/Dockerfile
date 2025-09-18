FROM python:3.11-slim

WORKDIR /app

# Copy source code maintaining structure
COPY src/ ./src/

# Install dependencies
COPY src/containers/worldbank-container/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Set Python path
ENV PYTHONPATH=/app
ENV PYTHONUNBUFFERED=1

# Run from proper location
CMD ["python", "src/containers/worldbank-container/worldbank_scraper.py"]