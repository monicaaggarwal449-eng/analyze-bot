FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PLAYWRIGHT_BROWSERS_PATH=/ms-playwright

WORKDIR /app

# Install Linux Stockfish and base runtime utilities
RUN apt-get update && apt-get install -y --no-install-recommends \
    stockfish \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Install Playwright Chromium and its OS dependencies
RUN playwright install --with-deps chromium

COPY . .

CMD ["python", "pgn-extractor.py"]