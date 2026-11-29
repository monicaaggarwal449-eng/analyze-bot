(
echo FROM python:3.11-slim
echo.
echo WORKDIR /app
echo.
echo RUN apt-get update ^&^& apt-get install -y --no-install-recommends \
echo     libatomic1 \
echo     stockfish \
echo     ca-certificates \
echo     ^&^& rm -rf /var/lib/apt/lists/*
echo.
echo COPY requirements.txt .
echo RUN pip install --no-cache-dir -r requirements.txt
echo.
echo RUN playwright install --with-deps chromium
echo.
echo COPY . .
echo.
echo CMD ["python", "pgn-extractor.py"]
) > Dockerfile