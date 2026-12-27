FROM python:3.11-slim

RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg fonts-dejavu-core \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Root + mode modules (old bot.py is not used)
COPY app.py mm_mode.py custom_mode.py censor.py config.py db.py state.py utils.py watermark.py watermark.json ./
CMD ["python", "app.py"]
