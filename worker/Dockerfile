FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY model.py consumer.py ./
RUN useradd --uid 10001 --create-home worker
USER worker
CMD ["python", "-u", "consumer.py"]
