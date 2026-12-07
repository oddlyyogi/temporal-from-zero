FROM python:3.14-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY shop shop
COPY orderflow orderflow
COPY paymentsvc paymentsvc
CMD ["python", "-m", "orderflow.worker"]
