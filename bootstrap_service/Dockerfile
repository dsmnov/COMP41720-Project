FROM python:3.13-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1
COPY app.py .
RUN pip install --no-cache-dir pika==1.3.2
CMD ["python", "app.py"]
