FROM python:3.11-slim
WORKDIR /app/dashboard
COPY requirements.txt /app/dashboard/
RUN pip install --no-cache-dir -r requirements.txt
COPY . /app/dashboard/
ENV PYTHONUNBUFFERED=1
