# One Python image for the ingestor, the workers and the API.
# Each service in docker-compose.yml starts it with a different command.
FROM python:3.12-slim

# cron runs the ingestor every 5 minutes
RUN apt-get update \
    && apt-get install -y --no-install-recommends cron \
    && rm -rf /var/lib/apt/lists/* \
    && sed -i '/pam_loginuid.so/s/^/#/' /etc/pam.d/cron
# (the sed line stops cron's login check, which fails inside containers)

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .
COPY crontab /etc/cron.d/ingestor
RUN chmod 0644 /etc/cron.d/ingestor

ENV PYTHONUNBUFFERED=1
