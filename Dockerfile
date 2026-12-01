FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /srv

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY webapp ./webapp

EXPOSE 8080

# A single worker keeps the in-memory drill state (jobs + two connection slots)
# consistent; threads serve the page's polling and operations.
CMD ["gunicorn", "--bind", "0.0.0.0:8080", "--workers", "1", "--threads", "16", \
     "--timeout", "120", "webapp.app:app"]
