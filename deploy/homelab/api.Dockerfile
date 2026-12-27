FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 HORIZON_ENV_FILE=""
WORKDIR /app
COPY pyproject.toml README.md ./
COPY pipeline ./pipeline
COPY server ./server
RUN cd server && pip install --no-cache-dir -r requirements.txt && chmod -R a+rX /app
USER nobody
EXPOSE 8000
CMD ["python", "-m", "uvicorn", "app.main:app", "--app-dir", "server", "--host", "0.0.0.0", "--port", "8000", "--proxy-headers"]
