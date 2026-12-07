FROM python:3.12-slim
WORKDIR /app
COPY bot.py backtest.py ./
ENV PYTHONUNBUFFERED=1
CMD ["python", "bot.py"]
