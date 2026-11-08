# Вычислительный узел (Python + scikit-learn).
FROM python:3.12-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
COPY worker/requirements.txt worker/requirements.txt
RUN pip install -r worker/requirements.txt
# California Housing скачивается один раз при сборке образа (это исходные
# данные, не ответы). Без интернета сборка продолжится, узел попробует
# скачать датасет при запуске.
RUN python -c "from sklearn.datasets import fetch_california_housing as f; print(f().data.shape)" \
    || echo "California Housing будет скачан при запуске узла"
COPY data/BostonHousing.csv data/BostonHousing.csv
COPY worker/worker.py worker/worker.py
ENV BOSTON_CSV=/app/data/BostonHousing.csv TRANSPORT=tcp PORT=9001 THREADS=2
EXPOSE 9001
CMD ["python", "worker/worker.py"]
