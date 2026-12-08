FROM python:3.11-slim
WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app/ app/
# vendored at build time so the running dashboard needs no internet
ADD https://cdn.jsdelivr.net/npm/echarts@5.5.1/dist/echarts.min.js app/static/echarts.min.js
RUN useradd -u 10001 -m fw && mkdir -p /audit && chown fw /audit && chmod 644 app/static/echarts.min.js
USER fw
EXPOSE 8501
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8501"]
